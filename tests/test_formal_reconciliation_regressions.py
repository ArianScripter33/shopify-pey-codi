"""Deterministic offline regression tests for M1 TOCTOU reconciliation hardenings."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import StateConflictError
from shopify_codi.domain.models import (
    Attempt,
    Channel,
    LedgerStatus,
    Order,
    OrderStatus,
    ShopifySyncStatus,
)
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.services.reconciliation_service import ReconciliationService
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository, _to_ddb_attr
from tests.conftest import make_attempt, make_order

NOW_EPOCH = 1797206400
NOW_ISO = "2026-12-14T00:00:00Z"


def _make_recording_shopify_client(
    synthetic_secrets: dict[str, str],
) -> tuple[ShopifyAdminGraphQLClient, list[str]]:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        query = body.get("query", "")
        if "draftOrderComplete" in query:
            calls.append("draftOrderComplete")
            return httpx.Response(
                200,
                json={
                    "data": {
                        "draftOrderComplete": {
                            "draftOrder": {
                                "id": "gid://shopify/DraftOrder/9001",
                                "order": {"id": "gid://shopify/Order/9001"},
                            },
                            "userErrors": [],
                        }
                    }
                },
            )
        if "orderCancel" in query:
            calls.append("orderCancel")
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderCancel": {
                            "job": {"id": "gid://shopify/Job/1", "done": True},
                            "orderCancelUserErrors": [],
                        }
                    }
                },
            )
        if "orderMarkAsPaid" in query:
            calls.append("orderMarkAsPaid")
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderMarkAsPaid": {
                            "order": {
                                "id": "gid://shopify/Order/5001001",
                                "displayFinancialStatus": "PAID",
                            },
                            "userErrors": [],
                        }
                    }
                },
            )
        calls.append("unknown")
        return httpx.Response(404)

    client = ShopifyAdminGraphQLClient(
        admin_token=synthetic_secrets["shopify_admin_token"],
        transport=httpx.MockTransport(handler),
    )
    return client, calls


def _make_service(
    *,
    repo: Any,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    shopify_client: ShopifyAdminGraphQLClient,
    now_epoch: int = NOW_EPOCH,
) -> ReconciliationService:
    return ReconciliationService(
        repo=repo,
        pey_client=PeyCoDiClient(
            base_url=settings.pey_base_url,
            api_key=synthetic_secrets["pey_api_key"],
            transport=httpx.MockTransport(lambda req: httpx.Response(404)),
        ),
        shopify_client=shopify_client,
        settings=settings,
        now_epoch_fn=lambda: now_epoch,
    )


class _InterleavingRepo:
    """Proxy repo that injects a one-shot concurrent hook right after lease/expiry acquisition."""

    def __init__(
        self,
        inner: DynamoRepository,
        *,
        after_claim_sync: Callable[[Order], None] | None = None,
        after_mark_expired: Callable[[Order], None] | None = None,
    ) -> None:
        self._inner = inner
        self._after_claim_sync = after_claim_sync
        self._after_mark_expired = after_mark_expired

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def claim_shopify_sync(self, *args: Any, **kwargs: Any) -> Order:
        claimed = self._inner.claim_shopify_sync(*args, **kwargs)
        if self._after_claim_sync is not None:
            hook = self._after_claim_sync
            self._after_claim_sync = None
            hook(claimed)
        return claimed

    def mark_order_expired_if_unpaid(self, *args: Any, **kwargs: Any) -> Order:
        expired = self._inner.mark_order_expired_if_unpaid(*args, **kwargs)
        if self._after_mark_expired is not None:
            hook = self._after_mark_expired
            self._after_mark_expired = None
            hook(expired)
        return expired


def _setup_issued_order(
    repo: DynamoRepository,
    *,
    shopify_order_id: str,
    order_token: str,
    attempt_id: str,
    payable_id: str,
    expected_amount_centavos: int = 35000,
    shopify_order_gid: str | None = "gid://shopify/Order/5001001",
    shopify_draft_order_gid: str | None = None,
) -> tuple[Order, Attempt]:
    order, _ = repo.create_order(
        make_order(
            shopify_order_id=shopify_order_id,
            order_token=order_token,
            expected_amount_centavos=expected_amount_centavos,
            shopify_order_gid=shopify_order_gid,
            shopify_draft_order_gid=shopify_draft_order_gid,
        )
    )
    attempt = make_attempt(
        attempt_id=attempt_id,
        shopify_order_id=shopify_order_id,
        channel=Channel.QR,
        requested_amount_centavos=expected_amount_centavos,
        idempotency_key=f"idem_{attempt_id}",
    )
    order, attempt = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        attempt,
        expected_order_version=order.version,
        now_iso=NOW_ISO,
    )
    attempt = repo.transition_attempt_to_in_flight(
        order.shop_domain,
        order.shopify_order_id,
        attempt.attempt_id,
        expected_version=attempt.version,
        now_iso=NOW_ISO,
    )
    attempt = repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        attempt.attempt_id,
        expected_version=attempt.version,
        now_iso=NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH + 20,
        pey_qr_id=payable_id,
        pey_payable_id=payable_id,
    )
    return order, attempt


def _setup_paid_pending_sync_order(
    repo: DynamoRepository,
    *,
    shopify_order_id: str,
    order_token: str,
    attempt_id: str,
    payable_id: str,
    tx_id: str,
    expected_amount_centavos: int = 35000,
    shopify_order_gid: str | None = "gid://shopify/Order/5001001",
    shopify_draft_order_gid: str | None = None,
) -> tuple[Order, Attempt]:
    order, attempt = _setup_issued_order(
        repo,
        shopify_order_id=shopify_order_id,
        order_token=order_token,
        attempt_id=attempt_id,
        payable_id=payable_id,
        expected_amount_centavos=expected_amount_centavos,
        shopify_order_gid=shopify_order_gid,
        shopify_draft_order_gid=shopify_draft_order_gid,
    )
    res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=attempt.attempt_id,
        transaction_id=tx_id,
        amount_centavos=expected_amount_centavos,
        channel=Channel.QR,
        payable_id=payable_id,
        source="webhook",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )
    assert res.order.status == OrderStatus.PAID
    assert res.order.shopify_sync_status == ShopifySyncStatus.PENDING_SYNC
    return res.order, res.attempt


@pytest.mark.parametrize("use_draft_order", [False, True])
def test_sync_toctou_concurrent_overpayment_during_syncing_aborts_shopify_mutations(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    use_draft_order: bool,
) -> None:
    """Overpayment racing between claim_shopify_sync and Shopify mutation clears SYNCING & aborts."""
    paid_order, attempt = _setup_paid_pending_sync_order(
        repo,
        shopify_order_id="7101" if not use_draft_order else "7102",
        order_token="tok_7101" if not use_draft_order else "tok_7102",
        attempt_id="att_7101" if not use_draft_order else "att_7102",
        payable_id="qr_7101" if not use_draft_order else "qr_7102",
        tx_id="tx_7101_init" if not use_draft_order else "tx_7102_init",
        shopify_order_gid=None if use_draft_order else "gid://shopify/Order/7101",
        shopify_draft_order_gid="gid://shopify/DraftOrder/7102" if use_draft_order else None,
    )
    overpay_results: list[Order] = []

    def inject_overpayment(claimed: Order) -> None:
        assert claimed.shopify_sync_status == ShopifySyncStatus.SYNCING
        assert claimed.shopify_sync_lease_until_epoch is not None
        over = repo.apply_verified_payment(
            shop_domain=claimed.shop_domain,
            shopify_order_id=claimed.shopify_order_id,
            attempt_id=attempt.attempt_id,
            transaction_id=f"tx_{claimed.shopify_order_id}_overpay",
            amount_centavos=35000,
            channel=Channel.QR,
            payable_id=attempt.pey_payable_id or "qr_overpay",
            source="poll",
            now_epoch=NOW_EPOCH + 1,
            now_iso=NOW_ISO,
        )
        assert over.ledger.ledger_status == LedgerStatus.IN_REVIEW
        assert over.ledger.review_reason == "OVERPAYMENT"
        overpay_results.append(over.order)

    shopify_client, shopify_calls = _make_recording_shopify_client(synthetic_secrets)
    proxy_repo = _InterleavingRepo(repo, after_claim_sync=inject_overpayment)
    svc = _make_service(
        repo=proxy_repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        shopify_client=shopify_client,
    )

    result = svc.sync_shopify_order_if_needed(paid_order)

    assert shopify_calls == []
    assert len(overpay_results) == 1
    assert overpay_results[0].status == OrderStatus.NEEDS_REVIEW
    assert overpay_results[0].shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert overpay_results[0].shopify_sync_lease_until_epoch is None
    assert overpay_results[0].shopify_marked_paid is False

    assert result.status == OrderStatus.NEEDS_REVIEW
    assert result.shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert result.shopify_sync_lease_until_epoch is None
    assert result.shopify_marked_paid is False
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 10_000) == []


def test_sync_toctou_stale_lease_version_mismatch_aborts_before_order_mark_as_paid(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """If version advances between claim_shopify_sync and order_mark_as_paid, sync aborts safely."""
    paid_order, _ = _setup_paid_pending_sync_order(
        repo,
        shopify_order_id="7103",
        order_token="tok_7103",
        attempt_id="att_7103",
        payable_id="qr_7103",
        tx_id="tx_7103",
        shopify_order_gid="gid://shopify/Order/7103",
    )

    def bump_order_version_concurrently(claimed: Order) -> None:
        # Simulate another worker stealing an expired lease or mutating order version.
        repo.set_shopify_order_gid(
            claimed.shop_domain,
            claimed.shopify_order_id,
            "gid://shopify/Order/7103",
            expected_version=claimed.version,
            now_iso=NOW_ISO,
        )

    shopify_client, shopify_calls = _make_recording_shopify_client(synthetic_secrets)
    proxy_repo = _InterleavingRepo(repo, after_claim_sync=bump_order_version_concurrently)
    svc = _make_service(
        repo=proxy_repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        shopify_client=shopify_client,
    )

    result = svc.sync_shopify_order_if_needed(paid_order)
    assert shopify_calls == []
    assert result.shopify_marked_paid is False
    assert result.version == paid_order.version + 2


def test_complete_and_fail_shopify_sync_rejected_on_needs_review_and_stale_version(
    repo: DynamoRepository,
    dynamodb_client: Any,
) -> None:
    """complete_shopify_sync and fail_shopify_sync enforce #s = :paid and optional version."""
    # Case A: Overpayment while SYNCING clears sync status to NOT_READY; direct complete/fail fail.
    paid_a, att_a = _setup_paid_pending_sync_order(
        repo,
        shopify_order_id="7104",
        order_token="tok_7104",
        attempt_id="att_7104",
        payable_id="qr_7104",
        tx_id="tx_7104",
    )
    claimed_a = repo.claim_shopify_sync(
        paid_a.shop_domain,
        paid_a.shopify_order_id,
        expected_version=paid_a.version,
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    repo.apply_verified_payment(
        shop_domain=claimed_a.shop_domain,
        shopify_order_id=claimed_a.shopify_order_id,
        attempt_id=att_a.attempt_id,
        transaction_id="tx_7104_over",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_7104",
        source="webhook",
        now_epoch=NOW_EPOCH + 1,
        now_iso=NOW_ISO,
    )
    with pytest.raises(StateConflictError):
        repo.complete_shopify_sync(
            claimed_a.shop_domain,
            claimed_a.shopify_order_id,
            "gid://shopify/Order/7104",
            NOW_ISO,
            expected_version=None,
        )
    with pytest.raises(StateConflictError):
        repo.fail_shopify_sync(
            claimed_a.shop_domain,
            claimed_a.shopify_order_id,
            NOW_EPOCH + 60,
            NOW_ISO,
            expected_version=None,
        )
    reloaded_a = repo.get_order(claimed_a.shop_domain, claimed_a.shopify_order_id)
    assert reloaded_a is not None
    assert reloaded_a.status == OrderStatus.NEEDS_REVIEW
    assert reloaded_a.shopify_marked_paid is False
    assert reloaded_a.shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 10_000) == []

    # Case B: Isolate #s = :paid when status=NEEDS_REVIEW while shopify_sync_status=SYNCING.
    paid_b, _ = _setup_paid_pending_sync_order(
        repo,
        shopify_order_id="7105",
        order_token="tok_7105",
        attempt_id="att_7105",
        payable_id="qr_7105",
        tx_id="tx_7105",
    )
    claimed_b = repo.claim_shopify_sync(
        paid_b.shop_domain,
        paid_b.shopify_order_id,
        expected_version=paid_b.version,
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    dynamodb_client.update_item(
        TableName=repo.table_name,
        Key={"PK": _to_ddb_attr(claimed_b.pk), "SK": _to_ddb_attr("META")},
        UpdateExpression="SET #s = :review REMOVE GSI2PK, GSI2SK",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":review": _to_ddb_attr(OrderStatus.NEEDS_REVIEW.value)},
    )
    with pytest.raises(StateConflictError):
        repo.complete_shopify_sync(
            claimed_b.shop_domain,
            claimed_b.shopify_order_id,
            "gid://shopify/Order/7105",
            NOW_ISO,
            expected_version=None,
        )
    with pytest.raises(StateConflictError):
        repo.fail_shopify_sync(
            claimed_b.shop_domain,
            claimed_b.shopify_order_id,
            NOW_EPOCH + 60,
            NOW_ISO,
            expected_version=None,
        )
    reloaded_b = repo.get_order(claimed_b.shop_domain, claimed_b.shopify_order_id)
    assert reloaded_b is not None
    assert reloaded_b.shopify_marked_paid is False
    assert reloaded_b.shopify_sync_status == ShopifySyncStatus.SYNCING
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 10_000) == []

    # Case C: Stale expected_version mismatch on PAID + SYNCING rejects both without mutating.
    paid_c, _ = _setup_paid_pending_sync_order(
        repo,
        shopify_order_id="7106",
        order_token="tok_7106",
        attempt_id="att_7106",
        payable_id="qr_7106",
        tx_id="tx_7106",
    )
    claimed_c = repo.claim_shopify_sync(
        paid_c.shop_domain,
        paid_c.shopify_order_id,
        expected_version=paid_c.version,
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    stale_version = claimed_c.version - 1
    with pytest.raises(StateConflictError):
        repo.complete_shopify_sync(
            claimed_c.shop_domain,
            claimed_c.shopify_order_id,
            "gid://shopify/Order/7106",
            NOW_ISO,
            expected_version=stale_version,
        )
    with pytest.raises(StateConflictError):
        repo.fail_shopify_sync(
            claimed_c.shop_domain,
            claimed_c.shopify_order_id,
            NOW_EPOCH + 60,
            NOW_ISO,
            expected_version=stale_version,
        )
    reloaded_c = repo.get_order(claimed_c.shop_domain, claimed_c.shopify_order_id)
    assert reloaded_c is not None
    assert reloaded_c.shopify_marked_paid is False
    assert reloaded_c.shopify_sync_status == ShopifySyncStatus.SYNCING


def test_post_sync_overpayment_preserves_shopify_marked_paid_and_synced_status(
    repo: DynamoRepository,
) -> None:
    """Overpayment arriving after SYNCED moves Order to NEEDS_REVIEW while preserving SYNCED."""
    paid_order, attempt = _setup_paid_pending_sync_order(
        repo,
        shopify_order_id="7107",
        order_token="tok_7107",
        attempt_id="att_7107",
        payable_id="qr_7107",
        tx_id="tx_7107_init",
    )
    claimed = repo.claim_shopify_sync(
        paid_order.shop_domain,
        paid_order.shopify_order_id,
        expected_version=paid_order.version,
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    synced = repo.complete_shopify_sync(
        claimed.shop_domain,
        claimed.shopify_order_id,
        "gid://shopify/Order/7107",
        NOW_ISO,
        expected_version=claimed.version,
    )
    assert synced.shopify_marked_paid is True
    assert synced.shopify_sync_status == ShopifySyncStatus.SYNCED

    over = repo.apply_verified_payment(
        shop_domain=synced.shop_domain,
        shopify_order_id=synced.shopify_order_id,
        attempt_id=attempt.attempt_id,
        transaction_id="tx_7107_over",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_7107",
        source="webhook",
        now_epoch=NOW_EPOCH + 5,
        now_iso=NOW_ISO,
    )
    assert over.ledger.ledger_status == LedgerStatus.IN_REVIEW
    assert over.ledger.review_reason == "OVERPAYMENT"
    assert over.order.status == OrderStatus.NEEDS_REVIEW
    assert over.order.review_reason == "OVERPAYMENT"
    assert over.order.shopify_marked_paid is True
    assert over.order.shopify_sync_status == ShopifySyncStatus.SYNCED
    assert over.order.shopify_mark_paid_at == NOW_ISO
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 10_000) == []


def test_restock_toctou_concurrent_late_payment_during_pending_restock_aborts_order_cancel(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """Late payment arriving after PENDING_RESTOCK clears restock status and aborts orderCancel."""
    order, attempt = _setup_issued_order(
        repo,
        shopify_order_id="7201",
        order_token="tok_7201",
        attempt_id="att_7201",
        payable_id="qr_7201",
        shopify_order_gid="gid://shopify/Order/7201",
    )
    expired_att = repo.expire_attempt(
        order.shop_domain,
        order.shopify_order_id,
        attempt.attempt_id,
        expected_version=attempt.version,
        now_iso=NOW_ISO,
    )
    late_results: list[Order] = []

    def inject_late_payment(expired_order: Order) -> None:
        assert expired_order.status == OrderStatus.EXPIRED
        assert expired_order.shopify_restock_status == "PENDING_RESTOCK"
        late = repo.apply_verified_payment(
            shop_domain=expired_order.shop_domain,
            shopify_order_id=expired_order.shopify_order_id,
            attempt_id=expired_att.attempt_id,
            transaction_id="tx_7201_late",
            amount_centavos=35000,
            channel=Channel.QR,
            payable_id="qr_7201",
            source="webhook",
            now_epoch=NOW_EPOCH + 100,
            now_iso=NOW_ISO,
        )
        assert late.ledger.ledger_status == LedgerStatus.IN_REVIEW
        assert late.ledger.review_reason == "LATE_PAYMENT_AFTER_EXPIRY"
        late_results.append(late.order)

    shopify_client, shopify_calls = _make_recording_shopify_client(synthetic_secrets)
    proxy_repo = _InterleavingRepo(repo, after_mark_expired=inject_late_payment)
    svc = _make_service(
        repo=proxy_repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        shopify_client=shopify_client,
    )

    expired_cnt, restocked_cnt = svc._maybe_cancel_expired_unpaid_order(expired_att, NOW_ISO)

    assert (expired_cnt, restocked_cnt) == (1, 0)
    assert shopify_calls == []
    assert len(late_results) == 1
    assert late_results[0].status == OrderStatus.NEEDS_REVIEW
    assert late_results[0].shopify_restock_status == "NONE"

    final_order = repo.get_order(order.shop_domain, order.shopify_order_id)
    assert final_order is not None
    assert final_order.status == OrderStatus.NEEDS_REVIEW
    assert final_order.shopify_restock_status == "NONE"
    assert final_order.paid_amount_centavos == 35000
    assert final_order.shopify_marked_paid is False


def test_complete_and_fail_shopify_restock_rejected_when_paid_positive_or_not_expired(
    repo: DynamoRepository,
    dynamodb_client: Any,
) -> None:
    """complete_shopify_restock and fail_shopify_restock enforce #s = :expired AND paid = 0."""
    # Case A: Late payment moves EXPIRED -> NEEDS_REVIEW and clears restock status to NONE.
    order_a, att_a = _setup_issued_order(
        repo,
        shopify_order_id="7202",
        order_token="tok_7202",
        attempt_id="att_7202",
        payable_id="qr_7202",
        shopify_order_gid="gid://shopify/Order/7202",
    )
    expired_att_a = repo.expire_attempt(
        order_a.shop_domain, order_a.shopify_order_id, att_a.attempt_id, att_a.version, NOW_ISO
    )
    expired_a = repo.mark_order_expired_if_unpaid(
        order_a.shop_domain, order_a.shopify_order_id, order_a.version, NOW_ISO
    )
    assert expired_a.shopify_restock_status == "PENDING_RESTOCK"

    repo.apply_verified_payment(
        shop_domain=order_a.shop_domain,
        shopify_order_id=order_a.shopify_order_id,
        attempt_id=expired_att_a.attempt_id,
        transaction_id="tx_7202_late",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_7202",
        source="webhook",
        now_epoch=NOW_EPOCH + 100,
        now_iso=NOW_ISO,
    )
    with pytest.raises(StateConflictError):
        repo.complete_shopify_restock(
            order_a.shop_domain,
            order_a.shopify_order_id,
            NOW_ISO,
            expected_version=None,
        )
    with pytest.raises(StateConflictError):
        repo.fail_shopify_restock(
            order_a.shop_domain,
            order_a.shopify_order_id,
            NOW_ISO,
            expected_version=None,
        )
    reloaded_a = repo.get_order(order_a.shop_domain, order_a.shopify_order_id)
    assert reloaded_a is not None
    assert reloaded_a.status == OrderStatus.NEEDS_REVIEW
    assert reloaded_a.shopify_restock_status == "NONE"

    # Case B: Isolate paid_amount_centavos = :zero guard when status=EXPIRED & PENDING_RESTOCK.
    order_b, att_b = _setup_issued_order(
        repo,
        shopify_order_id="7203",
        order_token="tok_7203",
        attempt_id="att_7203",
        payable_id="qr_7203",
        shopify_order_gid="gid://shopify/Order/7203",
    )
    repo.expire_attempt(
        order_b.shop_domain, order_b.shopify_order_id, att_b.attempt_id, att_b.version, NOW_ISO
    )
    expired_b = repo.mark_order_expired_if_unpaid(
        order_b.shop_domain, order_b.shopify_order_id, order_b.version, NOW_ISO
    )
    dynamodb_client.update_item(
        TableName=repo.table_name,
        Key={"PK": _to_ddb_attr(expired_b.pk), "SK": _to_ddb_attr("META")},
        UpdateExpression="SET paid_amount_centavos = :paid",
        ExpressionAttributeValues={":paid": _to_ddb_attr(35000)},
    )
    with pytest.raises(StateConflictError):
        repo.complete_shopify_restock(
            order_b.shop_domain,
            order_b.shopify_order_id,
            NOW_ISO,
            expected_version=None,
        )
    with pytest.raises(StateConflictError):
        repo.fail_shopify_restock(
            order_b.shop_domain,
            order_b.shopify_order_id,
            NOW_ISO,
            expected_version=None,
        )
    reloaded_b = repo.get_order(order_b.shop_domain, order_b.shopify_order_id)
    assert reloaded_b is not None
    assert reloaded_b.shopify_restock_status == "PENDING_RESTOCK"


def test_post_restock_late_payment_preserves_restocked_and_isolates_to_needs_review(
    repo: DynamoRepository,
) -> None:
    """Late payment arriving after RESTOCKED moves Order to NEEDS_REVIEW and preserves RESTOCKED."""
    order, attempt = _setup_issued_order(
        repo,
        shopify_order_id="7204",
        order_token="tok_7204",
        attempt_id="att_7204",
        payable_id="qr_7204",
        shopify_order_gid="gid://shopify/Order/7204",
    )
    expired_att = repo.expire_attempt(
        order.shop_domain, order.shopify_order_id, attempt.attempt_id, attempt.version, NOW_ISO
    )
    expired_order = repo.mark_order_expired_if_unpaid(
        order.shop_domain, order.shopify_order_id, order.version, NOW_ISO
    )
    restocked = repo.complete_shopify_restock(
        expired_order.shop_domain,
        expired_order.shopify_order_id,
        NOW_ISO,
        expected_version=expired_order.version,
    )
    assert restocked.status == OrderStatus.EXPIRED
    assert restocked.shopify_restock_status == "RESTOCKED"
    assert restocked.paid_amount_centavos == 0

    late = repo.apply_verified_payment(
        shop_domain=restocked.shop_domain,
        shopify_order_id=restocked.shopify_order_id,
        attempt_id=expired_att.attempt_id,
        transaction_id="tx_7204_late",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_7204",
        source="webhook",
        now_epoch=NOW_EPOCH + 500,
        now_iso=NOW_ISO,
    )
    assert late.ledger.ledger_status == LedgerStatus.IN_REVIEW
    assert late.ledger.review_reason == "LATE_PAYMENT_AFTER_EXPIRY"
    assert late.order.status == OrderStatus.NEEDS_REVIEW
    assert late.order.review_reason == "LATE_PAYMENT_AFTER_EXPIRY"
    assert late.order.shopify_restock_status == "RESTOCKED"
    assert late.order.shopify_marked_paid is False
    assert late.order.shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 10_000) == []
