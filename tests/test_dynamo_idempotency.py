"""Exhaustive moto DynamoDB tests for conditional writes, transactions, outbox, and inbox."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from shopify_codi.domain.exceptions import (
    DuplicateIdempotencyError,
    StateConflictError,
    WebhookConflictError,
)
from shopify_codi.domain.models import (
    AttemptStatus,
    Channel,
    LedgerStatus,
    OrderStatus,
    ShopifySyncStatus,
    WebhookProcessingStatus,
    WebhookProvider,
)
from shopify_codi.storage.dynamo_repo import DynamoRepository
from tests.conftest import make_attempt, make_order

NOW_EPOCH = 1797206400
NOW_ISO = "2026-12-14T00:00:00Z"


def test_create_order_idempotency_and_amount_mismatch(repo: DynamoRepository) -> None:
    order = make_order(expected_amount_centavos=35000)
    created_order, created = repo.create_order(order)
    assert created is True
    assert created_order.shopify_order_id == "5001001"

    # Re-sending identical order returns existing order idempotently.
    dup_order, dup_created = repo.create_order(make_order(expected_amount_centavos=35000))
    assert dup_created is False
    assert dup_order.order_token == order.order_token

    # Token GSI1 lookup matches.
    by_token = repo.get_order_by_token(order.order_token)
    assert by_token is not None
    assert by_token.shopify_order_id == order.shopify_order_id

    # Mismatched expected amount raises DuplicateIdempotencyError.
    with pytest.raises(DuplicateIdempotencyError):
        repo.create_order(make_order(expected_amount_centavos=42000))


def test_attach_draft_order_gid_and_version_conflict(repo: DynamoRepository) -> None:
    order, _ = repo.create_order(make_order(shopify_order_gid=None))
    updated = repo.attach_draft_order_gid(
        order.shop_domain,
        order.shopify_order_id,
        "gid://shopify/DraftOrder/9001",
        expected_version=1,
        now_iso=NOW_ISO,
    )
    assert updated.shopify_draft_order_gid == "gid://shopify/DraftOrder/9001"
    assert updated.version == 2

    with pytest.raises(StateConflictError):
        repo.attach_draft_order_gid(
            order.shop_domain,
            order.shopify_order_id,
            "gid://shopify/DraftOrder/9999",
            expected_version=1,
            now_iso=NOW_ISO,
        )

    final = repo.set_shopify_order_gid(
        order.shop_domain,
        order.shopify_order_id,
        "gid://shopify/Order/5001001",
        expected_version=2,
        now_iso=NOW_ISO,
    )
    assert final.shopify_order_gid == "gid://shopify/Order/5001001"
    assert final.version == 3


def test_reserve_attempt_prevents_concurrent_and_duplicate_active_attempts(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(make_order())

    # Concurrent threads racing to reserve the first attempt: exactly 1 succeeds.
    def _try_reserve(idx: int) -> str:
        att = make_attempt(
            attempt_id=f"att_race_{idx}",
            idempotency_key=f"idem_race_{idx}",
        )
        repo.reserve_attempt(
            order.shop_domain,
            order.shopify_order_id,
            att,
            expected_order_version=1,
            now_iso=NOW_ISO,
        )
        return att.attempt_id

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_try_reserve, i) for i in range(4)]

    successes = []
    conflicts = 0
    for fut in futures:
        try:
            successes.append(fut.result())
        except StateConflictError:
            conflicts += 1

    assert len(successes) == 1
    assert conflicts == 3

    reloaded_order = repo.get_order(order.shop_domain, order.shopify_order_id)
    assert reloaded_order is not None
    assert reloaded_order.active_attempt_id == successes[0]
    assert reloaded_order.status == OrderStatus.CODI_ISSUED

    # Replacing an active RESERVED / IN_FLIGHT / AWAITING_PAYMENT / OUTCOME_UNKNOWN attempt fails.
    with pytest.raises(StateConflictError):
        repo.reserve_attempt(
            order.shop_domain,
            order.shopify_order_id,
            make_attempt(attempt_id="att_conflict_2", idempotency_key="idem_2"),
            expected_order_version=reloaded_order.version,
            now_iso=NOW_ISO,
        )

    # Transition active attempt IN_FLIGHT -> FAILED_PRE_SEND, then replacement succeeds.
    in_flight = repo.transition_attempt_to_in_flight(
        order.shop_domain,
        order.shopify_order_id,
        successes[0],
        expected_version=1,
        now_iso=NOW_ISO,
    )
    assert in_flight.status == AttemptStatus.IN_FLIGHT

    failed = repo.transition_attempt_to_failed_pre_send(
        order.shop_domain,
        order.shopify_order_id,
        successes[0],
        expected_version=in_flight.version,
        failure_reason="PEY_422_INVALID_PHONE",
        now_iso=NOW_ISO,
    )
    assert failed.status == AttemptStatus.FAILED_PRE_SEND
    assert repo.query_open_reconciliation_attempts(NOW_EPOCH + 1000) == []

    order_after_fail, fallback_att = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(attempt_id="att_qr_fallback", channel=Channel.QR, idempotency_key="idem_fb"),
        expected_order_version=reloaded_order.version,
        now_iso=NOW_ISO,
    )
    assert order_after_fail.active_attempt_id == "att_qr_fallback"
    assert fallback_att.channel == Channel.QR


def test_in_flight_to_awaiting_payment_rereads_settled_paid_on_race(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(make_order())
    order, att = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(attempt_id="att_race_paid", channel=Channel.PN),
        expected_order_version=order.version,
        now_iso=NOW_ISO,
    )
    in_flight = repo.transition_attempt_to_in_flight(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        expected_version=att.version,
        now_iso=NOW_ISO,
    )

    # Racing webhook settles the IN_FLIGHT attempt before POST /codi/pn ack updates DDB.
    applied = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_race_01",
        amount_centavos=35000,
        channel=Channel.PN,
        payable_id="codi_pn_01",
        source="webhook",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )
    assert applied.attempt.status == AttemptStatus.PAID

    # Now the delayed issuance writer attempts IN_FLIGHT -> AWAITING_PAYMENT with stale version.
    # It MUST re-read and return the settled PAID attempt without raising or overwriting PAID.
    resolved = repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        expected_version=in_flight.version,
        now_iso=NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH + 18,
        pey_codi_id="codi_pn_01",
        pey_transaction_id="tx_race_01",
    )
    assert resolved.status == AttemptStatus.PAID
    assert resolved.pey_transaction_id == "tx_race_01"

    # Same guarantee for IN_FLIGHT -> OUTCOME_UNKNOWN racing PAID.
    resolved_unknown = repo.transition_attempt_to_outcome_unknown(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        expected_version=in_flight.version,
        next_poll_at_epoch=NOW_EPOCH + 18,
        failure_reason="TIMEOUT",
        now_iso=NOW_ISO,
    )
    assert resolved_unknown.status == AttemptStatus.PAID


def test_out_of_order_webhook_before_issue_ack_lookup_and_settle(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(make_order())
    order, att = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(attempt_id="att_ooo_01", channel=Channel.QR),
        expected_order_version=order.version,
        now_iso=NOW_ISO,
    )
    repo.transition_attempt_to_in_flight(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        expected_version=att.version,
        now_iso=NOW_ISO,
    )

    # Neither tx_id nor payable_id is indexed on GSI1 yet.
    assert repo.find_attempt_by_tx_id("tx_ooo_99") is None
    assert repo.find_attempt_by_payable_id("qr_ooo_99") is None

    # Fallback resolution using externalMetadata (shop_domain, shopify_order_id, connector_attempt_ref).
    resolved = repo.resolve_attempt_for_webhook(
        transaction_id="tx_ooo_99",
        payable_id="qr_ooo_99",
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        connector_attempt_ref="att_ooo_01",
    )
    assert resolved is not None
    assert resolved.attempt_id == "att_ooo_01"

    res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=resolved.attempt_id,
        transaction_id="tx_ooo_99",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_ooo_99",
        source="webhook",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )
    assert res.is_duplicate is False
    assert res.order.status == OrderStatus.PAID
    assert res.attempt.status == AttemptStatus.PAID
    # GSI1 lookup by payable_id now succeeds because apply_verified_payment indexed it.
    assert repo.find_attempt_by_payable_id("qr_ooo_99") is not None


def test_apply_verified_payment_duplicate_tx_and_split_partial_to_shopify_outbox_lifecycle(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(make_order(expected_amount_centavos=50000))

    # First split attempt for MXN 200.00 (20000 centavos).
    order, att1 = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(attempt_id="att_part_1", requested_amount_centavos=20000, idempotency_key="k1"),
        expected_order_version=order.version,
        now_iso=NOW_ISO,
    )
    att1 = repo.transition_attempt_to_in_flight(
        order.shop_domain, order.shopify_order_id, att1.attempt_id, att1.version, NOW_ISO
    )
    att1 = repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att1.attempt_id,
        att1.version,
        NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH + 22,
        pey_qr_id="qr_part_1",
        pey_payable_id="qr_part_1",
        qr_string="CODI_QR_1",
    )
    assert len(repo.query_open_reconciliation_attempts(NOW_EPOCH + 30)) == 1

    part_res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att1.attempt_id,
        transaction_id="tx_part_1",
        amount_centavos=20000,
        channel=Channel.QR,
        payable_id="qr_part_1",
        source="webhook",
        now_epoch=NOW_EPOCH + 5,
        now_iso=NOW_ISO,
    )
    assert part_res.is_duplicate is False
    assert part_res.order.status == OrderStatus.PARTIALLY_PAID
    assert part_res.order.paid_amount_centavos == 20000
    assert part_res.order.remaining_amount_centavos == 30000
    assert part_res.order.shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert part_res.attempt.status == AttemptStatus.PAID
    # Open poll index & Shopify sync outbox must both be empty on partial settlement.
    assert repo.query_open_reconciliation_attempts(NOW_EPOCH + 100) == []
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 100) == []

    # Duplicate delivery of tx_part_1 must be ignored without double-crediting.
    dup_res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att1.attempt_id,
        transaction_id="tx_part_1",
        amount_centavos=20000,
        channel=Channel.QR,
        payable_id="qr_part_1",
        source="poll",
        now_epoch=NOW_EPOCH + 6,
        now_iso=NOW_ISO,
    )
    assert dup_res.is_duplicate is True
    assert dup_res.order.paid_amount_centavos == 20000
    assert len(dup_res.order.payments) == 1

    # Second split attempt for remaining MXN 300.00 (30000 centavos).
    order2, att2 = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(attempt_id="att_part_2", requested_amount_centavos=30000, idempotency_key="k2"),
        expected_order_version=part_res.order.version,
        now_iso=NOW_ISO,
    )
    att2 = repo.transition_attempt_to_in_flight(
        order2.shop_domain, order2.shopify_order_id, att2.attempt_id, att2.version, NOW_ISO
    )
    att2 = repo.transition_attempt_to_awaiting_payment(
        order2.shop_domain,
        order2.shopify_order_id,
        att2.attempt_id,
        att2.version,
        NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH + 30,
        pey_qr_id="qr_part_2",
        pey_payable_id="qr_part_2",
        qr_string="CODI_QR_2",
    )

    full_res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att2.attempt_id,
        transaction_id="tx_part_2",
        amount_centavos=30000,
        channel=Channel.QR,
        payable_id="qr_part_2",
        source="poll",
        now_epoch=NOW_EPOCH + 30,
        now_iso=NOW_ISO,
    )
    assert full_res.is_duplicate is False
    assert full_res.order.status == OrderStatus.PAID
    assert full_res.order.paid_amount_centavos == 50000
    assert full_res.order.remaining_amount_centavos == 0
    assert full_res.order.shopify_sync_status == ShopifySyncStatus.PENDING_SYNC
    assert len(full_res.order.payments) == 2

    # Outbox query returns the PAID order awaiting Shopify sync.
    pending_syncs = repo.query_pending_shopify_syncs(NOW_EPOCH + 35)
    assert [o.shopify_order_id for o in pending_syncs] == [order.shopify_order_id]

    # Worker 1 claims sync lease.
    claimed = repo.claim_shopify_sync(
        order.shop_domain,
        order.shopify_order_id,
        expected_version=full_res.order.version,
        now_epoch=NOW_EPOCH + 40,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    assert claimed.shopify_sync_status == ShopifySyncStatus.SYNCING
    assert claimed.shopify_sync_attempts == 1
    assert claimed.shopify_sync_lease_until_epoch == NOW_EPOCH + 100

    # Competing worker cannot steal an active lease.
    with pytest.raises(StateConflictError):
        repo.claim_shopify_sync(
            order.shop_domain,
            order.shopify_order_id,
            expected_version=claimed.version,
            now_epoch=NOW_EPOCH + 50,
            now_iso=NOW_ISO,
            lease_seconds=60,
        )

    # After lease expires, another worker can reclaim; test failure then retry -> complete.
    reclaimed = repo.claim_shopify_sync(
        order.shop_domain,
        order.shopify_order_id,
        expected_version=claimed.version,
        now_epoch=NOW_EPOCH + 101,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    assert reclaimed.shopify_sync_attempts == 2

    failed_sync = repo.fail_shopify_sync(
        order.shop_domain,
        order.shopify_order_id,
        next_retry_epoch=NOW_EPOCH + 120,
        now_iso=NOW_ISO,
    )
    assert failed_sync.shopify_sync_status == ShopifySyncStatus.SYNC_FAILED
    assert len(repo.query_pending_shopify_syncs(NOW_EPOCH + 125)) == 1

    reclaimed_2 = repo.claim_shopify_sync(
        order.shop_domain,
        order.shopify_order_id,
        expected_version=failed_sync.version,
        now_epoch=NOW_EPOCH + 125,
        now_iso=NOW_ISO,
        lease_seconds=60,
    )
    synced = repo.complete_shopify_sync(
        order.shop_domain,
        order.shopify_order_id,
        shopify_order_gid="gid://shopify/Order/5001001",
        now_iso=NOW_ISO,
    )
    assert synced.shopify_sync_status == ShopifySyncStatus.SYNCED
    assert synced.shopify_marked_paid is True
    assert synced.shopify_mark_paid_at == NOW_ISO
    assert reclaimed_2.shopify_sync_attempts == 3
    # Outbox GSI2 keys are removed once SYNCED.
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 500) == []


def test_overpayment_same_qr_moves_order_to_needs_review_without_shopify_sync(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(make_order(expected_amount_centavos=35000))
    order, att = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(attempt_id="att_overpay", requested_amount_centavos=35000),
        expected_order_version=order.version,
        now_iso=NOW_ISO,
    )
    att = repo.transition_attempt_to_in_flight(
        order.shop_domain, order.shopify_order_id, att.attempt_id, att.version, NOW_ISO
    )
    att = repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        att.version,
        NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH + 22,
        pey_qr_id="qr_overpay",
        pey_payable_id="qr_overpay",
    )

    # First exact payment settles normally.
    first = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_overpay_1",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_overpay",
        source="webhook",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )
    assert first.order.status == OrderStatus.PAID
    assert first.order.shopify_sync_status == ShopifySyncStatus.PENDING_SYNC

    # Second payment arrives on the same already-PAID QR -> OVERPAYMENT review.
    second = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_overpay_2",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_overpay",
        source="webhook",
        now_epoch=NOW_EPOCH + 10,
        now_iso=NOW_ISO,
    )
    assert second.ledger.ledger_status == LedgerStatus.IN_REVIEW
    assert second.ledger.review_reason == "OVERPAYMENT"
    assert second.order.status == OrderStatus.NEEDS_REVIEW
    assert second.order.review_reason == "OVERPAYMENT"
    assert second.order.paid_amount_centavos == 70000
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 100) == []

    # Direct single-tx overpayment on an unpaid order also blocks PENDING_SYNC.
    order2, _ = repo.create_order(
        make_order(shopify_order_id="5001002", order_token="tok_5001002", expected_amount_centavos=10000)
    )
    order2, att2 = repo.reserve_attempt(
        order2.shop_domain,
        order2.shopify_order_id,
        make_attempt(
            attempt_id="att_overpay_single",
            shopify_order_id="5001002",
            requested_amount_centavos=10000,
            idempotency_key="idem_overpay_single",
        ),
        expected_order_version=order2.version,
        now_iso=NOW_ISO,
    )
    over_single = repo.apply_verified_payment(
        shop_domain=order2.shop_domain,
        shopify_order_id=order2.shopify_order_id,
        attempt_id=att2.attempt_id,
        transaction_id="tx_overpay_single",
        amount_centavos=15000,
        channel=Channel.QR,
        payable_id="qr_overpay_single",
        source="webhook",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )
    assert over_single.ledger.ledger_status == LedgerStatus.IN_REVIEW
    assert over_single.order.status == OrderStatus.NEEDS_REVIEW
    assert over_single.order.shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 100) == []


def test_late_payment_after_expiry_or_cancellation_goes_to_needs_review(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(make_order(shopify_order_id="5001003", order_token="tok_5001003"))
    order, att = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        make_attempt(
            attempt_id="att_late_1",
            shopify_order_id="5001003",
            idempotency_key="idem_late_1",
        ),
        expected_order_version=order.version,
        now_iso=NOW_ISO,
    )
    expired_att = repo.expire_attempt(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        expected_version=att.version,
        now_iso=NOW_ISO,
    )
    assert expired_att.status == AttemptStatus.EXPIRED

    late_res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=expired_att.attempt_id,
        transaction_id="tx_late_01",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_late_01",
        source="webhook",
        now_epoch=NOW_EPOCH + 1000,
        now_iso=NOW_ISO,
    )
    assert late_res.ledger.ledger_status == LedgerStatus.IN_REVIEW
    assert late_res.ledger.review_reason == "LATE_PAYMENT_AFTER_EXPIRY"
    assert late_res.order.status == OrderStatus.NEEDS_REVIEW
    assert late_res.order.shopify_sync_status == ShopifySyncStatus.NOT_READY
    assert repo.query_pending_shopify_syncs(NOW_EPOCH + 2000) == []

    # Cancel order also expires open attempts and leaves PAID orders untouched.
    order_c, _ = repo.create_order(make_order(shopify_order_id="5001004", order_token="tok_5001004"))
    order_c, att_c = repo.reserve_attempt(
        order_c.shop_domain,
        order_c.shopify_order_id,
        make_attempt(attempt_id="att_cancel", shopify_order_id="5001004", idempotency_key="idem_c"),
        expected_order_version=order_c.version,
        now_iso=NOW_ISO,
    )
    cancelled, expired_list = repo.cancel_order(order_c.shop_domain, order_c.shopify_order_id, NOW_ISO)
    assert cancelled is not None and cancelled.status == OrderStatus.CANCELLED
    assert [a.attempt_id for a in expired_list] == ["att_cancel"]
    assert expired_list[0].status == AttemptStatus.EXPIRED


def test_webhook_inbox_digest_mismatch_409_and_crash_lease_reclamation(
    repo: DynamoRepository,
) -> None:
    digest_a = "a" * 64
    digest_b = "b" * 64

    inbox, claimed = repo.claim_webhook_delivery(
        provider=WebhookProvider.PEY,
        delivery_id="wh_msg_001",
        payload_sha256=digest_a,
        event_type="codi.qr.payment_received",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
        lease_seconds=30,
    )
    assert claimed is True
    assert inbox.processing_status == WebhookProcessingStatus.RECEIVED
    assert inbox.locked_until_epoch == NOW_EPOCH + 30

    # Same delivery_id with different digest -> WebhookConflictError (HTTP 409).
    with pytest.raises(WebhookConflictError):
        repo.claim_webhook_delivery(
            provider=WebhookProvider.PEY,
            delivery_id="wh_msg_001",
            payload_sha256=digest_b,
            event_type="codi.qr.payment_received",
            now_epoch=NOW_EPOCH + 5,
            now_iso=NOW_ISO,
            lease_seconds=30,
        )

    # Same digest while active lease is held -> claimed=False.
    active_dup, claimed_active = repo.claim_webhook_delivery(
        provider=WebhookProvider.PEY,
        delivery_id="wh_msg_001",
        payload_sha256=digest_a,
        event_type="codi.qr.payment_received",
        now_epoch=NOW_EPOCH + 10,
        now_iso=NOW_ISO,
        lease_seconds=30,
    )
    assert claimed_active is False
    assert active_dup.processing_status == WebhookProcessingStatus.RECEIVED

    # Simulate worker crash: lease expires at NOW_EPOCH + 30 -> another worker reclaims atomically.
    reclaimed, claimed_after_expiry = repo.claim_webhook_delivery(
        provider=WebhookProvider.PEY,
        delivery_id="wh_msg_001",
        payload_sha256=digest_a,
        event_type="codi.qr.payment_received",
        now_epoch=NOW_EPOCH + 31,
        now_iso=NOW_ISO,
        lease_seconds=30,
    )
    assert claimed_after_expiry is True
    assert reclaimed.locked_until_epoch == NOW_EPOCH + 61

    # Explicit failure -> FAILED can also be reclaimed immediately.
    failed = repo.fail_webhook_delivery(WebhookProvider.PEY, "wh_msg_001", "transient error")
    assert failed.processing_status == WebhookProcessingStatus.FAILED

    reclaimed_fail, claimed_after_fail = repo.claim_webhook_delivery(
        provider=WebhookProvider.PEY,
        delivery_id="wh_msg_001",
        payload_sha256=digest_a,
        event_type="codi.qr.payment_received",
        now_epoch=NOW_EPOCH + 32,
        now_iso=NOW_ISO,
        lease_seconds=30,
    )
    assert claimed_after_fail is True
    assert reclaimed_fail.processing_status == WebhookProcessingStatus.RECEIVED

    # Complete -> PROCESSED short-circuits future deliveries.
    done = repo.complete_webhook_delivery(WebhookProvider.PEY, "wh_msg_001")
    assert done.processing_status == WebhookProcessingStatus.PROCESSED

    dup_done, claimed_done = repo.claim_webhook_delivery(
        provider=WebhookProvider.PEY,
        delivery_id="wh_msg_001",
        payload_sha256=digest_a,
        event_type="codi.qr.payment_received",
        now_epoch=NOW_EPOCH + 200,
        now_iso=NOW_ISO,
        lease_seconds=30,
    )
    assert claimed_done is False
    assert dup_done.processing_status == WebhookProcessingStatus.PROCESSED


def test_multiple_payments_link_keeps_attempt_open_and_excludes_itemized_tip_from_principal(
    repo: DynamoRepository,
) -> None:
    order, _ = repo.create_order(
        make_order(
            shopify_order_id="5002001",
            order_token="tok_5002001",
            expected_amount_centavos=100_000,
        )
    )
    att = make_attempt(
        attempt_id="att_link_multi",
        shopify_order_id="5002001",
        channel=Channel.PAYMENT_LINK,
        requested_amount_centavos=100_000,
        idempotency_key="idem_link_multi",
    ).model_copy(update={"is_multiple_payments": True, "has_tip": True})

    order, att = repo.reserve_attempt(
        order.shop_domain, order.shopify_order_id, att, order.version, NOW_ISO
    )
    att = repo.transition_attempt_to_in_flight(
        order.shop_domain, order.shopify_order_id, att.attempt_id, att.version, NOW_ISO
    )
    att = repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        att.version,
        NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH + 22,
        pey_payment_link_id="plink_multi_1",
        payment_link_url="https://mock.pey.invalid/l/plink_multi_1",
        pey_payable_id="plink_multi_1",
    )
    assert repo.find_attempt_by_payment_link_id("plink_multi_1") is not None

    # Tranche 1: MXN 400.00 principal + MXN 50.00 itemized tip -> Order PARTIALLY_PAID (40,000),
    # Attempt remains AWAITING_PAYMENT & retained on GSI2 RECONCILE#OPEN.
    res1 = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_link_t1",
        amount_centavos=40_000,
        tip_amount_centavos=5_000,
        channel=Channel.PAYMENT_LINK,
        payable_id="plink_multi_1",
        source="webhook",
        now_epoch=NOW_EPOCH + 10,
        now_iso=NOW_ISO,
    )
    assert res1.order.status == OrderStatus.PARTIALLY_PAID
    assert res1.order.paid_amount_centavos == 40_000
    assert res1.order.payments[0].tip_amount_centavos == 5_000
    assert res1.attempt.status == AttemptStatus.AWAITING_PAYMENT
    open_atts = repo.query_open_reconciliation_attempts(NOW_EPOCH + 30)
    assert [a.attempt_id for a in open_atts] == ["att_link_multi"]

    # Tranche 2: remaining MXN 600.00 principal -> settles Attempt & Order to PAID, clears GSI2.
    res2 = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_link_t2",
        amount_centavos=60_000,
        tip_amount_centavos=0,
        channel=Channel.PAYMENT_LINK,
        payable_id="plink_multi_1",
        source="webhook",
        now_epoch=NOW_EPOCH + 20,
        now_iso=NOW_ISO,
    )
    assert res2.order.status == OrderStatus.PAID
    assert res2.order.paid_amount_centavos == 100_000
    assert res2.order.shopify_sync_status == ShopifySyncStatus.PENDING_SYNC
    assert res2.attempt.status == AttemptStatus.PAID
    assert repo.query_open_reconciliation_attempts(NOW_EPOCH + 100) == []

    # Unitemized extra payment (excess principal without tip) -> IN_REVIEW / NEEDS_REVIEW.
    over_res = repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_link_over",
        amount_centavos=10_000,
        channel=Channel.PAYMENT_LINK,
        payable_id="plink_multi_1",
        source="webhook",
        now_epoch=NOW_EPOCH + 25,
        now_iso=NOW_ISO,
    )
    assert over_res.ledger.ledger_status == LedgerStatus.IN_REVIEW
    assert over_res.ledger.review_reason == "OVERPAYMENT"
    assert over_res.order.status == OrderStatus.NEEDS_REVIEW


def test_mark_order_expired_if_unpaid_restock_guard_and_receipt_notified_idempotency(
    repo: DynamoRepository,
) -> None:
    # 1. Real Order GID -> EXPIRED + PENDING_RESTOCK -> RESTOCKED.
    order_real, _ = repo.create_order(
        make_order(
            shopify_order_id="5003001",
            order_token="tok_5003001",
            shopify_order_gid="gid://shopify/Order/5003001",
        )
    )
    expired_real = repo.mark_order_expired_if_unpaid(
        order_real.shop_domain, order_real.shopify_order_id, order_real.version, NOW_ISO
    )
    assert expired_real.status == OrderStatus.EXPIRED
    assert expired_real.shopify_restock_status == "PENDING_RESTOCK"

    restocked = repo.complete_shopify_restock(
        order_real.shop_domain,
        order_real.shopify_order_id,
        NOW_ISO,
        expected_version=expired_real.version,
    )
    assert restocked.shopify_restock_status == "RESTOCKED"

    # 2. Uncompleted DraftOrder (no shopify_order_gid) -> EXPIRED + NONE.
    draft_only, _ = repo.create_order(
        make_order(
            shopify_order_id="draft_5003002",
            order_token="tok_5003002",
            shopify_order_gid=None,
            shopify_draft_order_gid="gid://shopify/DraftOrder/5003002",
        )
    )
    expired_draft = repo.mark_order_expired_if_unpaid(
        draft_only.shop_domain, draft_only.shopify_order_id, draft_only.version, NOW_ISO
    )
    assert expired_draft.status == OrderStatus.EXPIRED
    assert expired_draft.shopify_restock_status == "NONE"

    # 3. Partially paid order MUST NEVER expire/restock via mark_order_expired_if_unpaid.
    partial_order, _ = repo.create_order(
        make_order(
            shopify_order_id="5003003",
            order_token="tok_5003003",
            expected_amount_centavos=50_000,
        )
    )
    partial_order, partial_att = repo.reserve_attempt(
        partial_order.shop_domain,
        partial_order.shopify_order_id,
        make_attempt(attempt_id="att_part_exp", shopify_order_id="5003003", requested_amount_centavos=20_000),
        expected_order_version=partial_order.version,
        now_iso=NOW_ISO,
    )
    partial_res = repo.apply_verified_payment(
        shop_domain=partial_order.shop_domain,
        shopify_order_id=partial_order.shopify_order_id,
        attempt_id=partial_att.attempt_id,
        transaction_id="tx_part_exp",
        amount_centavos=20_000,
        channel=Channel.QR,
        payable_id="qr_part_exp",
        source="webhook",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )
    assert partial_res.order.status == OrderStatus.PARTIALLY_PAID
    with pytest.raises(StateConflictError):
        repo.mark_order_expired_if_unpaid(
            partial_order.shop_domain,
            partial_order.shopify_order_id,
            partial_res.order.version,
            NOW_ISO,
        )

    # 4. mark_receipt_notified is strictly once-only per Order.
    notified = repo.mark_receipt_notified(
        partial_order.shop_domain, partial_order.shopify_order_id, NOW_ISO
    )
    assert notified.receipt_notified is True
    with pytest.raises(StateConflictError):
        repo.mark_receipt_notified(
            partial_order.shop_domain, partial_order.shopify_order_id, NOW_ISO
        )
