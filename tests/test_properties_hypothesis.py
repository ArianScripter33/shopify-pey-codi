"""Deterministic Hypothesis property-based tests for financial invariants and webhook fuzzing."""

from __future__ import annotations

import base64
import json
import time
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import boto3
import httpx
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st
from moto import mock_aws
from standardwebhooks import Webhook

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import InvalidWebhookSignatureError, ValidationError
from shopify_codi.domain.models import (
    AttemptStatus,
    Channel,
    OrderStatus,
    ShopifySyncStatus,
    amount_to_centavos,
    centavos_to_pesos_decimal,
    centavos_to_pesos_float,
)
from shopify_codi.domain.policy_interface import ChannelContext
from shopify_codi.domain.telemetry import (
    OrderEligibility,
    PeyIssuanceTelemetry,
    PilotTelemetryEvent,
    SettlementTimingTelemetry,
    SurfaceClassification,
    TerminalOutcomeTelemetry,
    WebhookReliabilityTelemetry,
    aggregate_pilot_telemetry,
)
from shopify_codi.optimizer.channel_bandit import ContextualChannelBandit
from shopify_codi.optimizer.poll_scheduler import plan_coalesced_batches
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.pey.webhooks import verify_pey_standard_webhook
from shopify_codi.services.reconciliation_service import ReconciliationService
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.shopify.webhooks import extract_raw_body_and_headers, verify_shopify_hmac
from shopify_codi.simula.sensitivity import compute_d_star_sensitivity_surface
from shopify_codi.storage.dynamo_repo import DynamoRepository
from tests.conftest import TEST_REGION, TEST_TABLE_NAME, make_attempt, make_order

_BASE_EPOCH = int(time.time())
_WHSEC = "whsec_" + base64.b64encode(b"hypothesis-synthetic-pey-key-32b").decode("ascii")
_SHOPIFY_SECRET = "hypothesis-synthetic-shopify-secret"


def _create_moto_repo() -> DynamoRepository:
    client = boto3.client("dynamodb", region_name=TEST_REGION)
    client.create_table(
        TableName=TEST_TABLE_NAME,
        AttributeDefinitions=[
            {"AttributeName": "PK", "AttributeType": "S"},
            {"AttributeName": "SK", "AttributeType": "S"},
            {"AttributeName": "GSI1PK", "AttributeType": "S"},
            {"AttributeName": "GSI1SK", "AttributeType": "S"},
            {"AttributeName": "GSI2PK", "AttributeType": "S"},
            {"AttributeName": "GSI2SK", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "PK", "KeyType": "HASH"},
            {"AttributeName": "SK", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "GSI1",
                "KeySchema": [
                    {"AttributeName": "GSI1PK", "KeyType": "HASH"},
                    {"AttributeName": "GSI1SK", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "GSI2",
                "KeySchema": [
                    {"AttributeName": "GSI2PK", "KeyType": "HASH"},
                    {"AttributeName": "GSI2SK", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    return DynamoRepository(TEST_TABLE_NAME, client=client, region_name=TEST_REGION)


@settings(derandomize=True, max_examples=120, deadline=None)
@given(centavos=st.integers(min_value=1, max_value=10_000_000))
@example(centavos=1)
@example(centavos=1999)
@example(centavos=35000)
def test_integer_centavos_decimal_conversion_roundtrips_without_float_drift(centavos: int) -> None:
    pesos_dec = centavos_to_pesos_decimal(centavos)
    assert amount_to_centavos(pesos_dec) == centavos
    assert amount_to_centavos(f"{pesos_dec:.2f}") == centavos

    pesos_float = centavos_to_pesos_float(centavos)
    reconstructed = amount_to_centavos(Decimal(str(pesos_float)))
    assert reconstructed == centavos


@settings(
    derandomize=True,
    max_examples=20,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    expected_centavos=st.integers(min_value=1000, max_value=200_000),
    tranches=st.lists(st.integers(min_value=100, max_value=100_000), min_size=1, max_size=4),
    duplicate_indices=st.lists(st.integers(min_value=0, max_value=3), min_size=0, max_size=4),
    out_of_order=st.booleans(),
)
@example(expected_centavos=50000, tranches=[20000, 30000], duplicate_indices=[0, 1], out_of_order=True)
@example(expected_centavos=50000, tranches=[20000, 15000], duplicate_indices=[0], out_of_order=False)
@example(expected_centavos=30000, tranches=[20000, 20000], duplicate_indices=[1], out_of_order=False)
def test_split_payment_interleavings_preserve_conservation_and_never_double_credit(
    expected_centavos: int,
    tranches: list[int],
    duplicate_indices: list[int],
    out_of_order: bool,
) -> None:
    with mock_aws():
        repo = _create_moto_repo()
        cfg = Settings(
            dynamodb_table_name=TEST_TABLE_NAME,
            aws_region=TEST_REGION,
            pey_base_url="https://mock.pey.invalid",
            pey_bank_account_id="acct_prop_01",
            allow_test_account_null_id=False,
        )
        order, _ = repo.create_order(
            make_order(
                shopify_order_id="prop_order_1",
                order_token="tok_prop_1",
                expected_amount_centavos=expected_centavos,
            )
        )

        # Build event stream of unique tranche deliveries + duplicate webhook replays.
        deliveries: list[tuple[int, int, str]] = []
        tx_lookup: dict[str, dict[str, Any]] = {}
        for idx, amount in enumerate(tranches):
            tx_id = f"tx_prop_{idx}"
            qr_id = f"qr_prop_{idx}"
            att_id = f"att_prop_{idx}"
            deliveries.append((idx, amount, f"msg_prop_{idx}"))
            tx_lookup[tx_id] = {
                "id": tx_id,
                "status": "PAID",
                "paymentMethod": "CODI",
                "payableType": "API_CODI_QR",
                "payableId": qr_id,
                "currency": "MXN",
                "amount": float(centavos_to_pesos_decimal(amount)),
                "metadata": {
                    "externalMetadata": {
                        "shop_domain": order.shop_domain,
                        "shopify_order_id": order.shopify_order_id,
                        "connector_attempt_ref": att_id,
                    }
                },
            }

        for dup_idx in duplicate_indices:
            if dup_idx < len(tranches):
                # Replay with both same msg_id and a brand new msg_id carrying same tx_id.
                deliveries.append((dup_idx, tranches[dup_idx], f"msg_prop_{dup_idx}"))
                deliveries.append((dup_idx, tranches[dup_idx], f"msg_prop_dup_{dup_idx}_{len(deliveries)}"))

        mark_paid_calls = 0

        def pey_handler(request: httpx.Request) -> httpx.Response:
            tx_id = request.url.path.rsplit("/", 1)[-1]
            if tx_id in tx_lookup:
                return httpx.Response(200, json=tx_lookup[tx_id])
            return httpx.Response(404)

        def shopify_handler(request: httpx.Request) -> httpx.Response:
            nonlocal mark_paid_calls
            mark_paid_calls += 1
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderMarkAsPaid": {
                            "order": {
                                "id": "gid://shopify/Order/prop_order_1",
                                "displayFinancialStatus": "PAID",
                            },
                            "userErrors": [],
                        }
                    }
                },
            )

        service = ReconciliationService(
            repo=repo,
            pey_client=PeyCoDiClient(
                base_url=cfg.pey_base_url,
                api_key="synthetic-key",
                bank_account_id="acct_prop_01",
                transport=httpx.MockTransport(pey_handler),
            ),
            shopify_client=ShopifyAdminGraphQLClient(
                admin_token="synthetic-token",
                transport=httpx.MockTransport(shopify_handler),
            ),
            settings=cfg,
            now_epoch_fn=lambda: _BASE_EPOCH,
        )

        # Prepare attempts sequentially as each prior attempt settles (or remains IN_FLIGHT if out_of_order).
        created_attempts: set[int] = set()
        applied_unique_tx_amounts: dict[str, int] = {}

        for idx, amount, msg_id in deliveries:
            current_order = repo.get_order(order.shop_domain, order.shopify_order_id)
            assert current_order is not None

            if idx not in created_attempts and current_order.status in {
                OrderStatus.PENDING_PAYMENT,
                OrderStatus.CODI_ISSUED,
                OrderStatus.PARTIALLY_PAID,
            }:
                att = make_attempt(
                    attempt_id=f"att_prop_{idx}",
                    shopify_order_id=order.shopify_order_id,
                    channel=Channel.QR,
                    requested_amount_centavos=amount,
                    idempotency_key=f"idem_prop_{idx}",
                )
                _, att = repo.reserve_attempt(
                    order.shop_domain,
                    order.shopify_order_id,
                    att,
                    expected_order_version=current_order.version,
                    now_iso="2026-12-14T00:00:00Z",
                )
                att = repo.transition_attempt_to_in_flight(
                    order.shop_domain,
                    order.shopify_order_id,
                    att.attempt_id,
                    att.version,
                    "2026-12-14T00:00:00Z",
                )
                if not out_of_order:
                    repo.transition_attempt_to_awaiting_payment(
                        order.shop_domain,
                        order.shopify_order_id,
                        att.attempt_id,
                        att.version,
                        "2026-12-14T00:00:00Z",
                        next_poll_at_epoch=_BASE_EPOCH + 22,
                        pey_qr_id=f"qr_prop_{idx}",
                        pey_payable_id=f"qr_prop_{idx}",
                    )
                created_attempts.add(idx)

            if idx not in created_attempts:
                continue

            raw_hook = json.dumps(
                {
                    "id": msg_id,
                    "type": "codi.qr.payment_received",
                    "data": {
                        "codiQrId": f"qr_prop_{idx}",
                        "transactionId": f"tx_prop_{idx}",
                        "amount": float(centavos_to_pesos_decimal(amount)),
                        "currency": "MXN",
                        "bankAccountId": "acct_prop_01",
                        "externalMetadata": {
                            "shop_domain": order.shop_domain,
                            "shopify_order_id": order.shopify_order_id,
                            "connector_attempt_ref": f"att_prop_{idx}",
                        },
                    },
                }
            ).encode("utf-8")
            sig = Webhook(_WHSEC).sign(
                msg_id, datetime.fromtimestamp(_BASE_EPOCH, tz=UTC), raw_hook
            )
            headers = {
                "webhook-id": msg_id,
                "webhook-timestamp": str(_BASE_EPOCH),
                "webhook-signature": sig,
            }
            service.process_pey_webhook(
                raw_body=raw_hook, headers=headers, pey_webhook_secret=_WHSEC
            )
            applied_unique_tx_amounts[f"tx_prop_{idx}"] = amount

            latest = repo.get_order(order.shop_domain, order.shopify_order_id)
            assert latest is not None
            # Conservation invariant: paid_amount_centavos == sum of unique transaction amounts.
            assert latest.paid_amount_centavos == sum(applied_unique_tx_amounts.values())
            assert len(latest.payments) == len(applied_unique_tx_amounts)
            if latest.paid_amount_centavos < expected_centavos:
                assert latest.status == OrderStatus.PARTIALLY_PAID
                assert latest.shopify_sync_status == ShopifySyncStatus.NOT_READY
                assert mark_paid_calls == 0
            elif latest.paid_amount_centavos == expected_centavos:
                assert latest.status == OrderStatus.PAID
                assert mark_paid_calls == 1
            else:
                assert latest.status == OrderStatus.NEEDS_REVIEW
                assert mark_paid_calls <= 1


@settings(derandomize=True, max_examples=60, deadline=None)
@given(
    raw_body=st.binary(min_size=0, max_size=256),
    fake_hmac=st.text(min_size=0, max_size=64),
    fake_wh_sig=st.text(min_size=0, max_size=64),
    use_base64=st.booleans(),
)
@example(raw_body=b"", fake_hmac="\x80", fake_wh_sig="", use_base64=False)
def test_arbitrary_byte_and_header_mutations_never_crash_and_reject_invalid_signatures(
    raw_body: bytes,
    fake_hmac: str,
    fake_wh_sig: str,
    use_base64: bool,
) -> None:
    body_field = base64.b64encode(raw_body).decode("ascii") if use_base64 else raw_body
    extracted_bytes, norm_headers = extract_raw_body_and_headers(
        {
            "isBase64Encoded": use_base64,
            "headers": {
                "X-Shopify-Hmac-Sha256": fake_hmac,
                "Webhook-Id": "msg_fuzz",
                "Webhook-Timestamp": str(_BASE_EPOCH),
                "Webhook-Signature": fake_wh_sig,
            },
            "body": body_field,
        }
    )
    assert extracted_bytes == raw_body

    # Compute the single true Shopify HMAC to avoid the astronomically unlikely accidental match.
    import hashlib
    import hmac as std_hmac

    true_hmac = base64.b64encode(
        std_hmac.new(_SHOPIFY_SECRET.encode("utf-8"), raw_body, hashlib.sha256).digest()
    ).decode("ascii")
    if fake_hmac.strip() != true_hmac:
        try:
            verify_shopify_hmac(extracted_bytes, norm_headers.get("x-shopify-hmac-sha256"), _SHOPIFY_SECRET)
        except InvalidWebhookSignatureError:
            pass
        else:
            raise AssertionError("Forged Shopify HMAC unexpectedly verified")

    true_wh_sig = Webhook(_WHSEC).sign(
        "msg_fuzz", datetime.fromtimestamp(_BASE_EPOCH, tz=UTC), raw_body
    )
    if fake_wh_sig != true_wh_sig:
        try:
            verify_pey_standard_webhook(
                extracted_bytes, norm_headers, _WHSEC, now_epoch=_BASE_EPOCH
            )
        except (InvalidWebhookSignatureError, ValidationError):
            pass
        else:
            raise AssertionError("Forged Pey Standard Webhook signature unexpectedly verified")


@settings(
    derandomize=True,
    max_examples=20,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    tranche_pairs=st.lists(
        st.tuples(
            st.integers(min_value=500, max_value=30_000),
            st.integers(min_value=0, max_value=5_000),
        ),
        min_size=1,
        max_size=4,
    ),
)
@example(tranche_pairs=[(20_000, 1_500), (30_000, 2_000)])
def test_multi_payment_link_itemized_tip_preserves_principal_conservation(
    tranche_pairs: list[tuple[int, int]],
) -> None:
    expected_principal = sum(p for p, _ in tranche_pairs)
    with mock_aws():
        repo = _create_moto_repo()
        order, _ = repo.create_order(
            make_order(
                shopify_order_id="prop_tip_1",
                order_token="tok_prop_tip_1",
                expected_amount_centavos=expected_principal,
            )
        )
        att = make_attempt(
            attempt_id="att_prop_tip",
            shopify_order_id=order.shopify_order_id,
            channel=Channel.PAYMENT_LINK,
            requested_amount_centavos=expected_principal,
            idempotency_key="idem_prop_tip",
        ).model_copy(update={"is_multiple_payments": True, "has_tip": True})
        order, att = repo.reserve_attempt(
            order.shop_domain, order.shopify_order_id, att, order.version, "2026-12-14T00:00:00Z"
        )
        att = repo.transition_attempt_to_in_flight(
            order.shop_domain, order.shopify_order_id, att.attempt_id, att.version, "2026-12-14T00:00:00Z"
        )
        repo.transition_attempt_to_awaiting_payment(
            order.shop_domain,
            order.shopify_order_id,
            att.attempt_id,
            att.version,
            "2026-12-14T00:00:00Z",
            next_poll_at_epoch=_BASE_EPOCH + 22,
            pey_payment_link_id="plink_prop_tip",
            payment_link_url="https://mock.pey.invalid/l/plink_prop_tip",
            pey_payable_id="plink_prop_tip",
        )

        running_principal = 0
        running_tip = 0
        for idx, (principal, tip) in enumerate(tranche_pairs):
            running_principal += principal
            running_tip += tip
            res = repo.apply_verified_payment(
                shop_domain=order.shop_domain,
                shopify_order_id=order.shopify_order_id,
                attempt_id=att.attempt_id,
                transaction_id=f"tx_prop_tip_{idx}",
                amount_centavos=principal,
                tip_amount_centavos=tip,
                channel=Channel.PAYMENT_LINK,
                payable_id="plink_prop_tip",
                source="webhook",
                now_epoch=_BASE_EPOCH + idx,
                now_iso="2026-12-14T00:00:00Z",
            )
            assert res.order.paid_amount_centavos == running_principal
            assert sum(p.tip_amount_centavos for p in res.order.payments) == running_tip
            if running_principal < expected_principal:
                assert res.order.status == OrderStatus.PARTIALLY_PAID
            else:
                assert res.order.status == OrderStatus.PAID


@settings(derandomize=True, max_examples=40, deadline=None)
@given(
    raw_digits=st.from_regex(r"\d{10}", fullmatch=True),
    amount_mxn=st.floats(min_value=10.0, max_value=75000.0, allow_nan=False, allow_infinity=False),
)
def test_pilot_telemetry_rejects_any_10d_phone_and_aggregates_cleanly(
    raw_digits: str,
    amount_mxn: float,
) -> None:
    exceeds_cap = amount_mxn > 52000.0
    exceeds_mtu = amount_mxn > 12800.0
    try:
        PilotTelemetryEvent(
            surface=SurfaceClassification(surface_class="mobile_browser", os_family="android"),
            eligibility=OrderEligibility(
                phone_valid_mx10=True,
                amount_mxn=amount_mxn,
                exceeds_codi_cap=exceeds_cap,
                exceeds_mtu_advisory=exceeds_mtu,
            ),
            issuance=PeyIssuanceTelemetry(
                channel_selected="QR",
                pey_http_status=422,
                pey_error_code=f"err_{raw_digits}",
                issue_latency_ms=50,
            ),
            settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=None),
            webhook_reliability=WebhookReliabilityTelemetry(
                webhook_arrived=False, webhook_delay_sec=None, recovered_by_poll=False
            ),
            terminal_outcome=TerminalOutcomeTelemetry(terminal_state="EXPIRED_UNPAID"),
        )
    except ValidationError:
        pass
    else:
        raise AssertionError(f"10-digit phone {raw_digits!r} leaked into PilotTelemetryEvent")

    safe_ev = PilotTelemetryEvent(
        surface=SurfaceClassification(surface_class="mobile_browser", os_family="android"),
        eligibility=OrderEligibility(
            phone_valid_mx10=True,
            amount_mxn=amount_mxn,
            exceeds_codi_cap=exceeds_cap,
            exceeds_mtu_advisory=exceeds_mtu,
        ),
        issuance=PeyIssuanceTelemetry(
            channel_selected="PAYMENT_LINK" if exceeds_cap else "QR",
            pey_http_status=201,
            issue_latency_ms=75,
        ),
        settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=12.5),
        webhook_reliability=WebhookReliabilityTelemetry(
            webhook_arrived=True, webhook_delay_sec=1.5, recovered_by_poll=False
        ),
        terminal_outcome=TerminalOutcomeTelemetry(terminal_state="PAID_EXACT"),
    )
    summary = aggregate_pilot_telemetry([safe_ev])
    assert summary["total_events"] == 1
    assert summary["cap_exceedance_count"] == (1 if exceeds_cap else 0)
    assert summary["mtu_advisory_count"] == (1 if exceeds_mtu else 0)


@settings(derandomize=True, max_examples=80, deadline=None)
@given(
    ticket_centavos=st.integers(min_value=100, max_value=5_200_000),
    margin_bp=st.integers(min_value=1000, max_value=9000),
    psp_fee_centavos=st.integers(min_value=0, max_value=25_000),
    codi_var_centavos=st.integers(min_value=50, max_value=500),
    kappa=st.floats(min_value=0.05, max_value=2.0, allow_nan=False, allow_infinity=False),
)
@example(ticket_centavos=360, margin_bp=4000, psp_fee_centavos=812, codi_var_centavos=144, kappa=0.55)
@example(ticket_centavos=35_000, margin_bp=4000, psp_fee_centavos=812, codi_var_centavos=144, kappa=0.55)
@example(ticket_centavos=2_500_000, margin_bp=4000, psp_fee_centavos=812, codi_var_centavos=144, kappa=0.55)
def test_d_star_decimal_and_effective_kappa_bounds_property(
    ticket_centavos: int,
    margin_bp: int,
    psp_fee_centavos: int,
    codi_var_centavos: int,
    kappa: float,
) -> None:
    ticket_dec = Decimal(ticket_centavos) / Decimal("100")
    margin_dec = Decimal(margin_bp) / Decimal("10000")
    psp_fee_dec = Decimal(psp_fee_centavos) / Decimal("100")
    codi_var_dec = Decimal(codi_var_centavos) / Decimal("100")

    surf = compute_d_star_sensitivity_surface(
        tickets_mxn=(ticket_dec,),
        gross_margins=(margin_dec,),
        codi_var_cost_mxn=codi_var_dec,
        comparators=(("prop_comp", "Prop Comp", lambda _t, fee=psp_fee_dec: fee),),
    )
    row = surf["rows"][0]
    denom_dec = (ticket_dec * margin_dec) - codi_var_dec
    if denom_dec <= Decimal("0"):
        assert row["d_star"] is None
    elif psp_fee_dec >= codi_var_dec:
        assert row["d_star"] is not None
        assert row["d_star"] >= Decimal("0")
    else:
        assert row["d_star"] is not None
        assert row["d_star"] <= Decimal("0")

    bandit = ContextualChannelBandit(
        kappa=kappa,
        gross_margin=float(margin_dec),
        reference_psp_fee_mxn=float(psp_fee_dec),
        codi_var_cost_mxn=float(codi_var_dec),
    )
    ctx = ChannelContext(
        device_surface="mobile_browser",
        ticket_centavos=ticket_centavos,
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="general",
    )
    ctx_d_star = bandit.compute_context_d_star(ctx)
    assert ctx_d_star >= 0.0
    if float(denom_dec) <= 1e-6:
        assert ctx_d_star == 0.0

    eff_k = bandit.effective_kappa(ctx)
    min_bound = round(kappa * 0.25, 6)
    assert min_bound - 1e-9 <= eff_k <= kappa + 1e-9


@settings(derandomize=True, max_examples=80, deadline=None)
@given(
    specs=st.lists(
        st.tuples(
            st.sampled_from(["shop-a.myshopify.com", "shop-b.myshopify.com"]),
            st.sampled_from([Channel.QR, Channel.PN, Channel.PAYMENT_LINK]),
            st.sampled_from(
                [
                    AttemptStatus.AWAITING_PAYMENT,
                    AttemptStatus.OUTCOME_UNKNOWN,
                    AttemptStatus.PAID,
                    AttemptStatus.EXPIRED,
                ]
            ),
            st.one_of(st.none(), st.integers(min_value=-30, max_value=30)),
        ),
        min_size=0,
        max_size=20,
    ),
    window_seconds=st.integers(min_value=0, max_value=20),
    min_batch_size=st.integers(min_value=1, max_value=4),
)
def test_plan_coalesced_batches_preserves_early_poll_and_batch_invariants(
    specs: list[tuple[str, Channel, AttemptStatus, int | None]],
    window_seconds: int,
    min_batch_size: int,
) -> None:
    now_epoch = _BASE_EPOCH
    attempts = [
        make_attempt(
            attempt_id=f"att_prop_coal_{idx}",
            shop_domain=shop,
            shopify_order_id=str(1000 + idx),
            channel=ch,
            status=st_val,
            idempotency_key=f"idem_coal_{idx}",
        ).model_copy(
            update={"next_poll_at_epoch": (None if delta is None else now_epoch + delta)}
        )
        for idx, (shop, ch, st_val, delta) in enumerate(specs)
    ]

    plan = plan_coalesced_batches(
        attempts,
        bank_account_resolver=lambda s: f"bank_{s}",
        now_epoch=now_epoch,
        window_seconds=window_seconds,
        min_batch_size=min_batch_size,
    )

    seen_ids: list[str] = []
    for ind in plan.individual_attempts:
        seen_ids.append(ind.attempt_id)
        assert ind.status in {AttemptStatus.AWAITING_PAYMENT, AttemptStatus.OUTCOME_UNKNOWN}
        due_epoch = ind.next_poll_at_epoch if ind.next_poll_at_epoch is not None else now_epoch
        assert due_epoch <= now_epoch

    for batch in plan.bulk_batches:
        assert len(batch.attempts) >= min_batch_size
        assert any(
            (a.next_poll_at_epoch if a.next_poll_at_epoch is not None else now_epoch) <= now_epoch
            for a in batch.attempts
        )
        for att in batch.attempts:
            seen_ids.append(att.attempt_id)
            assert att.channel in {Channel.QR, Channel.PN}
            assert att.status in {AttemptStatus.AWAITING_PAYMENT, AttemptStatus.OUTCOME_UNKNOWN}
            assert att.shop_domain == batch.shop_domain
            due_epoch = att.next_poll_at_epoch if att.next_poll_at_epoch is not None else now_epoch
            assert due_epoch <= now_epoch + window_seconds

    assert len(seen_ids) == len(set(seen_ids))
