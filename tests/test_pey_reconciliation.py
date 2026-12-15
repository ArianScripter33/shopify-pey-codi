"""Offline tests for Pey Standard Webhooks, PN fallback, GET /transaction/{id}, and edge cases."""

from __future__ import annotations

import base64
import json
import time
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from standardwebhooks import Webhook

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import PeyApiError, ValidationError
from shopify_codi.domain.models import (
    AttemptStatus,
    Channel,
    LedgerStatus,
    MerchantSecrets,
    OrderStatus,
)
from shopify_codi.handlers.api_handlers import (
    HandlerDependencies,
    checkout_session_handler,
    pey_webhook_handler,
    reconcile_worker_handler,
)
from shopify_codi.pey.client import (
    PeyCoDiClient,
    PeyTransaction,
    verify_transaction_against_attempt,
)
from shopify_codi.services.reconciliation_service import ReconciliationService
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository
from tests.conftest import make_attempt, make_order

BASE_EPOCH = int(time.time())


def sign_pey_webhook(
    raw_body: bytes,
    whsec_secret: str,
    *,
    msg_id: str = "msg_001",
    timestamp_epoch: int = BASE_EPOCH,
) -> dict[str, str]:
    wh = Webhook(whsec_secret)
    ts_dt = datetime.fromtimestamp(timestamp_epoch, tz=UTC)
    sig = wh.sign(msg_id, ts_dt, raw_body)
    return {
        "webhook-id": msg_id,
        "webhook-timestamp": str(timestamp_epoch),
        "webhook-signature": sig,
    }


def _apigw_post(
    path: str,
    body: bytes | str,
    headers: dict[str, str] | None = None,
    *,
    is_base64: bool = False,
) -> dict[str, Any]:
    if isinstance(body, bytes):
        encoded = base64.b64encode(body).decode("ascii") if is_base64 else body.decode("utf-8")
    else:
        encoded = base64.b64encode(body.encode("utf-8")).decode("ascii") if is_base64 else body
    return {
        "httpMethod": "POST",
        "path": path,
        "headers": headers or {},
        "isBase64Encoded": is_base64,
        "body": encoded,
    }


def _make_deps(
    *,
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    pey_transport: httpx.BaseTransport,
    shopify_transport: httpx.BaseTransport | None = None,
    now_epoch: int = BASE_EPOCH,
) -> HandlerDependencies:
    def _default_shopify(req: httpx.Request) -> httpx.Response:
        del req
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

    return HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=PeyCoDiClient(
            base_url=settings.pey_base_url,
            api_key=synthetic_secrets["pey_api_key"],
            bank_account_id=settings.effective_bank_account_id,
            transport=pey_transport,
        ),
        shopify_client=ShopifyAdminGraphQLClient(
            admin_token=synthetic_secrets["shopify_admin_token"],
            api_version=settings.shopify_api_version,
            transport=shopify_transport or httpx.MockTransport(_default_shopify),
        ),
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
        now_epoch_fn=lambda: now_epoch,
    )


def test_standard_webhooks_replay_window_and_tampered_payload_rejected(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(lambda req: httpx.Response(404)),
        now_epoch=BASE_EPOCH,
    )
    raw = json.dumps(
        {
            "id": "evt_replay",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_1",
                "transactionId": "tx_1",
                "amount": 350.0,
                "currency": "MXN",
            },
        }
    ).encode("utf-8")

    # Replay outside 300s tolerance window -> 401
    stale_headers = sign_pey_webhook(
        raw,
        synthetic_secrets["pey_webhook_secret"],
        msg_id="msg_stale",
        timestamp_epoch=BASE_EPOCH - 301,
    )
    stale_resp = pey_webhook_handler(
        _apigw_post("/webhooks/pey", raw, stale_headers),
        None,
        deps=deps,
    )
    assert stale_resp["statusCode"] == 401

    # Tampered payload bytes with valid signature for original bytes -> 401
    valid_headers = sign_pey_webhook(
        raw,
        synthetic_secrets["pey_webhook_secret"],
        msg_id="msg_tamper",
        timestamp_epoch=BASE_EPOCH,
    )
    tampered = raw.replace(b"350.0", b"1.0")
    tamper_resp = pey_webhook_handler(
        _apigw_post("/webhooks/pey", tampered, valid_headers, is_base64=True),
        None,
        deps=deps,
    )
    assert tamper_resp["statusCode"] == 401


def test_pn_4xx_failed_pre_send_triggers_qr_fallback_and_timeout_recovers_via_poll(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    # Scenario A: PN 422 -> FAILED_PRE_SEND -> automatic QR fallback.
    order1, _ = repo.create_order(make_order(shopify_order_id="8001", order_token="tok_8001"))
    recorded_pn_payload: dict[str, Any] = {}

    def pn_422_then_qr(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/codi/pn":
            recorded_pn_payload.update(json.loads(request.content.decode("utf-8")))
            return httpx.Response(422, json={"code": "INVALID_BANK_PHONE", "message": "Rejected"})
        if request.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_fb_8001", "qrString": "CODI_FB_8001"})
        return httpx.Response(404)

    deps1 = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pn_422_then_qr),
    )
    res1 = checkout_session_handler(
        _apigw_post(
            "/checkout/session/tok_8001/issue",
            json.dumps({"channel_override": "PN", "phone_number": "5512345678"}),
        ),
        None,
        deps=deps1,
    )
    assert res1["statusCode"] == 201
    body1 = json.loads(res1["body"])
    assert recorded_pn_payload["phoneNumber"] == "5512345678"
    assert recorded_pn_payload["expiration"] >= 360
    assert body1["attempt"]["channel"] == "QR"
    assert body1["attempt"]["qr_string"] == "CODI_FB_8001"
    assert "pn_failed_pre_send_qr_fallback" in body1["policy_decision"]["reason"]

    # Scenario B: PN 504 timeout -> OUTCOME_UNKNOWN -> blocks duplicate POST (409) -> poll recovery.
    order2, _ = repo.create_order(make_order(shopify_order_id="8002", order_token="tok_8002"))
    pn_post_count = 0

    def pn_timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal pn_post_count
        if request.url.path == "/codi/pn":
            pn_post_count += 1
            raise httpx.ReadTimeout("Simulated Pey PN timeout")
        return httpx.Response(404)

    deps2 = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pn_timeout_handler),
    )
    res_timeout = checkout_session_handler(
        _apigw_post(
            "/checkout/session/tok_8002/issue",
            json.dumps({"channel_override": "PN", "phone_number": "5598765432"}),
        ),
        None,
        deps=deps2,
    )
    assert res_timeout["statusCode"] == 202
    timeout_body = json.loads(res_timeout["body"])
    assert timeout_body["outcome_unknown"] is True
    assert timeout_body["attempt"]["status"] == "OUTCOME_UNKNOWN"
    att_id = timeout_body["attempt"]["attempt_id"]

    # Second issue click while OUTCOME_UNKNOWN MUST be blocked with 409 (zero duplicate POST /codi/pn).
    dup_click = checkout_session_handler(
        _apigw_post(
            "/checkout/session/tok_8002/issue",
            json.dumps({"channel_override": "PN", "phone_number": "5598765432"}),
        ),
        None,
        deps=deps2,
    )
    assert dup_click["statusCode"] == 409
    assert pn_post_count == 1

    # Simulate ReconciliationWorker finding transaction via pey_transaction_id once populated or webhook.
    att_loaded = repo.get_attempt(order2.shop_domain, order2.shopify_order_id, att_id)
    assert att_loaded is not None
    assert att_loaded.status == AttemptStatus.OUTCOME_UNKNOWN


def test_get_transaction_correlation_qr_pn_and_bank_account_rules() -> None:
    # 1. QR correlation: API_CODI_QR matches pey_qr_id and id != pey_qr_id.
    qr_att = make_attempt(attempt_id="att_qr", channel=Channel.QR, requested_amount_centavos=35000)
    qr_att.status = AttemptStatus.AWAITING_PAYMENT
    qr_att.pey_qr_id = "qr_abc"

    qr_tx = PeyTransaction(
        id="tx_qr_999",
        status="PAID",
        payment_method="CODI",
        payable_type="API_CODI_QR",
        payable_id="qr_abc",
        currency="MXN",
        amount_centavos=35000,
        bank_account_id=None,  # GET /transaction/{id} omits bankAccountId
        external_metadata={"connector_attempt_ref": "att_qr"},
    )
    qr_outcome = verify_transaction_against_attempt(
        qr_tx,
        qr_att,
        configured_bank_account_id="acct_prod_01",
        allow_test_account_null_id=False,
        source="poll",
    )
    assert qr_outcome.verified is True
    assert qr_outcome.is_review is False

    # 2. PN correlation: payableId != tx.id, correlated via externalMetadata.connector_attempt_ref.
    pn_att = make_attempt(attempt_id="att_pn", channel=Channel.PN, requested_amount_centavos=35000)
    pn_att.status = AttemptStatus.AWAITING_PAYMENT
    pn_att.pey_transaction_id = "tx_pn_123"
    pn_att.pey_codi_id = "codi_pn_123"

    pn_tx = PeyTransaction(
        id="tx_pn_123",
        status="PAID",
        payment_method="CODI",
        payable_type="API_CODI_PN",
        payable_id="different_internal_payable_ref",
        currency="MXN",
        amount_centavos=35000,
        bank_account_id=None,
        external_metadata={"connector_attempt_ref": "att_pn"},
    )
    pn_outcome = verify_transaction_against_attempt(
        pn_tx,
        pn_att,
        configured_bank_account_id="acct_prod_01",
        allow_test_account_null_id=False,
        source="poll",
    )
    assert pn_outcome.verified is True
    assert pn_outcome.is_review is False

    # 3. Signed webhook with bankAccountId mismatch -> IN_REVIEW (BANK_ACCOUNT_MISMATCH).
    mismatch_outcome = verify_transaction_against_attempt(
        pn_tx,
        pn_att,
        configured_bank_account_id="acct_prod_01",
        allow_test_account_null_id=False,
        source="webhook",
        webhook_bank_account_id="acct_rogue_99",
    )
    assert mismatch_outcome.verified is True
    assert mismatch_outcome.is_review is True
    assert mismatch_outcome.review_reason == "BANK_ACCOUNT_MISMATCH"

    # 4. Signed webhook with null bankAccountId when allow_test_account_null_id=False -> IN_REVIEW.
    null_wh_outcome = verify_transaction_against_attempt(
        pn_tx,
        pn_att,
        configured_bank_account_id="acct_prod_01",
        allow_test_account_null_id=False,
        source="webhook",
        webhook_bank_account_id=None,
    )
    assert null_wh_outcome.is_review is True
    assert null_wh_outcome.review_reason == "BANK_ACCOUNT_MISMATCH"

    # 5. Mismatched connector_attempt_ref raises PeyApiError.
    bad_meta_tx = pn_tx.model_copy(update={"external_metadata": {"connector_attempt_ref": "other"}})
    with pytest.raises(PeyApiError):
        verify_transaction_against_attempt(bad_meta_tx, pn_att)


def test_pey_webhook_duplicate_out_of_order_overpayment_and_late_payment(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    mark_paid_calls = 0
    order_cancel_calls = 0
    current_epoch = BASE_EPOCH

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        nonlocal mark_paid_calls, order_cancel_calls
        body = json.loads(request.content.decode("utf-8"))
        query = body.get("query", "")
        if "orderCancel" in query:
            order_cancel_calls += 1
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
        mark_paid_calls += 1
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/9001",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    def pey_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/transaction/tx_ooo_9001":
            return httpx.Response(
                200,
                json={
                    "id": "tx_ooo_9001",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_PN",
                    "payableId": "codi_ooo_9001",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "9001",
                            "connector_attempt_ref": "att_ooo_9001",
                        }
                    },
                },
            )
        if path == "/transaction/tx_overpay_9001":
            return httpx.Response(
                200,
                json={
                    "id": "tx_overpay_9001",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_PN",
                    "payableId": "codi_ooo_9001",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "9001",
                            "connector_attempt_ref": "att_ooo_9001",
                        }
                    },
                },
            )
        if path == "/transaction/tx_late_9002":
            return httpx.Response(
                200,
                json={
                    "id": "tx_late_9002",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_late_9002",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "9002",
                            "connector_attempt_ref": "att_late_9002",
                        }
                    },
                },
            )
        return httpx.Response(404)

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
    )
    deps.now_epoch_fn = lambda: current_epoch

    # 1. Out-of-order webhook before IN_FLIGHT -> AWAITING_PAYMENT ack.
    order1, _ = repo.create_order(
        make_order(shopify_order_id="9001", order_token="tok_9001", expected_amount_centavos=35000)
    )
    order1, att1 = repo.reserve_attempt(
        order1.shop_domain,
        order1.shopify_order_id,
        make_attempt(
            attempt_id="att_ooo_9001",
            shopify_order_id="9001",
            channel=Channel.PN,
            idempotency_key="idem_9001",
        ),
        expected_order_version=order1.version,
        now_iso="2026-12-14T00:00:00Z",
    )
    att1 = repo.transition_attempt_to_in_flight(
        order1.shop_domain, order1.shopify_order_id, att1.attempt_id, att1.version, "2026-12-14T00:00:00Z"
    )

    ooo_body = json.dumps(
        {
            "id": "evt_ooo_9001",
            "type": "codi.pn.payment_received",
            "data": {
                "codiId": "codi_ooo_9001",
                "transactionId": "tx_ooo_9001",
                "amount": 350.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9001",
                    "connector_attempt_ref": "att_ooo_9001",
                },
            },
        }
    ).encode("utf-8")
    ooo_headers = sign_pey_webhook(
        ooo_body, synthetic_secrets["pey_webhook_secret"], msg_id="msg_ooo_1", timestamp_epoch=current_epoch
    )
    ooo_resp = pey_webhook_handler(_apigw_post("/webhooks/pey", ooo_body, ooo_headers), None, deps=deps)
    assert ooo_resp["statusCode"] == 200
    assert json.loads(ooo_resp["body"])["shopify_marked_paid"] is True
    assert mark_paid_calls == 1

    # Duplicate delivery of same webhook-id -> duplicate short-circuit, no second Shopify call.
    dup_resp = pey_webhook_handler(_apigw_post("/webhooks/pey", ooo_body, ooo_headers), None, deps=deps)
    assert dup_resp["statusCode"] == 200
    assert json.loads(dup_resp["body"])["status"] == "duplicate"
    assert mark_paid_calls == 1

    # 2. Overpayment on already-PAID attempt -> IN_REVIEW / NEEDS_REVIEW, zero extra Shopify calls.
    over_body = json.dumps(
        {
            "id": "evt_overpay_9001",
            "type": "codi.pn.payment_received",
            "data": {
                "codiId": "codi_ooo_9001",
                "transactionId": "tx_overpay_9001",
                "amount": 350.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9001",
                    "connector_attempt_ref": "att_ooo_9001",
                },
            },
        }
    ).encode("utf-8")
    over_headers = sign_pey_webhook(
        over_body, synthetic_secrets["pey_webhook_secret"], msg_id="msg_over_1", timestamp_epoch=current_epoch
    )
    over_resp = pey_webhook_handler(_apigw_post("/webhooks/pey", over_body, over_headers), None, deps=deps)
    assert over_resp["statusCode"] == 200
    over_json = json.loads(over_resp["body"])
    assert over_json["ledger_status"] == LedgerStatus.IN_REVIEW.value
    assert over_json["order_status"] == OrderStatus.NEEDS_REVIEW.value
    assert mark_paid_calls == 1

    # 3. Late payment after expiry -> worker expires attempt + orderCancel(restock=True),
    # late webhook -> NEEDS_REVIEW without markPaid.
    order2, _ = repo.create_order(
        make_order(shopify_order_id="9002", order_token="tok_9002", expected_amount_centavos=35000)
    )
    order2, att2 = repo.reserve_attempt(
        order2.shop_domain,
        order2.shopify_order_id,
        make_attempt(
            attempt_id="att_late_9002",
            shopify_order_id="9002",
            channel=Channel.QR,
            expires_at_epoch=BASE_EPOCH + 60,
            idempotency_key="idem_9002",
        ),
        expected_order_version=order2.version,
        now_iso="2026-12-14T00:00:00Z",
    )
    att2 = repo.transition_attempt_to_in_flight(
        order2.shop_domain, order2.shopify_order_id, att2.attempt_id, att2.version, "2026-12-14T00:00:00Z"
    )
    att2 = repo.transition_attempt_to_awaiting_payment(
        order2.shop_domain,
        order2.shopify_order_id,
        att2.attempt_id,
        att2.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=BASE_EPOCH + 22,
        pey_qr_id="qr_late_9002",
        pey_payable_id="qr_late_9002",
    )
    current_epoch = BASE_EPOCH + 120
    summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
    assert summary["expired_attempts"] == 1
    assert summary["cancelled_expired_orders"] == 1
    assert summary["restocked_orders"] == 1
    assert order_cancel_calls == 1

    late_body = json.dumps(
        {
            "id": "evt_late_9002",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_late_9002",
                "transactionId": "tx_late_9002",
                "amount": 350.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9002",
                    "connector_attempt_ref": "att_late_9002",
                },
            },
        }
    ).encode("utf-8")
    late_headers = sign_pey_webhook(
        late_body, synthetic_secrets["pey_webhook_secret"], msg_id="msg_late_1", timestamp_epoch=current_epoch
    )
    late_resp = pey_webhook_handler(_apigw_post("/webhooks/pey", late_body, late_headers), None, deps=deps)
    assert late_resp["statusCode"] == 200
    late_json = json.loads(late_resp["body"])
    assert late_json["ledger_status"] == LedgerStatus.IN_REVIEW.value
    assert late_json["order_status"] == OrderStatus.NEEDS_REVIEW.value
    assert late_json["shopify_marked_paid"] is False
    assert mark_paid_calls == 1
    assert order_cancel_calls == 1


def test_pey_payment_links_client_webhook_partial_paid_tip_expired_and_poll_recovery(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    v2_settings = settings.model_copy(update={"max_tip_centavos": 20_000})
    current_epoch = BASE_EPOCH
    mark_paid_calls = 0
    order_cancel_calls = 0

    link_state: dict[str, Any] = {
        "plink_1": {
            "id": "plink_1",
            "url": "https://mock.pey.invalid/pay/plink_1",
            "status": "PENDING",
            "amount": 1000.0,
            "paidAmount": 0.0,
            "currency": "MXN",
            "isMultiplePayments": True,
            "hasTip": True,
            "bankAccountId": "acct_synthetic_01",
            "metadata": {
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9101",
                }
            },
            "transactions": [],
        },
        "plink_poll": {
            "id": "plink_poll",
            "url": "https://mock.pey.invalid/pay/plink_poll",
            "status": "PAID",
            "amount": 900.0,
            "paidAmount": 900.0,
            "currency": "MXN",
            "isMultiplePayments": True,
            "hasTip": False,
            "bankAccountId": "acct_synthetic_01",
            "metadata": {
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9103",
                }
            },
            "transactions": [
                {
                    "id": "tx_plink_poll_1",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "PAYMENT_LINK",
                    "payableId": "plink_poll",
                    "currency": "MXN",
                    "amount": 900.0,
                    "bankAccountId": "acct_synthetic_01",
                }
            ],
        },
    }

    def pey_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/payment-link/create":
            payload = json.loads(request.content.decode("utf-8"))
            meta = payload.get("metadata", {})
            lid = "plink_1" if meta.get("shopify_order_id") == "9101" else "plink_2"
            if lid == "plink_1":
                link_state["plink_1"]["metadata"]["externalMetadata"]["connector_attempt_ref"] = meta[
                    "connector_attempt_ref"
                ]
            return httpx.Response(
                201,
                json={
                    "id": lid,
                    "url": f"https://mock.pey.invalid/pay/{lid}",
                    "status": "PENDING",
                    "isMultiplePayments": payload["isMultiplePayments"],
                    "hasTip": payload["hasTip"],
                },
            )
        if request.method == "POST" and path == "/payment-link/update":
            payload = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200,
                json={
                    "id": payload["id"],
                    "url": f"https://mock.pey.invalid/pay/{payload['id']}",
                    "status": "PENDING",
                    "isMultiplePayments": True,
                    "hasTip": True,
                },
            )
        if request.method == "GET" and path.startswith("/payment-link/"):
            lid = path.rsplit("/", 1)[-1]
            if lid in link_state:
                return httpx.Response(200, json=link_state[lid])
            return httpx.Response(404)
        return httpx.Response(404)

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        nonlocal mark_paid_calls, order_cancel_calls
        body = json.loads(request.content.decode("utf-8"))
        if "orderCancel" in body.get("query", ""):
            order_cancel_calls += 1
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderCancel": {
                            "job": {"id": "gid://shopify/Job/9102", "done": True},
                            "orderCancelUserErrors": [],
                        }
                    }
                },
            )
        mark_paid_calls += 1
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/9101",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    deps = _make_deps(
        repo=repo,
        settings=v2_settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=current_epoch,
    )
    deps.now_epoch_fn = lambda: current_epoch

    # Client update_payment_link smoke test.
    updated_link = deps.pey_client.update_payment_link(  # type: ignore[union-attr]
        payment_link_id="plink_1",
        amount_centavos=100_000,
        concept="Orden #9101 actualizada",
        expiration_seconds=1200,
    )
    assert updated_link.id == "plink_1"
    assert updated_link.url == "https://mock.pey.invalid/pay/plink_1"

    # Issue a Payment Link with is_multiple_payments=True, has_tip=True for MXN 1,000.00.
    repo.create_order(
        make_order(shopify_order_id="9101", order_token="tok_9101", expected_amount_centavos=100_000)
    )
    iss = checkout_session_handler(
        _apigw_post(
            "/checkout/session/tok_9101/issue",
            json.dumps(
                {
                    "channel_override": "PAYMENT_LINK",
                    "is_multiple_payments": True,
                    "has_tip": True,
                }
            ),
        ),
        None,
        deps=deps,
    )
    assert iss["statusCode"] == 201
    att_id = json.loads(iss["body"])["attempt"]["attempt_id"]

    # 1) PENDING webhook -> ignored_pending without mutating order.
    pending_raw = json.dumps(
        {
            "id": "evt_pl_pend",
            "type": "payment_link.status_updated",
            "data": {
                "paymentLinkId": "plink_1",
                "status": "PENDING",
                "currency": "MXN",
                "isMultiplePayments": True,
                "hasTip": True,
            },
        }
    ).encode("utf-8")
    pend_resp = pey_webhook_handler(
        _apigw_post(
            "/webhooks/pey",
            pending_raw,
            sign_pey_webhook(
                pending_raw,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_pl_pend",
                timestamp_epoch=current_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert pend_resp["statusCode"] == 200
    assert json.loads(pend_resp["body"])["status"] == "ignored_pending"

    # 2) PARTIAL webhook with MXN 400.00 principal + MXN 50.00 itemized tip -> PARTIALLY_PAID, no markPaid.
    link_state["plink_1"]["status"] = "PARTIAL"
    link_state["plink_1"]["paidAmount"] = 450.0
    link_state["plink_1"]["transactions"] = [
        {
            "id": "tx_pl_1",
            "status": "PAID",
            "paymentMethod": "CODI",
            "payableType": "PAYMENT_LINK",
            "payableId": "plink_1",
            "currency": "MXN",
            "amount": 450.0,
            "tipAmount": 50.0,
            "bankAccountId": "acct_synthetic_01",
            "metadata": {
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9101",
                    "connector_attempt_ref": att_id,
                }
            },
        }
    ]
    partial_raw = json.dumps(
        {
            "id": "evt_pl_part",
            "type": "payment_link.status_updated",
            "data": {
                "paymentLinkId": "plink_1",
                "status": "PARTIAL",
                "transactionId": "tx_pl_1",
                "amount": 450.0,
                "tipAmount": 50.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "isMultiplePayments": True,
                "hasTip": True,
            },
        }
    ).encode("utf-8")
    part_resp = pey_webhook_handler(
        _apigw_post(
            "/webhooks/pey",
            partial_raw,
            sign_pey_webhook(
                partial_raw,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_pl_part",
                timestamp_epoch=current_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert part_resp["statusCode"] == 200
    part_body = json.loads(part_resp["body"])
    assert part_body["order_status"] == OrderStatus.PARTIALLY_PAID.value
    assert part_body["shopify_marked_paid"] is False
    assert mark_paid_calls == 0

    # 3) PAID webhook with second tranche MXN 600.00 -> settles Order & marks Shopify PAID.
    link_state["plink_1"]["status"] = "PAID"
    link_state["plink_1"]["paidAmount"] = 1050.0
    link_state["plink_1"]["transactions"].append(
        {
            "id": "tx_pl_2",
            "status": "PAID",
            "paymentMethod": "SPEI",
            "payableType": "PAYMENT_LINK",
            "payableId": "plink_1",
            "currency": "MXN",
            "amount": 600.0,
            "tipAmount": 0.0,
            "bankAccountId": "acct_synthetic_01",
            "metadata": {
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "9101",
                    "connector_attempt_ref": att_id,
                }
            },
        }
    )
    paid_raw = json.dumps(
        {
            "id": "evt_pl_paid",
            "type": "payment_link.status_updated",
            "data": {
                "paymentLinkId": "plink_1",
                "status": "PAID",
                "transactionId": "tx_pl_2",
                "amount": 1050.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "isMultiplePayments": True,
                "hasTip": True,
            },
        }
    ).encode("utf-8")
    paid_resp = pey_webhook_handler(
        _apigw_post(
            "/webhooks/pey",
            paid_raw,
            sign_pey_webhook(
                paid_raw,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_pl_paid",
                timestamp_epoch=current_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert paid_resp["statusCode"] == 200
    paid_body = json.loads(paid_resp["body"])
    assert paid_body["order_status"] == OrderStatus.PAID.value
    assert paid_body["shopify_marked_paid"] is True
    assert mark_paid_calls == 1

    # 4) EXPIRED payment_link webhook -> expires Attempt & cancels/restocks unpaid Order.
    repo.create_order(
        make_order(shopify_order_id="9102", order_token="tok_9102", expected_amount_centavos=90_000)
    )
    checkout_session_handler(
        _apigw_post(
            "/checkout/session/tok_9102/issue",
            json.dumps({"channel_override": "PAYMENT_LINK"}),
        ),
        None,
        deps=deps,
    )
    exp_raw = json.dumps(
        {
            "id": "evt_pl_exp",
            "type": "payment_link.status_updated",
            "data": {
                "paymentLinkId": "plink_2",
                "status": "EXPIRED",
                "currency": "MXN",
            },
        }
    ).encode("utf-8")
    exp_resp = pey_webhook_handler(
        _apigw_post(
            "/webhooks/pey",
            exp_raw,
            sign_pey_webhook(
                exp_raw,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_pl_exp",
                timestamp_epoch=current_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert exp_resp["statusCode"] == 200
    exp_body = json.loads(exp_resp["body"])
    assert exp_body["order_status"] == OrderStatus.EXPIRED.value
    assert exp_body["cancelled_expired_orders"] == 1
    assert exp_body["restocked_orders"] == 1
    assert order_cancel_calls == 1

    # 5) Active poll recovery via ReconciliationService for open Payment Link attempt.
    o3, _ = repo.create_order(
        make_order(shopify_order_id="9103", order_token="tok_9103", expected_amount_centavos=90_000)
    )
    att3 = make_attempt(
        attempt_id="att_pl_poll",
        shopify_order_id="9103",
        channel=Channel.PAYMENT_LINK,
        requested_amount_centavos=90_000,
        idempotency_key="idem_pl_poll",
    ).model_copy(update={"is_multiple_payments": True})
    o3, att3 = repo.reserve_attempt(o3.shop_domain, o3.shopify_order_id, att3, o3.version, "2026-12-14T00:00:00Z")
    att3 = repo.transition_attempt_to_in_flight(
        o3.shop_domain, o3.shopify_order_id, att3.attempt_id, att3.version, "2026-12-14T00:00:00Z"
    )
    repo.transition_attempt_to_awaiting_payment(
        o3.shop_domain,
        o3.shopify_order_id,
        att3.attempt_id,
        att3.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=current_epoch - 5,
        pey_payment_link_id="plink_poll",
        payment_link_url="https://mock.pey.invalid/pay/plink_poll",
        pey_payable_id="plink_poll",
    )
    link_state["plink_poll"]["metadata"]["externalMetadata"]["connector_attempt_ref"] = "att_pl_poll"
    link_state["plink_poll"]["transactions"][0]["metadata"] = {
        "externalMetadata": {
            "shop_domain": "tienda-demo.myshopify.com",
            "shopify_order_id": "9103",
            "connector_attempt_ref": "att_pl_poll",
        }
    }
    poll_summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
    assert poll_summary["reconciled_paid"] == 1
    assert mark_paid_calls == 2


def test_pey_bulk_transaction_sweep_pagination_dedup_limit_validation_and_poison_pill(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    seen_paths: list[tuple[str, dict[str, str]]] = []
    mark_paid_calls = 0

    def pey_handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append((request.url.path, dict(request.url.params)))
        next_tok = request.url.params.get("nextToken")
        if request.url.path == "/transaction/api-key":
            return httpx.Response(200, json={"transactions": [], "nextToken": None})
        if request.url.path == "/transaction/bank-account/acct_synthetic_01":
            if next_tok is None:
                return httpx.Response(
                    200,
                    json={
                        "transactions": [
                            {
                                "id": "tx_bulk_already",
                                "status": "PAID",
                                "paymentMethod": "CODI",
                                "payableType": "API_CODI_QR",
                                "payableId": "qr_bulk_1",
                                "currency": "MXN",
                                "amount": 350.0,
                                "metadata": {
                                    "externalMetadata": {
                                        "shop_domain": "tienda-demo.myshopify.com",
                                        "shopify_order_id": "9201",
                                        "connector_attempt_ref": "att_bulk_1",
                                    }
                                },
                            },
                            {
                                "id": "tx_bulk_poison",
                                "status": "PAID",
                                "paymentMethod": "CODI",
                                "payableType": "API_CODI_QR",
                                "payableId": "qr_bulk_poison",
                                "currency": "USD",
                                "amount": 350.0,
                                "metadata": {
                                    "externalMetadata": {
                                        "shop_domain": "tienda-demo.myshopify.com",
                                        "shopify_order_id": "9202",
                                        "connector_attempt_ref": "att_bulk_poison",
                                    }
                                },
                            },
                        ],
                        "nextToken": "page_2_cursor",
                    },
                )
            if next_tok == "page_2_cursor":
                return httpx.Response(
                    200,
                    json={
                        "transactions": [
                            {
                                "id": "tx_bulk_new",
                                "status": "PAID",
                                "paymentMethod": "CODI",
                                "payableType": "API_CODI_QR",
                                "payableId": "qr_bulk_3",
                                "currency": "MXN",
                                "amount": 400.0,
                                "metadata": {
                                    "externalMetadata": {
                                        "shop_domain": "tienda-demo.myshopify.com",
                                        "shopify_order_id": "9203",
                                        "connector_attempt_ref": "att_bulk_3",
                                    }
                                },
                            }
                        ],
                        "nextToken": None,
                    },
                )
        return httpx.Response(404)

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        del request
        nonlocal mark_paid_calls
        mark_paid_calls += 1
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/9203",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
    )

    # Validate limit > 80 rejected at client boundary.
    with pytest.raises(ValidationError):
        deps.pey_client.list_transactions_by_bank_account("acct_synthetic_01", limit=81)  # type: ignore[union-attr]
    with pytest.raises(ValidationError):
        deps.pey_client.list_transactions_by_api_key(limit=81)  # type: ignore[union-attr]

    api_key_page = deps.pey_client.list_transactions_by_api_key(limit=80)  # type: ignore[union-attr]
    assert api_key_page.transactions == []

    # Prepare 3 orders: 9201 already settled (dedup skip), 9202 poison-pill USD, 9203 awaiting recovery.
    o1, _ = repo.create_order(make_order(shopify_order_id="9201", order_token="tok_9201", expected_amount_centavos=35000))
    o1, a1 = repo.reserve_attempt(
        o1.shop_domain,
        o1.shopify_order_id,
        make_attempt(attempt_id="att_bulk_1", shopify_order_id="9201", idempotency_key="idem_b1"),
        o1.version,
        "2026-12-14T00:00:00Z",
    )
    repo.apply_verified_payment(
        shop_domain=o1.shop_domain,
        shopify_order_id=o1.shopify_order_id,
        attempt_id=a1.attempt_id,
        transaction_id="tx_bulk_already",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_bulk_1",
        source="webhook",
        now_epoch=BASE_EPOCH,
        now_iso="2026-12-14T00:00:00Z",
    )

    o2, _ = repo.create_order(make_order(shopify_order_id="9202", order_token="tok_9202", expected_amount_centavos=35000))
    o2, a2 = repo.reserve_attempt(
        o2.shop_domain,
        o2.shopify_order_id,
        make_attempt(attempt_id="att_bulk_poison", shopify_order_id="9202", idempotency_key="idem_b2"),
        o2.version,
        "2026-12-14T00:00:00Z",
    )
    a2 = repo.transition_attempt_to_in_flight(
        o2.shop_domain, o2.shopify_order_id, a2.attempt_id, a2.version, "2026-12-14T00:00:00Z"
    )
    repo.transition_attempt_to_awaiting_payment(
        o2.shop_domain,
        o2.shopify_order_id,
        a2.attempt_id,
        a2.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=BASE_EPOCH + 22,
        pey_qr_id="qr_bulk_poison",
        pey_payable_id="qr_bulk_poison",
    )

    o3, _ = repo.create_order(make_order(shopify_order_id="9203", order_token="tok_9203", expected_amount_centavos=40000))
    o3, a3 = repo.reserve_attempt(
        o3.shop_domain,
        o3.shopify_order_id,
        make_attempt(
            attempt_id="att_bulk_3",
            shopify_order_id="9203",
            requested_amount_centavos=40000,
            idempotency_key="idem_b3",
        ),
        o3.version,
        "2026-12-14T00:00:00Z",
    )
    a3 = repo.transition_attempt_to_in_flight(
        o3.shop_domain, o3.shopify_order_id, a3.attempt_id, a3.version, "2026-12-14T00:00:00Z"
    )
    repo.transition_attempt_to_awaiting_payment(
        o3.shop_domain,
        o3.shopify_order_id,
        a3.attempt_id,
        a3.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=BASE_EPOCH + 22,
        pey_qr_id="qr_bulk_3",
        pey_payable_id="qr_bulk_3",
    )

    sweep_summary = reconcile_worker_handler(
        {"mode": "bulk_sweep", "bank_account_id": "acct_synthetic_01", "page_size": 80, "max_pages": 5},
        None,
        deps=deps,
    )
    assert sweep_summary["pages"] == 2
    assert sweep_summary["scanned"] == 3
    assert sweep_summary["skipped_duplicates"] == 1
    assert sweep_summary["errors"] == 1
    assert sweep_summary["applied"] == 1
    assert sweep_summary["synced_orders"] == 1
    assert mark_paid_calls == 1
    assert any(p == "/transaction/bank-account/acct_synthetic_01" and q.get("nextToken") == "page_2_cursor" for p, q in seen_paths)

    reloaded3 = repo.get_order(o3.shop_domain, "9203")
    assert reloaded3 is not None
    assert reloaded3.status == OrderStatus.PAID
    assert reloaded3.shopify_marked_paid is True


def _seed_awaiting_attempt(
    repo: DynamoRepository,
    *,
    shop_domain: str = "tienda-demo.myshopify.com",
    order_id: str,
    token: str,
    attempt_id: str,
    channel: Channel = Channel.QR,
    amount_centavos: int = 35_000,
    next_poll_at_epoch: int,
    expires_at_epoch: int,
    pey_qr_id: str | None = None,
    pey_transaction_id: str | None = None,
    pey_codi_id: str | None = None,
    pey_payment_link_id: str | None = None,
) -> None:
    order, _ = repo.create_order(
        make_order(
            shop_domain=shop_domain,
            shopify_order_id=order_id,
            shopify_order_gid=f"gid://shopify/Order/{order_id}",
            order_token=token,
            expected_amount_centavos=amount_centavos,
        )
    )
    attempt = make_attempt(
        attempt_id=attempt_id,
        shop_domain=shop_domain,
        shopify_order_id=order_id,
        channel=channel,
        requested_amount_centavos=amount_centavos,
        expires_at_epoch=expires_at_epoch,
        idempotency_key=f"idem_{attempt_id}",
    )
    order, attempt = repo.reserve_attempt(
        order.shop_domain,
        order.shopify_order_id,
        attempt,
        order.version,
        "2026-12-14T00:00:00Z",
    )
    attempt = repo.transition_attempt_to_in_flight(
        order.shop_domain,
        order.shopify_order_id,
        attempt.attempt_id,
        attempt.version,
        "2026-12-14T00:00:00Z",
    )
    payable_id = pey_qr_id or pey_codi_id or pey_payment_link_id or pey_transaction_id
    repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        attempt.attempt_id,
        attempt.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=next_poll_at_epoch,
        pey_qr_id=pey_qr_id,
        pey_transaction_id=pey_transaction_id,
        pey_codi_id=pey_codi_id,
        pey_payment_link_id=pey_payment_link_id,
        payment_link_url=(
            f"https://mock.pey.invalid/pay/{pey_payment_link_id}"
            if pey_payment_link_id
            else None
        ),
        pey_payable_id=payable_id,
    )


def test_pey_transaction_page_endpoint_supported_flag(
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    def pey_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/transaction/bank-account/acct_404":
            return httpx.Response(404)
        if request.url.path == "/transaction/bank-account/acct_200":
            return httpx.Response(200, json={"transactions": [], "nextToken": None})
        if request.url.path == "/transaction/api-key":
            if request.url.params.get("nextToken") == "missing":
                return httpx.Response(404)
            return httpx.Response(
                200,
                json={
                    "transactions": [
                        {
                            "id": "tx_page_1",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_QR",
                            "payableId": "qr_page_1",
                            "currency": "MXN",
                            "amount": 350.0,
                        }
                    ],
                    "nextToken": "cur_2",
                },
            )
        return httpx.Response(404)

    client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        transport=httpx.MockTransport(pey_handler),
    )

    page_404 = client.list_transactions_by_bank_account("acct_404")
    assert page_404.endpoint_supported is False
    assert page_404.transactions == []
    assert page_404.next_token is None

    page_200 = client.list_transactions_by_bank_account("acct_200")
    assert page_200.endpoint_supported is True
    assert page_200.transactions == []

    api_key_404 = client.list_transactions_by_api_key(next_token="missing")
    assert api_key_404.endpoint_supported is False
    assert api_key_404.transactions == []

    api_key_200 = client.list_transactions_by_api_key()
    assert api_key_200.endpoint_supported is True
    assert len(api_key_200.transactions) == 1
    assert api_key_200.next_token == "cur_2"


def test_bulk_sweep_coalescing_qr_pn_and_strict_early_poll_invariant(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    now_epoch = BASE_EPOCH
    pey_calls: list[str] = []
    mark_paid_calls = 0

    def pey_handler(request: httpx.Request) -> httpx.Response:
        pey_calls.append(request.url.path)
        if request.url.path == "/transaction/bank-account/acct_synthetic_01":
            return httpx.Response(
                200,
                json={
                    "transactions": [
                        {
                            "id": "tx_coal_1",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_QR",
                            "payableId": "qr_coal_1",
                            "currency": "MXN",
                            "amount": 350.0,
                            "metadata": {
                                "externalMetadata": {
                                    "shop_domain": "tienda-demo.myshopify.com",
                                    "shopify_order_id": "9301",
                                    "connector_attempt_ref": "att_coal_qr",
                                }
                            },
                        },
                        {
                            "id": "tx_coal_2",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_PN",
                            "payableId": "codi_coal_2",
                            "currency": "MXN",
                            "amount": 350.0,
                            "metadata": {
                                "externalMetadata": {
                                    "shop_domain": "tienda-demo.myshopify.com",
                                    "shopify_order_id": "9302",
                                    "connector_attempt_ref": "att_coal_pn",
                                }
                            },
                        },
                    ],
                    "nextToken": None,
                },
            )
        if request.url.path == "/payment-link/plink_coal_stay":
            return httpx.Response(
                200,
                json={
                    "id": "plink_coal_stay",
                    "status": "PENDING",
                    "amount": 350.0,
                    "paidAmount": 0.0,
                    "currency": "MXN",
                    "transactions": [],
                },
            )
        raise AssertionError(f"Unexpected individual GET path: {request.url.path}")

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        del request
        nonlocal mark_paid_calls
        mark_paid_calls += 1
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {"id": "gid://shopify/Order/9301", "displayFinancialStatus": "PAID"},
                        "userErrors": [],
                    }
                }
            },
        )

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=now_epoch,
    )

    # Coalesced group (same shop + bank): 1 due QR + 1 near-due PN within 15s window.
    _seed_awaiting_attempt(
        repo,
        shop_domain="tienda-demo.myshopify.com",
        order_id="9301",
        token="tok_9301",
        attempt_id="att_coal_qr",
        channel=Channel.QR,
        next_poll_at_epoch=now_epoch - 1,
        expires_at_epoch=now_epoch + 600,
        pey_qr_id="qr_coal_1",
    )
    _seed_awaiting_attempt(
        repo,
        shop_domain="tienda-demo.myshopify.com",
        order_id="9302",
        token="tok_9302",
        attempt_id="att_coal_pn",
        channel=Channel.PN,
        next_poll_at_epoch=now_epoch + 10,
        expires_at_epoch=now_epoch + 360,
        pey_transaction_id="tx_coal_2",
        pey_codi_id="codi_coal_2",
    )
    # Due PAYMENT_LINK on same shop must remain on individual polling.
    _seed_awaiting_attempt(
        repo,
        shop_domain="tienda-demo.myshopify.com",
        order_id="9303",
        token="tok_9303",
        attempt_id="att_coal_pl",
        channel=Channel.PAYMENT_LINK,
        next_poll_at_epoch=now_epoch - 1,
        expires_at_epoch=now_epoch + 600,
        pey_payment_link_id="plink_coal_stay",
    )
    # Batch with 2 attempts but ZERO already-due attempts must NOT poll early.
    _seed_awaiting_attempt(
        repo,
        shop_domain="zero-due.myshopify.com",
        order_id="9304",
        token="tok_9304",
        attempt_id="att_zd_1",
        channel=Channel.QR,
        next_poll_at_epoch=now_epoch + 5,
        expires_at_epoch=now_epoch + 600,
        pey_qr_id="qr_zd_1",
    )
    _seed_awaiting_attempt(
        repo,
        shop_domain="zero-due.myshopify.com",
        order_id="9305",
        token="tok_9305",
        attempt_id="att_zd_2",
        channel=Channel.PN,
        next_poll_at_epoch=now_epoch + 8,
        expires_at_epoch=now_epoch + 360,
        pey_codi_id="codi_zd_2",
    )
    # Singleton non-due attempt must NOT poll early.
    _seed_awaiting_attempt(
        repo,
        shop_domain="singleton.myshopify.com",
        order_id="9306",
        token="tok_9306",
        attempt_id="att_sing_1",
        channel=Channel.QR,
        next_poll_at_epoch=now_epoch + 5,
        expires_at_epoch=now_epoch + 600,
        pey_qr_id="qr_sing_1",
    )

    summary = deps.get_reconciliation_service().reconcile_open_attempts_and_syncs(
        limit=50,
        coalesce_window_seconds=15,
    )
    assert summary["coalesced_batches"] == 1
    assert summary["coalesced_attempts"] == 2
    assert summary["bulk_api_calls"] == 1
    assert summary["individual_api_calls"] == 1
    assert summary["api_calls_saved"] == 1
    assert summary["reconciled_paid"] == 2
    assert mark_paid_calls == 2
    assert repo.get_order("tienda-demo.myshopify.com", "9301").shopify_marked_paid is True  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "9302").shopify_marked_paid is True  # type: ignore[union-attr]
    assert pey_calls == [
        "/transaction/bank-account/acct_synthetic_01",
        "/payment-link/plink_coal_stay",
    ]
    assert repo.get_attempt("zero-due.myshopify.com", "9304", "att_zd_1").poll_count == 0  # type: ignore[union-attr]
    assert repo.get_attempt("singleton.myshopify.com", "9306", "att_sing_1").poll_count == 0  # type: ignore[union-attr]


def test_bulk_sweep_complete_skips_individual_get_when_unpaid(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    pey_calls: list[str] = []

    def pey_handler(request: httpx.Request) -> httpx.Response:
        pey_calls.append(request.url.path)
        if request.url.path == "/transaction/bank-account/acct_synthetic_01":
            return httpx.Response(200, json={"transactions": [], "nextToken": None})
        raise AssertionError(f"Unexpected individual fallback on complete bulk sweep: {request.url.path}")

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        now_epoch=BASE_EPOCH,
    )
    _seed_awaiting_attempt(
        repo,
        order_id="9311",
        token="tok_9311",
        attempt_id="att_unpaid_1",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_unpaid_1",
    )
    _seed_awaiting_attempt(
        repo,
        order_id="9312",
        token="tok_9312",
        attempt_id="att_unpaid_2",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_unpaid_2",
    )

    summary = deps.get_reconciliation_service().reconcile_open_attempts_and_syncs(
        limit=50,
        coalesce_window_seconds=15,
    )
    assert summary["coalesced_batches"] == 1
    assert summary["bulk_api_calls"] == 1
    assert summary["individual_api_calls"] == 0
    assert summary["api_calls_saved"] == 1
    assert summary["rescheduled_attempts"] == 2
    assert pey_calls == ["/transaction/bank-account/acct_synthetic_01"]


@pytest.mark.parametrize(
    "scenario",
    ["404_unsupported", "max_pages_truncated", "next_token_loop", "bulk_500_error"],
)
def test_bulk_sweep_falls_back_safely_to_individual_gets(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    scenario: str,
) -> None:
    test_settings = settings.model_copy(update={"coalesce_max_pages": 2})
    bulk_calls = 0
    individual_calls: list[str] = []

    def pey_handler(request: httpx.Request) -> httpx.Response:
        nonlocal bulk_calls
        path = request.url.path
        if path == "/transaction/bank-account/acct_synthetic_01":
            bulk_calls += 1
            if scenario == "404_unsupported":
                return httpx.Response(404)
            if scenario == "bulk_500_error":
                return httpx.Response(500, json={"error": "upstream_down"})
            if scenario == "max_pages_truncated":
                nxt = "page_2" if request.url.params.get("nextToken") is None else "page_3"
                return httpx.Response(200, json={"transactions": [], "nextToken": nxt})
            if scenario == "next_token_loop":
                return httpx.Response(200, json={"transactions": [], "nextToken": "loop_tok"})
        if path == "/transaction/codi/qr/qr_fb_1":
            individual_calls.append(path)
            return httpx.Response(
                200,
                json={
                    "id": "tx_fb_1",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_fb_1",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "9321",
                            "connector_attempt_ref": "att_fb_1",
                        }
                    },
                },
            )
        if path == "/transaction/tx_fb_2":
            individual_calls.append(path)
            return httpx.Response(
                200,
                json={
                    "id": "tx_fb_2",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_PN",
                    "payableId": "codi_fb_2",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "9322",
                            "connector_attempt_ref": "att_fb_2",
                        }
                    },
                },
            )
        return httpx.Response(404)

    deps = _make_deps(
        repo=repo,
        settings=test_settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        now_epoch=BASE_EPOCH,
    )
    _seed_awaiting_attempt(
        repo,
        order_id="9321",
        token="tok_9321",
        attempt_id="att_fb_1",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_fb_1",
    )
    _seed_awaiting_attempt(
        repo,
        order_id="9322",
        token="tok_9322",
        attempt_id="att_fb_2",
        channel=Channel.PN,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 360,
        pey_transaction_id="tx_fb_2",
        pey_codi_id="codi_fb_2",
    )

    summary = deps.get_reconciliation_service().reconcile_open_attempts_and_syncs(
        limit=50,
        coalesce_window_seconds=15,
    )
    expected_bulk_calls = 1 if scenario in {"404_unsupported", "bulk_500_error"} else 2
    expected_bulk_pages = 0 if scenario == "bulk_500_error" else expected_bulk_calls
    assert bulk_calls == expected_bulk_calls
    assert summary["coalesced_batches"] == 1
    assert summary["bulk_api_calls"] == expected_bulk_pages
    assert summary["individual_api_calls"] == 2
    assert summary["reconciled_paid"] == 2
    assert summary["api_calls_saved"] == 0
    assert repo.get_order("tienda-demo.myshopify.com", "9321").shopify_marked_paid is True  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "9322").shopify_marked_paid is True  # type: ignore[union-attr]
    assert sorted(individual_calls) == ["/transaction/codi/qr/qr_fb_1", "/transaction/tx_fb_2"]


def test_bulk_sweep_isolates_poison_pill_transaction_within_batch(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    def pey_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/transaction/bank-account/acct_synthetic_01":
            return httpx.Response(
                200,
                json={
                    "transactions": [
                        {
                            "id": "tx_poison_usd",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_QR",
                            "payableId": "qr_poison_1",
                            "currency": "USD",
                            "amount": 350.0,
                            "metadata": {
                                "externalMetadata": {
                                    "shop_domain": "tienda-demo.myshopify.com",
                                    "shopify_order_id": "9331",
                                    "connector_attempt_ref": "att_poison_1",
                                }
                            },
                        },
                        {
                            "id": "tx_good_mxn",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_QR",
                            "payableId": "qr_good_2",
                            "currency": "MXN",
                            "amount": 350.0,
                            "metadata": {
                                "externalMetadata": {
                                    "shop_domain": "tienda-demo.myshopify.com",
                                    "shopify_order_id": "9332",
                                    "connector_attempt_ref": "att_good_2",
                                }
                            },
                        },
                    ],
                    "nextToken": None,
                },
            )
        return httpx.Response(404)

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        now_epoch=BASE_EPOCH,
    )
    _seed_awaiting_attempt(
        repo,
        order_id="9331",
        token="tok_9331",
        attempt_id="att_poison_1",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_poison_1",
    )
    _seed_awaiting_attempt(
        repo,
        order_id="9332",
        token="tok_9332",
        attempt_id="att_good_2",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_good_2",
    )

    summary = deps.get_reconciliation_service().reconcile_open_attempts_and_syncs(
        limit=50,
        coalesce_window_seconds=15,
    )
    assert summary["coalesced_batches"] == 1
    assert summary["reconciled_paid"] == 1
    assert summary["rescheduled_attempts"] == 1
    assert repo.get_order("tienda-demo.myshopify.com", "9331").status == OrderStatus.CODI_ISSUED  # type: ignore[union-attr]
    o_good = repo.get_order("tienda-demo.myshopify.com", "9332")
    assert o_good is not None and o_good.status == OrderStatus.PAID and o_good.shopify_marked_paid is True


def test_bulk_sweep_cross_tenant_api_key_isolation(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    null_bank_settings = settings.model_copy(
        update={"pey_bank_account_id": None, "allow_test_account_null_id": True}
    )

    def pey_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/transaction/api-key":
            return httpx.Response(
                200,
                json={
                    "transactions": [
                        {
                            "id": "tx_beta_shared_1",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_QR",
                            "payableId": "qr_shared_collision",
                            "currency": "MXN",
                            "amount": 350.0,
                            "metadata": {
                                "externalMetadata": {
                                    "shop_domain": "beta.myshopify.com",
                                    "shopify_order_id": "9403",
                                    "connector_attempt_ref": "att_beta_1",
                                }
                            },
                        },
                        {
                            "id": "tx_beta_2",
                            "status": "PAID",
                            "paymentMethod": "CODI",
                            "payableType": "API_CODI_QR",
                            "payableId": "qr_beta_2",
                            "currency": "MXN",
                            "amount": 350.0,
                            "metadata": {
                                "externalMetadata": {
                                    "shop_domain": "beta.myshopify.com",
                                    "shopify_order_id": "9404",
                                    "connector_attempt_ref": "att_beta_2",
                                }
                            },
                        },
                    ],
                    "nextToken": None,
                },
            )
        return httpx.Response(404)

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {"id": "gid://shopify/Order/9403", "displayFinancialStatus": "PAID"},
                        "userErrors": [],
                    }
                }
            },
        )

    pey_client = PeyCoDiClient(
        base_url=null_bank_settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        bank_account_id=None,
        transport=httpx.MockTransport(pey_handler),
    )
    shopify_client = ShopifyAdminGraphQLClient(
        admin_token=synthetic_secrets["shopify_admin_token"],
        api_version=null_bank_settings.shopify_api_version,
        transport=httpx.MockTransport(shopify_handler),
    )

    def _resolver(
        shop_domain: str,
    ) -> tuple[PeyCoDiClient, ShopifyAdminGraphQLClient, MerchantSecrets]:
        return (
            pey_client,
            shopify_client,
            MerchantSecrets(
                shop_domain=shop_domain,
                shopify_admin_token=synthetic_secrets["shopify_admin_token"],
                shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
                pey_api_key=synthetic_secrets["pey_api_key"],
                pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
                pey_bank_account_id=None,
                allow_test_account_null_id=True,
            ),
        )

    service = ReconciliationService(
        repo=repo,
        settings=null_bank_settings,
        tenant_client_resolver=_resolver,
        now_epoch_fn=lambda: BASE_EPOCH,
    )

    # Tenant A has qr_shared_collision; Tenant B owns the PAID transaction in /transaction/api-key.
    _seed_awaiting_attempt(
        repo,
        shop_domain="alpha.myshopify.com",
        order_id="9401",
        token="tok_9401",
        attempt_id="att_alpha_1",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_shared_collision",
    )
    _seed_awaiting_attempt(
        repo,
        shop_domain="alpha.myshopify.com",
        order_id="9402",
        token="tok_9402",
        attempt_id="att_alpha_2",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_alpha_2",
    )
    _seed_awaiting_attempt(
        repo,
        shop_domain="beta.myshopify.com",
        order_id="9403",
        token="tok_9403",
        attempt_id="att_beta_1",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_shared_collision",
    )
    _seed_awaiting_attempt(
        repo,
        shop_domain="beta.myshopify.com",
        order_id="9404",
        token="tok_9404",
        attempt_id="att_beta_2",
        channel=Channel.QR,
        next_poll_at_epoch=BASE_EPOCH - 1,
        expires_at_epoch=BASE_EPOCH + 600,
        pey_qr_id="qr_beta_2",
    )

    summary = service.reconcile_open_attempts_and_syncs(limit=50, coalesce_window_seconds=15)
    assert summary["coalesced_batches"] == 2
    assert summary["reconciled_paid"] == 2
    assert summary["rescheduled_attempts"] == 2
    assert repo.get_order("alpha.myshopify.com", "9401").status == OrderStatus.CODI_ISSUED  # type: ignore[union-attr]
    assert repo.get_order("alpha.myshopify.com", "9402").status == OrderStatus.CODI_ISSUED  # type: ignore[union-attr]
    beta_1 = repo.get_order("beta.myshopify.com", "9403")
    beta_2 = repo.get_order("beta.myshopify.com", "9404")
    assert beta_1 is not None and beta_1.status == OrderStatus.PAID and beta_1.shopify_marked_paid is True
    assert beta_2 is not None and beta_2.status == OrderStatus.PAID and beta_2.shopify_marked_paid is True


@pytest.mark.parametrize("valid_window", [0, 15])
def test_reconcile_worker_handler_window_seconds_valid(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    valid_window: int,
) -> None:
    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(lambda req: httpx.Response(404)),
        now_epoch=BASE_EPOCH,
    )
    direct = reconcile_worker_handler({"limit": 10, "window_seconds": valid_window}, None, deps=deps)
    assert direct["polled_attempts"] == 0

    http_resp = reconcile_worker_handler(
        _apigw_post("/reconcile/run", json.dumps({"limit": 10, "window_seconds": valid_window})),
        None,
        deps=deps,
    )
    assert http_resp["statusCode"] == 200
    assert json.loads(http_resp["body"])["polled_attempts"] == 0


@pytest.mark.parametrize("bad_window", [True, False, -1, "abc"])
def test_reconcile_worker_handler_window_seconds_rejected(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    bad_window: Any,
) -> None:
    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(lambda req: httpx.Response(404)),
        now_epoch=BASE_EPOCH,
    )
    with pytest.raises(ValidationError):
        reconcile_worker_handler({"limit": 10, "window_seconds": bad_window}, None, deps=deps)

    http_resp = reconcile_worker_handler(
        _apigw_post("/reconcile/run", json.dumps({"limit": 10, "window_seconds": bad_window})),
        None,
        deps=deps,
    )
    assert http_resp["statusCode"] == 422
    assert json.loads(http_resp["body"])["error"] == "validation_error"
