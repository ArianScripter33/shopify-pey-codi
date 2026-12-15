"""Deterministic Gate 2 regression tests for verified runtime and concurrency defects."""

from __future__ import annotations

import base64
import json
import threading
import time
from typing import Any

import boto3
import httpx

from shopify_codi.config import Settings
from shopify_codi.domain.models import Channel, MerchantSecrets, OrderStatus, ShopifySyncStatus
from shopify_codi.handlers.api_handlers import (
    HandlerDependencies,
    checkout_session_handler,
    orders_create_handler,
    pey_webhook_handler,
    reconcile_worker_handler,
)
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.services.reconciliation_service import ReconciliationService
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository
from shopify_codi.storage.kms_envelope import KmsEnvelopeProvider
from tests.conftest import TEST_REGION, TEST_TABLE_NAME, make_attempt, make_order
from tests.test_pey_reconciliation import sign_pey_webhook
from tests.test_shopify_integration import sign_shopify_hmac

NOW_EPOCH = 1797206400
NOW_ISO = "2026-12-14T00:00:00Z"


def test_checkout_issue_non_string_device_surface_returns_422_not_500(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """Non-string JSON device_surface must return HTTP 422 rather than crashing with Pydantic 500."""
    repo.create_order(make_order(shopify_order_id="9501", order_token="tok_9501"))
    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=PeyCoDiClient(
            base_url=settings.pey_base_url,
            api_key=synthetic_secrets["pey_api_key"],
            transport=httpx.MockTransport(
                lambda req: httpx.Response(201, json={"id": "qr_9501", "qrString": "QR_9501"})
            ),
        ),
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
        now_epoch_fn=lambda: NOW_EPOCH,
    )

    resp = checkout_session_handler(
        {
            "httpMethod": "POST",
            "path": "/checkout/session/tok_9501/issue",
            "pathParameters": {"order_token": "tok_9501"},
            "headers": {"Content-Type": "application/json"},
            "isBase64Encoded": False,
            "body": json.dumps({"channel_override": "QR", "device_surface": 12345}),
        },
        None,
        deps=deps,
    )
    assert resp["statusCode"] == 422


def test_shopify_orders_create_whitespace_token_does_not_crash_500(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """Whitespace-only token in Shopify webhook must fall back or return 422, never unhandled 500."""
    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        now_epoch_fn=lambda: NOW_EPOCH,
    )
    raw = json.dumps(
        {
            "id": 9502,
            "currency": "MXN",
            "financial_status": "pending",
            "total_price": "200.00",
            "token": "   ",
        }
    ).encode("utf-8")

    resp = orders_create_handler(
        {
            "httpMethod": "POST",
            "path": "/webhooks/shopify/orders-create",
            "headers": {
                "x-shopify-hmac-sha256": sign_shopify_hmac(
                    raw, synthetic_secrets["shopify_webhook_secret"]
                ),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_ws_9502",
            },
            "isBase64Encoded": False,
            "body": raw.decode("utf-8"),
        },
        None,
        deps=deps,
    )
    assert resp["statusCode"] in {200, 422}


def test_reconcile_worker_expired_shopify_sync_lease_race_does_not_crash(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """Stalled worker resuming after lease expiry and SYNCED completion must not crash on fail_shopify_sync."""
    cfg = settings.model_copy(update={"shopify_sync_lease_seconds": 10})
    order, _ = repo.create_order(make_order(shopify_order_id="9503", order_token="tok_9503"))
    att = make_attempt(attempt_id="att_9503", shopify_order_id="9503", channel=Channel.QR)
    order, att = repo.reserve_attempt(
        order.shop_domain, order.shopify_order_id, att, order.version, NOW_ISO
    )
    att = repo.transition_attempt_to_in_flight(
        order.shop_domain, order.shopify_order_id, att.attempt_id, att.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        att.version,
        NOW_ISO,
        next_poll_at_epoch=NOW_EPOCH,
        pey_qr_id="qr_9503",
        pey_payable_id="qr_9503",
    )
    repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_9503",
        amount_centavos=35000,
        channel=Channel.QR,
        payable_id="qr_9503",
        source="poll",
        now_epoch=NOW_EPOCH,
        now_iso=NOW_ISO,
    )

    w1_in_flight = threading.Event()
    w2_done = threading.Event()
    call_count = 0

    def shopify_transport(req: httpx.Request) -> httpx.Response:
        del req
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            w1_in_flight.set()
            w2_done.wait(timeout=3.0)
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/9503",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    def run_worker(epoch: int, *, signal_done: bool = False) -> dict[str, Any]:
        deps = HandlerDependencies(
            settings=cfg,
            repo=DynamoRepository(
                TEST_TABLE_NAME,
                client=boto3.client("dynamodb", region_name=TEST_REGION),
                region_name=TEST_REGION,
            ),
            pey_client=PeyCoDiClient(
                base_url=cfg.pey_base_url,
                api_key=synthetic_secrets["pey_api_key"],
                transport=httpx.MockTransport(lambda r: httpx.Response(404)),
            ),
            shopify_client=ShopifyAdminGraphQLClient(
                admin_token=synthetic_secrets["shopify_admin_token"],
                transport=httpx.MockTransport(shopify_transport),
            ),
            now_epoch_fn=lambda: epoch,
        )
        try:
            return reconcile_worker_handler({"limit": 50}, None, deps=deps)
        finally:
            if signal_done:
                w2_done.set()

    w1_exc: list[BaseException] = []

    def target_w1() -> None:
        try:
            run_worker(NOW_EPOCH)
        except BaseException as exc:  # pragma: no cover - captured for assertion
            w1_exc.append(exc)

    t1 = threading.Thread(target=target_w1)
    t1.start()
    assert w1_in_flight.wait(timeout=2.0)

    # Worker 2 reclaims after 10s lease expiry and completes sync -> SYNCED.
    summary_w2 = run_worker(NOW_EPOCH + 15, signal_done=True)
    t1.join(timeout=5.0)

    assert summary_w2["synced_orders"] == 1
    assert w1_exc == [], f"Stalled worker raised unhandled exception: {w1_exc!r}"

    final_order = repo.get_order(order.shop_domain, order.shopify_order_id)
    assert final_order is not None
    assert final_order.status == OrderStatus.PAID
    assert final_order.shopify_sync_status == ShopifySyncStatus.SYNCED
    assert final_order.shopify_marked_paid is True


def test_reconcile_worker_isolates_poison_pill_verification_error(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """A PeyApiError from verify_transaction_against_attempt must not abort the reconciliation sweep."""
    now = int(time.time())
    order1, _ = repo.create_order(make_order(shopify_order_id="9504", order_token="tok_9504"))
    att1 = make_attempt(attempt_id="att_9504", shopify_order_id="9504", channel=Channel.QR)
    order1, att1 = repo.reserve_attempt(
        order1.shop_domain, order1.shopify_order_id, att1, order1.version, NOW_ISO
    )
    att1 = repo.transition_attempt_to_in_flight(
        order1.shop_domain, order1.shopify_order_id, att1.attempt_id, att1.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order1.shop_domain,
        order1.shopify_order_id,
        att1.attempt_id,
        att1.version,
        NOW_ISO,
        next_poll_at_epoch=now,
        pey_qr_id="qr_bad_currency",
        pey_payable_id="qr_bad_currency",
    )

    order2, _ = repo.create_order(make_order(shopify_order_id="9505", order_token="tok_9505"))
    att2 = make_attempt(attempt_id="att_9505", shopify_order_id="9505", channel=Channel.QR)
    order2, att2 = repo.reserve_attempt(
        order2.shop_domain, order2.shopify_order_id, att2, order2.version, NOW_ISO
    )
    att2 = repo.transition_attempt_to_in_flight(
        order2.shop_domain, order2.shopify_order_id, att2.attempt_id, att2.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order2.shop_domain,
        order2.shopify_order_id,
        att2.attempt_id,
        att2.version,
        NOW_ISO,
        next_poll_at_epoch=now + 1,
        pey_qr_id="qr_good_9505",
        pey_payable_id="qr_good_9505",
    )

    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/transaction/codi/qr/qr_bad_currency":
            return httpx.Response(
                200,
                json={
                    "id": "tx_bad_currency",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_bad_currency",
                    "currency": "USD",
                    "amount": 350.0,
                },
            )
        if req.url.path == "/transaction/codi/qr/qr_good_9505":
            return httpx.Response(
                200,
                json={
                    "id": "tx_good_9505",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_good_9505",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": order2.shop_domain,
                            "shopify_order_id": "9505",
                            "connector_attempt_ref": "att_9505",
                        }
                    },
                },
            )
        return httpx.Response(404)

    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=PeyCoDiClient(
            base_url=settings.pey_base_url,
            api_key=synthetic_secrets["pey_api_key"],
            bank_account_id=settings.effective_bank_account_id,
            transport=httpx.MockTransport(pey_handler),
        ),
        shopify_client=ShopifyAdminGraphQLClient(
            admin_token=synthetic_secrets["shopify_admin_token"],
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={
                        "data": {
                            "orderMarkAsPaid": {
                                "order": {
                                    "id": "gid://shopify/Order/9505",
                                    "displayFinancialStatus": "PAID",
                                },
                                "userErrors": [],
                            }
                        }
                    },
                )
            ),
        ),
        now_epoch_fn=lambda: now + 5,
    )

    summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
    assert summary["reconciled_paid"] == 1
    reloaded2 = repo.get_order(order2.shop_domain, "9505")
    assert reloaded2 is not None
    assert reloaded2.status == OrderStatus.PAID


def test_pey_webhook_cross_tenant_payment_link_cancel_rejected(
    repo: DynamoRepository,
    settings: Settings,
    kms_client: Any,
    kms_key_id: str,
) -> None:
    """Webhook signed by Tenant A MUST NOT cancel or touch Tenant B's Payment Link or Shopify order."""
    kms = KmsEnvelopeProvider(kms_client=kms_client, cache_ttl_seconds=300)
    sec_a = "whsec_" + base64.b64encode(b"tenant-a-pey-webhook-secret-32b!").decode("ascii")
    sec_b = "whsec_" + base64.b64encode(b"tenant-b-pey-webhook-secret-32b!").decode("ascii")

    for shop, sec in (("shop-a.myshopify.com", sec_a), ("shop-b.myshopify.com", sec_b)):
        cfg = kms.encrypt_secrets(
            MerchantSecrets(
                shop_domain=shop,
                pey_api_key=f"pey-key-{shop}",
                pey_webhook_secret=sec,
                shopify_webhook_secret=f"sh-wh-{shop}",
                shopify_admin_token=f"sh-tok-{shop}",
            ),
            kms_key_id=kms_key_id,
        )
        repo.put_merchant_config(cfg)

    now = int(time.time())
    order_b, _ = repo.create_order(
        make_order(
            shop_domain="shop-b.myshopify.com",
            shopify_order_id="9601",
            shopify_order_gid="gid://shopify/Order/9601",
            order_token="tok_9601",
            expected_amount_centavos=50_000,
        )
    )
    att_b = make_attempt(
        attempt_id="att_9601",
        shop_domain="shop-b.myshopify.com",
        shopify_order_id="9601",
        channel=Channel.PAYMENT_LINK,
        requested_amount_centavos=50_000,
        expires_at_epoch=now + 900,
        idempotency_key="9601:att_9601",
    )
    order_b, att_b = repo.reserve_attempt(
        order_b.shop_domain, order_b.shopify_order_id, att_b, order_b.version, NOW_ISO
    )
    att_b = repo.transition_attempt_to_in_flight(
        order_b.shop_domain, order_b.shopify_order_id, att_b.attempt_id, att_b.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order_b.shop_domain,
        order_b.shopify_order_id,
        att_b.attempt_id,
        att_b.version,
        NOW_ISO,
        next_poll_at_epoch=now + 20,
        pey_payment_link_id="pl_shopb_9601",
        pey_payable_id="pl_shopb_9601",
        payment_link_url="https://mock.pey.invalid/pl/pl_shopb_9601",
    )

    shopify_calls: list[str] = []

    def shopify_transport(req: httpx.Request) -> httpx.Response:
        shopify_calls.append(req.headers.get("x-shopify-access-token", ""))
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

    deps = HandlerDependencies(
        settings=settings.model_copy(update={"kms_key_arn": kms_key_id}),
        repo=repo,
        kms_provider=kms,
        pey_transport=httpx.MockTransport(lambda req: httpx.Response(404)),
        shopify_transport=httpx.MockTransport(shopify_transport),
        now_epoch_fn=lambda: now,
    )

    payload = json.dumps(
        {
            "id": "evt_cross_tenant_9601",
            "type": "payment_link.status_updated",
            "data": {
                "paymentLinkId": "pl_shopb_9601",
                "status": "CANCELLED",
                "currency": "MXN",
                "metadata": {"externalMetadata": {"shop_domain": "shop-a.myshopify.com"}},
            },
        }
    ).encode("utf-8")
    headers = sign_pey_webhook(payload, sec_a, msg_id="msg_cross_9601", timestamp_epoch=now)

    resp = pey_webhook_handler(
        {
            "httpMethod": "POST",
            "path": "/webhooks/pey/shop-a.myshopify.com",
            "pathParameters": {"shop_domain": "shop-a.myshopify.com"},
            "headers": headers,
            "isBase64Encoded": False,
            "body": payload.decode("utf-8"),
        },
        None,
        deps=deps,
    )

    assert resp["statusCode"] in {401, 403, 409}
    reloaded_b = repo.get_order("shop-b.myshopify.com", "9601")
    assert reloaded_b is not None
    assert reloaded_b.status == OrderStatus.CODI_ISSUED
    assert shopify_calls == []


def test_pey_and_shopify_webhooks_do_not_leak_tenant_existence_in_401(
    repo: DynamoRepository,
    settings: Settings,
    kms_client: Any,
    kms_key_id: str,
) -> None:
    """Forged 401 webhook responses MUST be identical whether shop_domain is onboarded or not."""
    kms = KmsEnvelopeProvider(kms_client=kms_client, cache_ttl_seconds=300)
    real_shop = "onboarded-shop.myshopify.com"
    ghost_shop = "unregistered-shop.myshopify.com"
    cfg = kms.encrypt_secrets(
        MerchantSecrets(
            shop_domain=real_shop,
            pey_api_key="pey-key-real",
            pey_webhook_secret="whsec_"
            + base64.b64encode(b"real-tenant-pey-webhook-secret32").decode("ascii"),
            shopify_webhook_secret="shopify-secret-real",
            shopify_admin_token="shopify-admin-real",
        ),
        kms_key_id=kms_key_id,
    )
    repo.put_merchant_config(cfg)

    now = int(time.time())
    deps = HandlerDependencies(
        settings=settings.model_copy(update={"kms_key_arn": kms_key_id}),
        repo=repo,
        kms_provider=kms,
        pey_transport=httpx.MockTransport(lambda req: httpx.Response(404)),
        shopify_transport=httpx.MockTransport(lambda req: httpx.Response(200, json={})),
        now_epoch_fn=lambda: now,
    )

    pey_bodies: dict[str, dict[str, Any]] = {}
    shopify_bodies: dict[str, dict[str, Any]] = {}
    for target in (real_shop, ghost_shop):
        raw_pey = json.dumps(
            {
                "type": "codi.qr.payment_received",
                "data": {"metadata": {"externalMetadata": {"shop_domain": target}}},
            }
        )
        r_pey = pey_webhook_handler(
            {
                "httpMethod": "POST",
                "path": "/webhooks/pey",
                "headers": {
                    "webhook-id": "msg_oracle",
                    "webhook-timestamp": str(now),
                    "webhook-signature": "v1,Zm9yZ2Vk",
                },
                "isBase64Encoded": False,
                "body": raw_pey,
            },
            None,
            deps=deps,
        )
        assert r_pey["statusCode"] == 401
        pey_bodies[target] = json.loads(r_pey["body"])

        r_shop = orders_create_handler(
            {
                "httpMethod": "POST",
                "path": "/webhooks/shopify/orders-create",
                "headers": {
                    "x-shopify-hmac-sha256": "Zm9yZ2Vk",
                    "x-shopify-shop-domain": target,
                    "x-shopify-topic": "orders/create",
                    "x-shopify-webhook-id": "wh_oracle",
                },
                "isBase64Encoded": False,
                "body": "{}",
            },
            None,
            deps=deps,
        )
        assert r_shop["statusCode"] == 401
        shopify_bodies[target] = json.loads(r_shop["body"])

    assert pey_bodies[real_shop] == pey_bodies[ghost_shop]
    assert shopify_bodies[real_shop] == shopify_bodies[ghost_shop]


def test_payment_link_empty_transactions_fallback_tx_with_valid_tip_marks_paid(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """Valid tip itemized in fallback GET /transaction/{id} MUST NOT trigger false OVERPAYMENT."""
    cfg = settings.model_copy(
        update={"max_tip_centavos": 20_000, "allow_test_account_null_id": True}
    )
    now = int(time.time())
    order, _ = repo.create_order(
        make_order(
            shopify_order_id="9602",
            shopify_order_gid="gid://shopify/Order/9602",
            order_token="tok_9602",
            expected_amount_centavos=100_000,
        )
    )
    att = make_attempt(
        attempt_id="att_9602",
        shopify_order_id="9602",
        channel=Channel.PAYMENT_LINK,
        requested_amount_centavos=100_000,
        expires_at_epoch=now + 900,
        idempotency_key="9602:att_9602",
    ).model_copy(update={"is_multiple_payments": True, "has_tip": True})
    order, att = repo.reserve_attempt(
        order.shop_domain, order.shopify_order_id, att, order.version, NOW_ISO
    )
    att = repo.transition_attempt_to_in_flight(
        order.shop_domain, order.shopify_order_id, att.attempt_id, att.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        att.version,
        NOW_ISO,
        next_poll_at_epoch=now + 20,
        pey_payment_link_id="pl_9602",
        pey_payable_id="pl_9602",
        payment_link_url="https://mock.pey.invalid/pl/pl_9602",
    )

    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/payment-link/pl_9602":
            return httpx.Response(
                200,
                json={
                    "id": "pl_9602",
                    "status": "PAID",
                    "amount": 1000.00,
                    "paidAmount": 1150.00,
                    "currency": "MXN",
                    "isMultiplePayments": True,
                    "hasTip": True,
                    "transactions": [],
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": order.shop_domain,
                            "shopify_order_id": "9602",
                            "connector_attempt_ref": "att_9602",
                        }
                    },
                },
            )
        if req.url.path == "/transaction/tx_9602":
            return httpx.Response(
                200,
                json={
                    "id": "tx_9602",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_PAYMENT_LINK",
                    "payableId": "pl_9602",
                    "currency": "MXN",
                    "amount": 1150.00,
                    "tipAmount": 150.00,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": order.shop_domain,
                            "shopify_order_id": "9602",
                            "connector_attempt_ref": "att_9602",
                        }
                    },
                },
            )
        return httpx.Response(404)

    svc = ReconciliationService(
        repo=repo,
        pey_client=PeyCoDiClient(
            base_url=cfg.pey_base_url,
            api_key=synthetic_secrets["pey_api_key"],
            transport=httpx.MockTransport(pey_handler),
        ),
        shopify_client=ShopifyAdminGraphQLClient(
            admin_token=synthetic_secrets["shopify_admin_token"],
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={
                        "data": {
                            "orderMarkAsPaid": {
                                "order": {
                                    "id": "gid://shopify/Order/9602",
                                    "displayFinancialStatus": "PAID",
                                },
                                "userErrors": [],
                            }
                        }
                    },
                )
            ),
        ),
        settings=cfg,
        now_epoch_fn=lambda: now,
    )

    raw = json.dumps(
        {
            "id": "evt_9602",
            "type": "payment_link.status_updated",
            "data": {
                "paymentLinkId": "pl_9602",
                "status": "PAID",
                "transactionId": "tx_9602",
                "amount": 1150.00,
                "tipAmount": 150.00,
                "currency": "MXN",
            },
        }
    ).encode("utf-8")
    headers = sign_pey_webhook(
        raw, synthetic_secrets["pey_webhook_secret"], msg_id="msg_9602", timestamp_epoch=now
    )
    res = svc.process_pey_webhook(
        raw_body=raw, headers=headers, pey_webhook_secret=synthetic_secrets["pey_webhook_secret"]
    )
    assert res["order_status"] == OrderStatus.PAID.value
    assert res["shopify_marked_paid"] is True
    reloaded = repo.get_order(order.shop_domain, "9602")
    assert reloaded is not None
    assert reloaded.paid_amount_centavos == 100_000
    assert reloaded.payments[0].tip_amount_centavos == 15_000


def test_sweep_bulk_transactions_resolves_api_payment_link_and_breaks_looping_next_token(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    """Bulk sweep MUST resolve API_PAYMENT_LINK via payableId and halt on duplicate nextToken."""
    cfg = settings.model_copy(update={"allow_test_account_null_id": True})
    now = int(time.time())
    order, _ = repo.create_order(
        make_order(
            shopify_order_id="9603",
            shopify_order_gid="gid://shopify/Order/9603",
            order_token="tok_9603",
            expected_amount_centavos=50_000,
        )
    )
    att = make_attempt(
        attempt_id="att_9603",
        shopify_order_id="9603",
        channel=Channel.PAYMENT_LINK,
        requested_amount_centavos=50_000,
        expires_at_epoch=now + 900,
        idempotency_key="9603:att_9603",
    ).model_copy(update={"is_multiple_payments": True})
    order, att = repo.reserve_attempt(
        order.shop_domain, order.shopify_order_id, att, order.version, NOW_ISO
    )
    att = repo.transition_attempt_to_in_flight(
        order.shop_domain, order.shopify_order_id, att.attempt_id, att.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order.shop_domain,
        order.shopify_order_id,
        att.attempt_id,
        att.version,
        NOW_ISO,
        next_poll_at_epoch=now + 20,
        pey_payment_link_id="pl_9603",
        pey_payable_id="pl_9603",
        payment_link_url="https://mock.pey.invalid/pl/pl_9603",
    )

    def pey_handler(req: httpx.Request) -> httpx.Response:
        del req
        return httpx.Response(
            200,
            json={
                "transactions": [
                    {
                        "id": "tx_bulk_pl_9603",
                        "status": "PAID",
                        "paymentMethod": "CODI",
                        "payableType": "API_PAYMENT_LINK",
                        "payableId": "pl_9603",
                        "currency": "MXN",
                        "amount": 500.00,
                        "metadata": {"externalMetadata": {}},
                    }
                ],
                "nextToken": "LOOP_CURSOR_1",
            },
        )

    svc = ReconciliationService(
        repo=repo,
        pey_client=PeyCoDiClient(
            base_url=cfg.pey_base_url,
            api_key=synthetic_secrets["pey_api_key"],
            transport=httpx.MockTransport(pey_handler),
        ),
        shopify_client=ShopifyAdminGraphQLClient(
            admin_token=synthetic_secrets["shopify_admin_token"],
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={
                        "data": {
                            "orderMarkAsPaid": {
                                "order": {
                                    "id": "gid://shopify/Order/9603",
                                    "displayFinancialStatus": "PAID",
                                },
                                "userErrors": [],
                            }
                        }
                    },
                )
            ),
        ),
        settings=cfg,
        now_epoch_fn=lambda: now,
    )

    summary = svc.sweep_bulk_transactions(max_pages=5, page_size=80)
    assert summary["applied"] == 1
    assert summary["unmatched"] == 0
    assert summary["pages"] <= 2
    reloaded = repo.get_order(order.shop_domain, "9603")
    assert reloaded is not None
    assert reloaded.status == OrderStatus.PAID
    assert reloaded.shopify_marked_paid is True


def test_reconcile_worker_bulk_sweep_requires_shop_domain_and_rejects_bool_ints_with_422(
    repo: DynamoRepository,
    settings: Settings,
    kms_client: Any,
    kms_key_id: str,
) -> None:
    """HTTP bulk_sweep without shop_domain in KMS mode or with bool params MUST return 422, not 500."""
    kms = KmsEnvelopeProvider(kms_client=kms_client, cache_ttl_seconds=300)
    deps = HandlerDependencies(
        settings=settings.model_copy(update={"kms_key_arn": kms_key_id}),
        repo=repo,
        kms_provider=kms,
        pey_transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"transactions": []})),
        shopify_transport=httpx.MockTransport(lambda req: httpx.Response(200, json={})),
        now_epoch_fn=lambda: NOW_EPOCH,
    )

    def _http_reconcile(payload: dict[str, Any]) -> dict[str, Any]:
        return reconcile_worker_handler(
            {
                "httpMethod": "POST",
                "path": "/reconcile/run",
                "headers": {"Content-Type": "application/json"},
                "isBase64Encoded": False,
                "body": json.dumps(payload),
            },
            None,
            deps=deps,
        )

    missing_shop = _http_reconcile({"mode": "bulk_sweep"})
    assert missing_shop["statusCode"] == 422

    bool_max_pages = _http_reconcile(
        {"mode": "bulk_sweep", "shop_domain": "shop-a.myshopify.com", "max_pages": True}
    )
    assert bool_max_pages["statusCode"] == 422

    bool_page_size = _http_reconcile(
        {"mode": "bulk_sweep", "shop_domain": "shop-a.myshopify.com", "page_size": False}
    )
    assert bool_page_size["statusCode"] == 422

    bool_limit = _http_reconcile({"limit": True})
    assert bool_limit["statusCode"] == 422


def test_sweep_bulk_transactions_isolates_cross_tenant_orders_and_bank_rules(
    repo: DynamoRepository,
    settings: Settings,
    kms_client: Any,
    kms_key_id: str,
) -> None:
    """sweep_bulk_transactions(shop_domain=A) MUST NOT mutate Shop B or leak A's allow_test_account_null_id."""
    kms = KmsEnvelopeProvider(kms_client=kms_client, cache_ttl_seconds=300)
    sec_a = "whsec_" + base64.b64encode(b"bulk-tenant-a-webhook-secret-32!").decode("ascii")
    sec_b = "whsec_" + base64.b64encode(b"bulk-tenant-b-webhook-secret-32!").decode("ascii")

    repo.put_merchant_config(
        kms.encrypt_secrets(
            MerchantSecrets(
                shop_domain="shop-a.myshopify.com",
                pey_api_key="pey-key-shop-a",
                pey_webhook_secret=sec_a,
                shopify_webhook_secret="sh-wh-a",
                shopify_admin_token="sh-tok-a",
                pey_bank_account_id="acct_shop_a",
                allow_test_account_null_id=True,
            ),
            kms_key_id=kms_key_id,
        )
    )
    repo.put_merchant_config(
        kms.encrypt_secrets(
            MerchantSecrets(
                shop_domain="shop-b.myshopify.com",
                pey_api_key="pey-key-shop-b",
                pey_webhook_secret=sec_b,
                shopify_webhook_secret="sh-wh-b",
                shopify_admin_token="sh-tok-b",
                pey_bank_account_id="acct_shop_b",
                allow_test_account_null_id=False,
            ),
            kms_key_id=kms_key_id,
        )
    )

    now = int(time.time())
    order_b, _ = repo.create_order(
        make_order(
            shop_domain="shop-b.myshopify.com",
            shopify_order_id="9604",
            shopify_order_gid="gid://shopify/Order/9604",
            order_token="tok_9604",
            expected_amount_centavos=40_000,
        )
    )
    att_b = make_attempt(
        attempt_id="att_9604",
        shop_domain="shop-b.myshopify.com",
        shopify_order_id="9604",
        channel=Channel.QR,
        requested_amount_centavos=40_000,
        expires_at_epoch=now + 900,
        idempotency_key="9604:att_9604",
    )
    order_b, att_b = repo.reserve_attempt(
        order_b.shop_domain, order_b.shopify_order_id, att_b, order_b.version, NOW_ISO
    )
    att_b = repo.transition_attempt_to_in_flight(
        order_b.shop_domain, order_b.shopify_order_id, att_b.attempt_id, att_b.version, NOW_ISO
    )
    repo.transition_attempt_to_awaiting_payment(
        order_b.shop_domain,
        order_b.shopify_order_id,
        att_b.attempt_id,
        att_b.version,
        NOW_ISO,
        next_poll_at_epoch=now + 20,
        pey_qr_id="qr_shopb_9604",
        pey_payable_id="qr_shopb_9604",
    )

    def pey_handler(req: httpx.Request) -> httpx.Response:
        del req
        return httpx.Response(
            200,
            json={
                "transactions": [
                    {
                        "id": "tx_cross_shopb_9604",
                        "status": "PAID",
                        "paymentMethod": "CODI",
                        "payableType": "API_CODI_QR",
                        "payableId": "qr_shopb_9604",
                        "currency": "MXN",
                        "amount": 400.00,
                        "bankAccountId": None,
                        "metadata": {
                            "externalMetadata": {
                                "shop_domain": "shop-b.myshopify.com",
                                "shopify_order_id": "9604",
                                "connector_attempt_ref": "att_9604",
                            }
                        },
                    }
                ],
                "nextToken": None,
            },
        )

    deps = HandlerDependencies(
        settings=settings.model_copy(update={"kms_key_arn": kms_key_id}),
        repo=repo,
        kms_provider=kms,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(lambda req: httpx.Response(200, json={})),
        now_epoch_fn=lambda: now,
    )
    svc = deps.get_reconciliation_service()

    summary = svc.sweep_bulk_transactions(shop_domain="shop-a.myshopify.com")
    assert summary["applied"] == 0
    assert summary["errors"] == 1

    reloaded_b = repo.get_order("shop-b.myshopify.com", "9604")
    assert reloaded_b is not None
    assert reloaded_b.status == OrderStatus.CODI_ISSUED
    assert reloaded_b.paid_amount_centavos == 0
