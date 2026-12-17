"""Offline moto tests for KMS envelope encryption, 5-min TTL cache, multitenant routing, and EventBridge Scheduler."""

from __future__ import annotations

import base64
import json
import time
from typing import Any

import httpx
import pytest
from botocore.exceptions import ClientError

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import StateConflictError
from shopify_codi.domain.models import (
    AttemptStatus,
    MerchantSecrets,
    OrderStatus,
    make_merchant_config_pk,
)
from shopify_codi.handlers.api_handlers import (
    HandlerDependencies,
    checkout_session_handler,
    orders_create_handler,
    pey_webhook_handler,
    reconcile_worker_handler,
)
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.services.checkout_service import CheckoutService
from shopify_codi.services.reconciliation_service import ReconciliationService
from shopify_codi.services.scheduler_client import EventBridgeSchedulerClient
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository
from shopify_codi.storage.kms_envelope import KmsEnvelopeProvider
from tests.conftest import TEST_REGION, make_order, sign_shopify_session_token
from tests.test_pey_reconciliation import sign_pey_webhook
from tests.test_shopify_integration import sign_shopify_hmac


class _SpyKmsClient:
    """Wrapper around moto KMS client that counts decrypt and generate_data_key calls."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.generate_calls = 0
        self.decrypt_calls = 0

    def generate_data_key(self, **kwargs: Any) -> Any:
        self.generate_calls += 1
        return self._inner.generate_data_key(**kwargs)

    def decrypt(self, **kwargs: Any) -> Any:
        self.decrypt_calls += 1
        return self._inner.decrypt(**kwargs)


def test_kms_envelope_roundtrip_ddb_storage_5min_cache_and_tamper_rejection(
    repo: DynamoRepository,
    kms_client: Any,
    kms_key_id: str,
    synthetic_secrets: dict[str, str],
) -> None:
    spy_kms = _SpyKmsClient(kms_client)
    now_holder = {"epoch": 1797206400.0}
    provider = KmsEnvelopeProvider(
        kms_client=spy_kms,
        cache_ttl_seconds=300,
        now_epoch_fn=lambda: now_holder["epoch"],
    )

    secrets = MerchantSecrets(
        shop_domain="tienda-alfa.myshopify.com",
        pey_api_key=synthetic_secrets["pey_api_key"],
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        shopify_admin_token=synthetic_secrets["shopify_admin_token"],
        pey_bank_account_id="acct_alfa_01",
        receipt_webhook_url="https://mock.pey.invalid/receipts",
        spei_clabe="012180001234567890",
    )

    encrypted = provider.encrypt_secrets(secrets, kms_key_id=kms_key_id, config_version=1)
    assert encrypted.pk == make_merchant_config_pk("tienda-alfa.myshopify.com")
    assert encrypted.sk == "SECRETS"
    assert spy_kms.generate_calls == 1
    assert synthetic_secrets["pey_api_key"] not in encrypted.ciphertext_b64

    repo.put_merchant_config(encrypted)
    loaded_cfg = repo.get_merchant_config("tienda-alfa.myshopify.com")
    assert loaded_cfg is not None

    # 1st decrypt calls KMS once.
    dec1 = provider.decrypt_secrets(loaded_cfg)
    assert dec1 == secrets
    assert spy_kms.decrypt_calls == 1

    # 2nd decrypt at +120s (< 300s) makes ZERO KMS calls.
    now_holder["epoch"] += 120.0
    dec2 = provider.get_merchant_secrets_cached(repo, "tienda-alfa.myshopify.com")
    assert dec2 == secrets
    assert spy_kms.decrypt_calls == 1

    # After 300s TTL expires (+300s total), cache misses and re-fetches from KMS once.
    now_holder["epoch"] += 180.0
    dec3 = provider.decrypt_secrets(loaded_cfg)
    assert dec3 == secrets
    assert spy_kms.decrypt_calls == 2

    # Tampered ciphertext -> AES-GCM InvalidTag -> StateConflictError.
    provider.invalidate()
    raw_ct = bytearray(base64.b64decode(loaded_cfg.ciphertext_b64))
    raw_ct[0] ^= 0xFF
    tampered_ct = loaded_cfg.model_copy(
        update={"ciphertext_b64": base64.b64encode(bytes(raw_ct)).decode("ascii")}
    )
    with pytest.raises(StateConflictError):
        provider.decrypt_secrets(tampered_ct)

    # Wrong shop_domain AAD / EncryptionContext -> StateConflictError.
    wrong_shop = loaded_cfg.model_copy(update={"shop_domain": "evil-shop.myshopify.com"})
    with pytest.raises(StateConflictError):
        provider.decrypt_secrets(wrong_shop)


def test_multitenant_handler_routing_for_shopify_checkout_pey_webhook_and_reconcile(
    repo: DynamoRepository,
    settings: Settings,
    kms_client: Any,
    kms_key_id: str,
    synthetic_secrets: dict[str, str],
) -> None:
    provider = KmsEnvelopeProvider(kms_client=kms_client, cache_ttl_seconds=300)
    tenant_shop = "cafe-norte.myshopify.com"
    tenant_pey_whsec = "whsec_" + base64.b64encode(b"tenant-cafe-norte-pey-whsec-32b!").decode(
        "ascii"
    )
    tenant_secrets = MerchantSecrets(
        shop_domain=tenant_shop,
        pey_api_key="pey-key-cafe-norte",
        pey_webhook_secret=tenant_pey_whsec,
        shopify_webhook_secret="shopify-whsec-cafe-norte",
        shopify_admin_token="shopify-admin-cafe-norte",
        shopify_app_client_id="client-id-cafe-norte",
        shopify_app_client_secret="client-secret-cafe-norte",
        pey_bank_account_id="acct_cafe_norte",
        spei_clabe="012180009876543210",
    )

    now_epoch = int(time.time())
    captured_pey_headers: list[str] = []
    captured_shopify_tokens: list[str] = []

    def pey_transport(req: httpx.Request) -> httpx.Response:
        captured_pey_headers.append(req.headers.get("x-api-key", ""))
        if req.method == "POST" and req.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_mt_01", "qrString": "CODI_MT_QR_01"})
        if req.method == "GET" and req.url.path == "/transaction/tx_mt_01":
            return httpx.Response(
                200,
                json={
                    "id": "tx_mt_01",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_mt_01",
                    "currency": "MXN",
                    "amount": 450.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": tenant_shop,
                            "shopify_order_id": "6101",
                        }
                    },
                },
            )
        return httpx.Response(404)

    def shopify_transport(req: httpx.Request) -> httpx.Response:
        captured_shopify_tokens.append(req.headers.get("x-shopify-access-token", ""))
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/6101",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    mt_settings = settings.model_copy(update={"kms_key_arn": kms_key_id})
    deps = HandlerDependencies(
        settings=mt_settings,
        repo=repo,
        kms_provider=provider,
        pey_transport=httpx.MockTransport(pey_transport),
        shopify_transport=httpx.MockTransport(shopify_transport),
        now_epoch_fn=lambda: now_epoch,
    )

    order_payload = json.dumps(
        {
            "id": 6101,
            "name": "#6101",
            "currency": "MXN",
            "financial_status": "pending",
            "total_price": "450.00",
            "token": "tok_mt_6101",
        }
    ).encode("utf-8")

    # 1. Missing tenant config -> orders_create_handler returns 401 before writing order.
    unconfigured_resp = orders_create_handler(
        {
            "httpMethod": "POST",
            "path": "/webhooks/shopify/orders-create",
            "headers": {
                "x-shopify-hmac-sha256": sign_shopify_hmac(
                    order_payload, tenant_secrets.shopify_webhook_secret
                ),
                "x-shopify-shop-domain": tenant_shop,
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_mt_unconf",
            },
            "isBase64Encoded": False,
            "body": order_payload.decode("utf-8"),
        },
        None,
        deps=deps,
    )
    assert unconfigured_resp["statusCode"] == 401
    assert repo.get_order(tenant_shop, "6101") is None

    # 2. Provision encrypted tenant config in DDB and retry -> 200.
    repo.put_merchant_config(provider.encrypt_secrets(tenant_secrets, kms_key_id=kms_key_id))
    ok_resp = orders_create_handler(
        {
            "httpMethod": "POST",
            "path": "/webhooks/shopify/orders-create",
            "headers": {
                "x-shopify-hmac-sha256": sign_shopify_hmac(
                    order_payload, tenant_secrets.shopify_webhook_secret
                ),
                "x-shopify-shop-domain": tenant_shop,
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_mt_ok",
            },
            "isBase64Encoded": False,
            "body": order_payload.decode("utf-8"),
        },
        None,
        deps=deps,
    )
    assert ok_resp["statusCode"] == 200

    # 3. Lookup via GET /checkout/session/by-order/{shopify_order_id}?shop_domain=...
    # Unauthenticated lookup is rejected with 401.
    unauth_by_order_resp = checkout_session_handler(
        {
            "requestContext": {"http": {"method": "GET", "path": "/checkout/session/by-order/6101"}},
            "rawPath": "/checkout/session/by-order/6101",
            "pathParameters": {"shopify_order_id": "6101"},
            "queryStringParameters": {"shop_domain": tenant_shop},
            "headers": {},
        },
        None,
        deps=deps,
    )
    assert unauth_by_order_resp["statusCode"] == 401
    assert "order_token" not in json.loads(unauth_by_order_resp["body"])

    mt_session_jwt = sign_shopify_session_token(
        client_secret=tenant_secrets.shopify_app_client_secret,
        client_id=tenant_secrets.shopify_app_client_id,
        shop_domain=tenant_shop,
        sub="gid://shopify/Order/6101",
        exp=now_epoch + 60,
        nbf=now_epoch,
    )
    by_order_resp = checkout_session_handler(
        {
            "requestContext": {"http": {"method": "GET", "path": "/checkout/session/by-order/6101"}},
            "rawPath": "/checkout/session/by-order/6101",
            "pathParameters": {"shopify_order_id": "6101"},
            "queryStringParameters": {"shop_domain": tenant_shop},
            "headers": {"Authorization": f"Bearer {mt_session_jwt}"},
        },
        None,
        deps=deps,
    )
    assert by_order_resp["statusCode"] == 200
    assert json.loads(by_order_resp["body"])["order_token"] == "tok_mt_6101"

    # 4. Issue CoDi QR using tenant-decrypted pey_api_key.
    issue_resp = checkout_session_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": "/checkout/session/tok_mt_6101/issue"}},
            "rawPath": "/checkout/session/tok_mt_6101/issue",
            "pathParameters": {"order_token": "tok_mt_6101"},
            "headers": {"Content-Type": "application/json"},
            "isBase64Encoded": False,
            "body": json.dumps({"channel_override": "QR"}),
        },
        None,
        deps=deps,
    )
    assert issue_resp["statusCode"] == 201
    assert captured_pey_headers[-1] == "pey-key-cafe-norte"

    # 5. Pey webhook via /webhooks/pey/{shop_domain} resolves tenant secret, verifies, and syncs Shopify.
    hook_body = json.dumps(
        {
            "id": "evt_mt_01",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_mt_01",
                "transactionId": "tx_mt_01",
                "amount": 450.0,
                "currency": "MXN",
                "bankAccountId": "acct_cafe_norte",
            },
        }
    ).encode("utf-8")
    hook_headers = sign_pey_webhook(
        hook_body, tenant_pey_whsec, msg_id="msg_mt_01", timestamp_epoch=now_epoch
    )
    hook_resp = pey_webhook_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": f"/webhooks/pey/{tenant_shop}"}},
            "rawPath": f"/webhooks/pey/{tenant_shop}",
            "pathParameters": {"shop_domain": tenant_shop},
            "headers": hook_headers,
            "isBase64Encoded": False,
            "body": hook_body.decode("utf-8"),
        },
        None,
        deps=deps,
    )
    assert hook_resp["statusCode"] == 200
    assert json.loads(hook_resp["body"])["shopify_marked_paid"] is True
    assert captured_shopify_tokens[-1] == "shopify-admin-cafe-norte"

    # 6. Pre-verify GSI1 resolution without shop_domain path param also works for reconcile & webhook.
    reconcile_summary = reconcile_worker_handler({"limit": 10}, None, deps=deps)
    assert reconcile_summary["synced_orders"] == 0


def test_eventbridge_scheduler_on_demand_create_early_cancel_and_targeted_reconcile(
    repo: DynamoRepository,
    settings: Settings,
    scheduler_boto_client: Any,
    synthetic_secrets: dict[str, str],
) -> None:
    group_name = "ShopifyCodiReconcileGroup-Test"
    target_arn = f"arn:aws:lambda:{TEST_REGION}:111122223333:function:ReconciliationWorker"
    role_arn = "arn:aws:iam::111122223333:role/SchedulerInvokeRole"

    sched = EventBridgeSchedulerClient(
        group_name=group_name,
        target_lambda_arn=target_arn,
        role_arn=role_arn,
        scheduler_client=scheduler_boto_client,
    )

    now_epoch = int(time.time())
    issued_ref = {"attempt_id": ""}

    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/codi/qr":
            body = json.loads(req.content.decode("utf-8"))
            issued_ref["attempt_id"] = body["metadata"]["connector_attempt_ref"]
            return httpx.Response(201, json={"id": "qr_sched_1", "qrString": "CODI_SCHED_1"})
        if req.method == "GET" and req.url.path == "/transaction/tx_sched_1":
            return httpx.Response(
                200,
                json={
                    "id": "tx_sched_1",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_sched_1",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "5101",
                            "connector_attempt_ref": issued_ref["attempt_id"],
                        }
                    },
                },
            )
        if req.method == "GET" and req.url.path == "/transaction/codi/qr/qr_sched_1":
            return httpx.Response(404)
        return httpx.Response(404)

    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        bank_account_id=settings.effective_bank_account_id,
        transport=httpx.MockTransport(pey_handler),
    )
    shopify_client = ShopifyAdminGraphQLClient(
        admin_token=synthetic_secrets["shopify_admin_token"],
        api_version=settings.shopify_api_version,
        transport=httpx.MockTransport(
            lambda r: httpx.Response(
                200,
                json={
                    "data": {
                        "orderMarkAsPaid": {
                            "order": {
                                "id": "gid://shopify/Order/5101",
                                "displayFinancialStatus": "PAID",
                            },
                            "userErrors": [],
                        }
                    }
                },
            )
        ),
    )

    repo.create_order(make_order(shopify_order_id="5101", order_token="tok_sched_5101"))

    checkout_svc = CheckoutService(
        repo=repo,
        pey_client=pey_client,
        settings=settings,
        scheduler_client=sched,
        now_epoch_fn=lambda: now_epoch,
    )
    issued = checkout_svc.issue_codi_attempt(
        order_token="tok_sched_5101",
        channel_override="QR",
    )
    attempt_id = issued["attempt"]["attempt_id"]
    att_loaded = repo.get_attempt("tienda-demo.myshopify.com", "5101", attempt_id)
    assert att_loaded is not None
    assert att_loaded.reconcile_schedule_name == f"codi-rec-{attempt_id}-0"

    # Verify one-time at(...) schedule exists in moto EventBridge Scheduler.
    created_sched = scheduler_boto_client.get_schedule(
        Name=att_loaded.reconcile_schedule_name,
        GroupName=group_name,
    )
    assert created_sched["ScheduleExpression"].startswith("at(")
    assert created_sched["ActionAfterCompletion"] == "DELETE"
    assert created_sched["FlexibleTimeWindow"] == {"Mode": "OFF"}
    sched_input = json.loads(created_sched["Target"]["Input"])
    assert sched_input["mode"] == "attempt_reconcile"
    assert sched_input["attempt_id"] == attempt_id

    # Execute targeted attempt_reconcile payload before payment arrives -> reschedules next poll.
    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=pey_client,
        shopify_client=shopify_client,
        scheduler_client=sched,
        now_epoch_fn=lambda: now_epoch + 25,
    )
    targeted_summary = reconcile_worker_handler(sched_input, None, deps=deps)
    assert targeted_summary["polled_attempts"] == 1
    assert targeted_summary["rescheduled_attempts"] == 1

    # Webhook settles attempt early -> deletes pending schedule idempotently.
    reconcile_svc = ReconciliationService(
        repo=repo,
        pey_client=pey_client,
        shopify_client=shopify_client,
        settings=settings,
        scheduler_client=sched,
        now_epoch_fn=lambda: now_epoch + 30,
    )
    hook_raw = json.dumps(
        {
            "id": "evt_sched_1",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_sched_1",
                "transactionId": "tx_sched_1",
                "amount": 350.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "externalMetadata": {
                    "shop_domain": "tienda-demo.myshopify.com",
                    "shopify_order_id": "5101",
                    "connector_attempt_ref": attempt_id,
                },
            },
        }
    ).encode("utf-8")
    hook_headers = sign_pey_webhook(
        hook_raw,
        synthetic_secrets["pey_webhook_secret"],
        msg_id="msg_sched_1",
        timestamp_epoch=now_epoch + 30,
    )
    wh_res = reconcile_svc.process_pey_webhook(
        raw_body=hook_raw,
        headers=hook_headers,
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
    )
    assert wh_res["order_status"] == OrderStatus.PAID.value
    att_after = repo.get_attempt("tienda-demo.myshopify.com", "5101", attempt_id)
    assert att_after is not None
    assert att_after.status == AttemptStatus.PAID

    # Both initial schedule and rescheduled schedule should be idempotently cancellable;
    # the active schedule name recorded on the attempt must now be deleted.
    assert att_after.reconcile_schedule_name is not None
    with pytest.raises(ClientError) as exc_info:
        scheduler_boto_client.get_schedule(
            Name=att_after.reconcile_schedule_name,
            GroupName=group_name,
        )
    assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"

    # Calling cancel_schedule again is idempotent (no exception).
    sched.cancel_schedule(att_after.reconcile_schedule_name)
