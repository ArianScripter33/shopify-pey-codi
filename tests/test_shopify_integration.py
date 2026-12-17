"""Offline integration tests for Shopify webhooks, DraftOrder completion, GraphQL sync, and checkout endpoints."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from pathlib import Path
from typing import Any, Literal

import boto3
import httpx
import pytest

from shopify_codi.config import Settings
from shopify_codi.domain.models import Channel, OrderStatus, make_order_pk
from shopify_codi.domain.policy_interface import ChannelContext, ChannelDecision
from shopify_codi.handlers.api_handlers import (
    HandlerDependencies,
    checkout_session_handler,
    orders_create_handler,
    pey_webhook_handler,
    reconcile_worker_handler,
)
from shopify_codi.optimizer.channel_bandit import ContextualChannelBandit
from shopify_codi.optimizer.policy import AdaptiveCodiPolicy
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.services.checkout_service import CheckoutService
from shopify_codi.services.receipt_notifier import HttpWebhookReceiptNotifier
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository
from tests.conftest import make_attempt, make_order, sign_shopify_session_token
from tests.test_pey_reconciliation import sign_pey_webhook


def sign_shopify_hmac(raw_body: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def _apigw_event(
    *,
    method: str,
    path: str,
    body: bytes | str | None = None,
    headers: dict[str, str] | None = None,
    is_base64: bool = False,
    path_params: dict[str, str] | None = None,
) -> dict[str, Any]:
    encoded_body: str | None
    if body is None:
        encoded_body = None
    elif isinstance(body, bytes):
        encoded_body = base64.b64encode(body).decode("ascii") if is_base64 else body.decode("utf-8")
    else:
        encoded_body = (
            base64.b64encode(body.encode("utf-8")).decode("ascii") if is_base64 else body
        )
    return {
        "httpMethod": method,
        "path": path,
        "headers": headers or {},
        "isBase64Encoded": is_base64,
        "pathParameters": path_params,
        "body": encoded_body,
    }


def _make_deps(
    *,
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    pey_transport: httpx.BaseTransport | None = None,
    shopify_transport: httpx.BaseTransport | None = None,
    now_epoch: int | None = None,
) -> HandlerDependencies:
    resolved_epoch = int(time.time()) if now_epoch is None else now_epoch
    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        bank_account_id=settings.effective_bank_account_id,
        transport=pey_transport,
    )
    shopify_client = ShopifyAdminGraphQLClient(
        admin_token=synthetic_secrets["shopify_admin_token"],
        api_version=settings.shopify_api_version,
        transport=shopify_transport,
    )
    return HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=pey_client,
        shopify_client=shopify_client,
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
        shopify_app_client_id=synthetic_secrets["shopify_app_client_id"],
        shopify_app_client_secret=synthetic_secrets["shopify_app_client_secret"],
        now_epoch_fn=lambda: resolved_epoch,
    )


def test_shopify_webhook_base64_case_insensitive_headers_and_invalid_hmac_401(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    deps = _make_deps(repo=repo, settings=settings, synthetic_secrets=synthetic_secrets)
    payload = {
        "id": 7001,
        "name": "#7001",
        "currency": "MXN",
        "financial_status": "pending",
        "total_price": "350.00",
        "token": "tok_7001",
    }
    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    # Missing HMAC -> 401
    missing_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=raw_bytes,
            is_base64=True,
            headers={
                "X-Shopify-Shop-Domain": "Demo-Shop.myshopify.com",
                "X-Shopify-Topic": "orders/create",
                "X-Shopify-Webhook-Id": "wh_7001_missing",
            },
        ),
        None,
        deps=deps,
    )
    assert missing_resp["statusCode"] == 401

    # Invalid HMAC -> 401
    bad_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=raw_bytes,
            is_base64=True,
            headers={
                "x-shopify-hmac-sha256": "bm90LXZhbGlkLWhtYWM=",
                "X-Shopify-Shop-Domain": "Demo-Shop.myshopify.com",
                "X-Shopify-Topic": "orders/create",
                "X-Shopify-Webhook-Id": "wh_7001_bad",
            },
        ),
        None,
        deps=deps,
    )
    assert bad_resp["statusCode"] == 401
    assert repo.get_order("demo-shop.myshopify.com", "7001") is None

    # Valid HMAC over base64-decoded raw bytes with mixed-case headers -> 200
    valid_hmac = sign_shopify_hmac(raw_bytes, synthetic_secrets["shopify_webhook_secret"])
    ok_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=raw_bytes,
            is_base64=True,
            headers={
                "X-SHOPIFY-HMAC-SHA256": valid_hmac,
                "x-Shopify-Shop-Domain": "Demo-Shop.myshopify.com",
                "X-Shopify-Topic": "orders/create",
                "X-Shopify-Webhook-Id": "wh_7001_ok",
            },
        ),
        None,
        deps=deps,
    )
    assert ok_resp["statusCode"] == 200
    stored = repo.get_order("demo-shop.myshopify.com", "7001")
    assert stored is not None
    assert stored.expected_amount_centavos == 35000


def test_orders_create_partially_paid_balance_and_non_mxn_rejection(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    deps = _make_deps(repo=repo, settings=settings, synthetic_secrets=synthetic_secrets)
    secret = synthetic_secrets["shopify_webhook_secret"]

    # Non-MXN order rejected with 422.
    usd_raw = json.dumps(
        {
            "id": 7002,
            "currency": "USD",
            "financial_status": "pending",
            "total_price": "100.00",
        }
    ).encode("utf-8")
    usd_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=usd_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(usd_raw, secret),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_usd",
            },
        ),
        None,
        deps=deps,
    )
    assert usd_resp["statusCode"] == 422

    # partially_paid using total_outstanding directly.
    outstanding_raw = json.dumps(
        {
            "id": 7003,
            "currency": "MXN",
            "financial_status": "partially_paid",
            "total_price": "500.00",
            "total_outstanding": "175.50",
            "token": "tok_7003",
        }
    ).encode("utf-8")
    resp_out = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=outstanding_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(outstanding_raw, secret),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_7003",
            },
        ),
        None,
        deps=deps,
    )
    assert resp_out["statusCode"] == 200
    assert repo.get_order("tienda.myshopify.com", "7003").expected_amount_centavos == 17550  # type: ignore[union-attr]

    # partially_paid without total_outstanding computes current_total_price - already_paid.
    tx_partial_raw = json.dumps(
        {
            "id": 7004,
            "currency": "MXN",
            "financial_status": "partially_paid",
            "current_total_price": "600.00",
            "transactions": [
                {"kind": "sale", "status": "success", "amount": "250.00"},
                {"kind": "capture", "status": "failure", "amount": "100.00"},
            ],
            "token": "tok_7004",
        }
    ).encode("utf-8")
    resp_tx = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=tx_partial_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(tx_partial_raw, secret),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_7004",
            },
        ),
        None,
        deps=deps,
    )
    assert resp_tx["statusCode"] == 200
    assert repo.get_order("tienda.myshopify.com", "7004").expected_amount_centavos == 35000  # type: ignore[union-attr]


def test_draft_order_complete_runs_before_order_mark_as_paid(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    graphql_calls: list[dict[str, Any]] = []

    def pey_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_draft_1", "qrString": "CODI_DRAFT_QR"})
        if request.method == "GET" and request.url.path == "/transaction/tx_draft_1":
            return httpx.Response(
                200,
                json={
                    "id": "tx_draft_1",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_draft_1",
                    "currency": "MXN",
                    "amount": 400.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda.myshopify.com",
                            "shopify_order_id": "draft_8801",
                        }
                    },
                },
            )
        return httpx.Response(404)

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        graphql_calls.append(body)
        if "draftOrderComplete" in body["query"]:
            assert body["variables"]["id"] == "gid://shopify/DraftOrder/8801"
            return httpx.Response(
                200,
                json={
                    "data": {
                        "draftOrderComplete": {
                            "draftOrder": {
                                "id": "gid://shopify/DraftOrder/8801",
                                "order": {"id": "gid://shopify/Order/998801"},
                            },
                            "userErrors": [],
                        }
                    }
                },
            )
        if "orderMarkAsPaid" in body["query"]:
            input_id = body["variables"]["input"]["id"]
            assert input_id == "gid://shopify/Order/998801"
            assert not input_id.startswith("gid://shopify/DraftOrder/")
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderMarkAsPaid": {
                            "order": {
                                "id": "gid://shopify/Order/998801",
                                "displayFinancialStatus": "PAID",
                            },
                            "userErrors": [],
                        }
                    }
                },
            )
        return httpx.Response(400)

    current_epoch = int(time.time())
    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=current_epoch,
    )

    draft_raw = json.dumps(
        {
            "id": 8801,
            "name": "#D8801",
            "currency": "MXN",
            "total_price": "400.00",
            "token": "dtok_8801",
        }
    ).encode("utf-8")
    draft_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/draft-orders-create",
            body=draft_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(
                    draft_raw, synthetic_secrets["shopify_webhook_secret"]
                ),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "draft_orders/create",
                "x-shopify-webhook-id": "wh_draft_8801",
            },
        ),
        None,
        deps=deps,
    )
    assert draft_resp["statusCode"] == 200

    issue_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/dtok_8801/issue",
            body=json.dumps({"channel_override": "QR"}),
            path_params={"order_token": "dtok_8801"},
        ),
        None,
        deps=deps,
    )
    assert issue_resp["statusCode"] == 201
    attempt_id = json.loads(issue_resp["body"])["attempt"]["attempt_id"]

    pey_payload = json.dumps(
        {
            "id": "evt_draft_1",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_draft_1",
                "transactionId": "tx_draft_1",
                "amount": 400.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
                "externalMetadata": {"connector_attempt_ref": attempt_id},
            },
        }
    ).encode("utf-8")
    wh_headers = sign_pey_webhook(
        pey_payload,
        synthetic_secrets["pey_webhook_secret"],
        msg_id="msg_draft_1",
        timestamp_epoch=current_epoch,
    )
    wh_resp = pey_webhook_handler(
        _apigw_event(method="POST", path="/webhooks/pey", body=pey_payload, headers=wh_headers),
        None,
        deps=deps,
    )
    assert wh_resp["statusCode"] == 200
    wh_body = json.loads(wh_resp["body"])
    assert wh_body["shopify_marked_paid"] is True
    assert wh_body["shopify_sync_status"] == "SYNCED"

    # Verify exact sequence: draftOrderComplete first, then orderMarkAsPaid.
    assert len(graphql_calls) == 2
    assert "draftOrderComplete" in graphql_calls[0]["query"]
    assert "orderMarkAsPaid" in graphql_calls[1]["query"]

    reloaded = repo.get_order("tienda.myshopify.com", "draft_8801")
    assert reloaded is not None
    assert reloaded.shopify_order_gid == "gid://shopify/Order/998801"
    assert reloaded.shopify_marked_paid is True


def test_orders_cancelled_cancels_open_order_and_expires_active_attempt(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    def pey_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"id": "qr_cancel_1", "qrString": "CODI_CANCEL_QR"})

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )
    secret = synthetic_secrets["shopify_webhook_secret"]

    create_raw = json.dumps(
        {
            "id": 7010,
            "currency": "MXN",
            "financial_status": "pending",
            "total_price": "250.00",
            "token": "tok_7010",
        }
    ).encode("utf-8")
    orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=create_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(create_raw, secret),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_create_7010",
            },
        ),
        None,
        deps=deps,
    )
    issue_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7010/issue",
            body=json.dumps({"channel_override": "QR"}),
            path_params={"order_token": "tok_7010"},
        ),
        None,
        deps=deps,
    )
    assert issue_resp["statusCode"] == 201

    cancel_raw = json.dumps({"id": 7010, "cancel_reason": "customer"}).encode("utf-8")
    cancel_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-cancelled",
            body=cancel_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(cancel_raw, secret),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/cancelled",
                "x-shopify-webhook-id": "wh_cancel_7010",
            },
        ),
        None,
        deps=deps,
    )
    assert cancel_resp["statusCode"] == 200
    body = json.loads(cancel_resp["body"])
    assert body["order_status"] == "CANCELLED"
    assert body["expired_attempts"] == 1
    assert repo.query_open_reconciliation_attempts(1797209999) == []


def test_split_partial_payments_and_shopify_429_outbox_retry(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    qr_counter = 0
    mark_paid_attempts = 0
    current_epoch = int(time.time())

    def pey_handler(request: httpx.Request) -> httpx.Response:
        nonlocal qr_counter
        if request.method == "POST" and request.url.path == "/codi/qr":
            qr_counter += 1
            return httpx.Response(
                201,
                json={"id": f"qr_split_{qr_counter}", "qrString": f"CODI_SPLIT_{qr_counter}"},
            )
        if request.method == "GET" and request.url.path == "/transaction/tx_split_1":
            return httpx.Response(
                200,
                json={
                    "id": "tx_split_1",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_split_1",
                    "currency": "MXN",
                    "amount": 200.0,
                },
            )
        if request.method == "GET" and request.url.path == "/transaction/tx_split_2":
            return httpx.Response(
                200,
                json={
                    "id": "tx_split_2",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_split_2",
                    "currency": "MXN",
                    "amount": 300.0,
                },
            )
        return httpx.Response(404)

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        nonlocal mark_paid_attempts
        mark_paid_attempts += 1
        # Simulate transient 429 on first attempt, then 200 on ReconciliationWorker outbox sweep.
        if mark_paid_attempts == 1:
            return httpx.Response(429, json={"errors": "Throttled"})
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/7020",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    current_epoch = int(time.time())
    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=current_epoch,
    )
    deps.now_epoch_fn = lambda: current_epoch

    create_raw = json.dumps(
        {
            "id": 7020,
            "currency": "MXN",
            "financial_status": "pending",
            "total_price": "500.00",
            "token": "tok_7020",
        }
    ).encode("utf-8")
    orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=create_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(
                    create_raw, synthetic_secrets["shopify_webhook_secret"]
                ),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_create_7020",
            },
        ),
        None,
        deps=deps,
    )

    # First partial QR for MXN 200.00 (20000 centavos).
    iss1 = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7020/issue",
            body=json.dumps({"amount_centavos": 20000, "channel_override": "QR"}),
            path_params={"order_token": "tok_7020"},
        ),
        None,
        deps=deps,
    )
    assert iss1["statusCode"] == 201

    wh1_bytes = json.dumps(
        {
            "id": "evt_split_1",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_split_1",
                "transactionId": "tx_split_1",
                "amount": 200.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
            },
        }
    ).encode("utf-8")
    wh1_resp = pey_webhook_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/pey",
            body=wh1_bytes,
            headers=sign_pey_webhook(
                wh1_bytes,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_split_1",
                timestamp_epoch=current_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert wh1_resp["statusCode"] == 200
    wh1_body = json.loads(wh1_resp["body"])
    assert wh1_body["order_status"] == "PARTIALLY_PAID"
    assert wh1_body["shopify_marked_paid"] is False
    # CRITICAL: orderMarkAsPaid MUST NOT be called on partial payment.
    assert mark_paid_attempts == 0

    # Second split QR for remaining 30000 centavos.
    iss2 = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7020/issue",
            body=json.dumps({"amount_centavos": 30000, "channel_override": "QR"}),
            path_params={"order_token": "tok_7020"},
        ),
        None,
        deps=deps,
    )
    assert iss2["statusCode"] == 201

    wh2_bytes = json.dumps(
        {
            "id": "evt_split_2",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_split_2",
                "transactionId": "tx_split_2",
                "amount": 300.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
            },
        }
    ).encode("utf-8")
    wh2_resp = pey_webhook_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/pey",
            body=wh2_bytes,
            headers=sign_pey_webhook(
                wh2_bytes,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_split_2",
                timestamp_epoch=current_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert wh2_resp["statusCode"] == 200
    wh2_body = json.loads(wh2_resp["body"])
    assert wh2_body["order_status"] == "PAID"
    # First sync hit Shopify 429 -> SYNC_FAILED queued in GSI2 outbox.
    assert wh2_body["shopify_sync_status"] == "SYNC_FAILED"
    assert wh2_body["shopify_marked_paid"] is False
    assert mark_paid_attempts == 1

    # Advance past retry backoff (30s) and invoke ReconciliationWorker via EventBridge event.
    current_epoch += 35
    worker_summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
    assert worker_summary["synced_orders"] == 1
    assert mark_paid_attempts == 2

    final_order = repo.get_order("tienda.myshopify.com", "7020")
    assert final_order is not None
    assert final_order.shopify_marked_paid is True
    assert final_order.shopify_sync_status.value == "SYNCED"


def test_checkout_session_endpoints_never_leak_raw_phone_in_dynamo_or_http(
    dynamodb_client: Any,
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    secret_phone = "5512345678"

    def pey_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        assert body["phoneNumber"] == secret_phone
        return httpx.Response(201, json={"transactionId": "tx_pn_safe_1", "codiId": "codi_pn_safe_1"})

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )

    create_raw = json.dumps(
        {
            "id": 7030,
            "currency": "MXN",
            "financial_status": "pending",
            "total_price": "220.00",
            "token": "tok_7030",
            "customer": {"phone": f"+52 {secret_phone}"},
        }
    ).encode("utf-8")
    orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=create_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(
                    create_raw, synthetic_secrets["shopify_webhook_secret"]
                ),
                "x-shopify-shop-domain": "tienda.myshopify.com",
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_create_7030",
            },
        ),
        None,
        deps=deps,
    )

    get_session = checkout_session_handler(
        _apigw_event(method="GET", path="/checkout/session/tok_7030"),
        None,
        deps=deps,
    )
    assert get_session["statusCode"] == 200
    assert secret_phone not in get_session["body"]

    issue_pn = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7030/issue",
            body=json.dumps({"channel_override": "PN", "phone_number": f"+521{secret_phone}"}),
        ),
        None,
        deps=deps,
    )
    assert issue_pn["statusCode"] == 201
    assert secret_phone not in issue_pn["body"]

    get_status = checkout_session_handler(
        _apigw_event(method="GET", path="/checkout/session/tok_7030/status"),
        None,
        deps=deps,
    )
    assert get_status["statusCode"] == 200
    assert secret_phone not in get_status["body"]

    # Scan entire DynamoDB table to prove raw phone was NEVER persisted anywhere.
    ddb = boto3.client("dynamodb", region_name="us-east-1")
    all_items = ddb.scan(TableName=settings.dynamodb_table_name)["Items"]
    serialized_table = json.dumps(all_items)
    assert secret_phone not in serialized_table
    assert make_order_pk("tienda.myshopify.com", "7030") in serialized_table


def test_graphql_client_excludes_deprecated_draft_order_payment_pending() -> None:
    graphql_path = (
        Path(__file__).resolve().parent.parent
        / "src"
        / "shopify_codi"
        / "shopify"
        / "graphql_client.py"
    )
    source = graphql_path.read_text(encoding="utf-8")
    assert "paymentPending" not in source


def test_expired_unpaid_order_auto_cancels_with_restock_while_paid_partial_review_and_draft_are_protected(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    cancel_calls: list[dict[str, Any]] = []
    now_epoch = int(time.time())

    def shopify_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if "orderCancel" in body.get("query", ""):
            cancel_calls.append(body["variables"])
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderCancel": {
                            "job": {"id": "gid://shopify/Job/cancel_1", "done": True},
                            "orderCancelUserErrors": [],
                        }
                    }
                },
            )
        return httpx.Response(404)

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(lambda r: httpx.Response(404)),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=now_epoch + 1000,
    )

    def _seed_expired_attempt(
        *,
        order_id: str,
        token: str,
        order_gid: str | None,
        draft_gid: str | None = None,
        order_status: OrderStatus = OrderStatus.PENDING_PAYMENT,
        paid_centavos: int = 0,
    ) -> None:
        o, _ = repo.create_order(
            make_order(
                shopify_order_id=order_id,
                order_token=token,
                shopify_order_gid=order_gid,
                shopify_draft_order_gid=draft_gid,
                expected_amount_centavos=50_000,
            )
        )
        att = make_attempt(
            attempt_id=f"att_{order_id}",
            shopify_order_id=order_id,
            requested_amount_centavos=50_000,
            expires_at_epoch=now_epoch + 100,
            idempotency_key=f"idem_{order_id}",
        )
        o, att = repo.reserve_attempt(o.shop_domain, o.shopify_order_id, att, o.version, "2026-12-14T00:00:00Z")
        att = repo.transition_attempt_to_in_flight(
            o.shop_domain, o.shopify_order_id, att.attempt_id, att.version, "2026-12-14T00:00:00Z"
        )
        repo.transition_attempt_to_awaiting_payment(
            o.shop_domain,
            o.shopify_order_id,
            att.attempt_id,
            att.version,
            "2026-12-14T00:00:00Z",
            next_poll_at_epoch=now_epoch + 22,
            pey_qr_id=f"qr_{order_id}",
            pey_payable_id=f"qr_{order_id}",
        )
        if paid_centavos > 0:
            repo.apply_verified_payment(
                shop_domain=o.shop_domain,
                shopify_order_id=o.shopify_order_id,
                attempt_id=att.attempt_id,
                transaction_id=f"tx_pre_{order_id}",
                amount_centavos=paid_centavos,
                channel=Channel.QR,
                payable_id=f"qr_{order_id}",
                source="webhook",
                now_epoch=now_epoch,
                now_iso="2026-12-14T00:00:00Z",
                forced_review_reason=(
                    "BANK_ACCOUNT_MISMATCH" if order_status == OrderStatus.NEEDS_REVIEW else None
                ),
            )
            if order_status == OrderStatus.PARTIALLY_PAID:
                # Open second attempt that expires while order already has paid_amount_centavos > 0.
                o_part = repo.get_order(o.shop_domain, o.shopify_order_id)
                assert o_part is not None
                att2 = make_attempt(
                    attempt_id=f"att_{order_id}_2",
                    shopify_order_id=order_id,
                    requested_amount_centavos=50_000 - paid_centavos,
                    expires_at_epoch=now_epoch + 100,
                    idempotency_key=f"idem_{order_id}_2",
                )
                o_part, att2 = repo.reserve_attempt(
                    o_part.shop_domain,
                    o_part.shopify_order_id,
                    att2,
                    o_part.version,
                    "2026-12-14T00:00:00Z",
                )
                att2 = repo.transition_attempt_to_in_flight(
                    o_part.shop_domain,
                    o_part.shopify_order_id,
                    att2.attempt_id,
                    att2.version,
                    "2026-12-14T00:00:00Z",
                )
                repo.transition_attempt_to_awaiting_payment(
                    o_part.shop_domain,
                    o_part.shopify_order_id,
                    att2.attempt_id,
                    att2.version,
                    "2026-12-14T00:00:00Z",
                    next_poll_at_epoch=now_epoch + 22,
                    pey_qr_id=f"qr_{order_id}_2",
                    pey_payable_id=f"qr_{order_id}_2",
                )

    # 1. Real Order with paid_amount == 0 -> EXPIRED + orderCancel(restock=True).
    _seed_expired_attempt(
        order_id="7101",
        token="tok_7101",
        order_gid="gid://shopify/Order/7101",
    )
    # 2. Uncompleted DraftOrder without shopify_order_gid -> EXPIRED, skips orderCancel.
    _seed_expired_attempt(
        order_id="draft_7102",
        token="tok_7102",
        order_gid=None,
        draft_gid="gid://shopify/DraftOrder/7102",
    )
    # 3. PARTIALLY_PAID order -> second attempt expires, order NEVER cancelled/restocked.
    _seed_expired_attempt(
        order_id="7103",
        token="tok_7103",
        order_gid="gid://shopify/Order/7103",
        order_status=OrderStatus.PARTIALLY_PAID,
        paid_centavos=20_000,
    )
    # 4. NEEDS_REVIEW order -> NEVER cancelled/restocked.
    _seed_expired_attempt(
        order_id="7104",
        token="tok_7104",
        order_gid="gid://shopify/Order/7104",
        order_status=OrderStatus.NEEDS_REVIEW,
        paid_centavos=50_000,
    )

    summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
    assert summary["expired_attempts"] == 3
    assert summary["cancelled_expired_orders"] == 2
    assert summary["restocked_orders"] == 1
    assert len(cancel_calls) == 1
    assert cancel_calls[0]["orderId"] == "gid://shopify/Order/7101"
    assert cancel_calls[0]["restock"] is True
    assert cancel_calls[0]["reason"] == "DECLINED"

    o_7101 = repo.get_order("tienda-demo.myshopify.com", "7101")
    assert o_7101 is not None and o_7101.status == OrderStatus.EXPIRED
    assert o_7101.shopify_restock_status == "RESTOCKED"

    o_draft = repo.get_order("tienda-demo.myshopify.com", "draft_7102")
    assert o_draft is not None and o_draft.status == OrderStatus.EXPIRED
    assert o_draft.shopify_restock_status == "NONE"

    o_part = repo.get_order("tienda-demo.myshopify.com", "7103")
    assert o_part is not None and o_part.status == OrderStatus.PARTIALLY_PAID
    assert o_part.shopify_restock_status == "NONE"

    o_rev = repo.get_order("tienda-demo.myshopify.com", "7104")
    assert o_rev is not None and o_rev.status == OrderStatus.NEEDS_REVIEW
    assert o_rev.shopify_restock_status == "NONE"


def test_post_order_mark_as_paid_receipt_notifier_hook_idempotent_and_non_blocking(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    now_epoch = int(time.time())
    receipt_posts: list[dict[str, Any]] = []
    secret_phone = "5544332211"

    def receipt_handler(req: httpx.Request) -> httpx.Response:
        assert req.url.path == "/receipts"
        assert req.headers.get("X-Receipt-Signature-256", "").startswith("sha256=")
        body = json.loads(req.content.decode("utf-8"))
        assert secret_phone not in json.dumps(body)
        receipt_posts.append(body)
        return httpx.Response(202, json={"ok": True})

    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/transaction/tx_rec_1":
            return httpx.Response(
                200,
                json={
                    "id": "tx_rec_1",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_rec_1",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "7201",
                            "connector_attempt_ref": "att_rec_1",
                        }
                    },
                },
            )
        if req.url.path == "/transaction/tx_rec_2":
            return httpx.Response(
                200,
                json={
                    "id": "tx_rec_2",
                    "status": "PAID",
                    "paymentMethod": "CODI",
                    "payableType": "API_CODI_QR",
                    "payableId": "qr_rec_2",
                    "currency": "MXN",
                    "amount": 350.0,
                    "metadata": {
                        "externalMetadata": {
                            "shop_domain": "tienda-demo.myshopify.com",
                            "shopify_order_id": "7202",
                            "connector_attempt_ref": "att_rec_2",
                        }
                    },
                },
            )
        return httpx.Response(404)

    def shopify_handler(req: httpx.Request) -> httpx.Response:
        del req
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {
                            "id": "gid://shopify/Order/7201",
                            "displayFinancialStatus": "PAID",
                        },
                        "userErrors": [],
                    }
                }
            },
        )

    notifier = HttpWebhookReceiptNotifier(
        webhook_url="https://mock.pey.invalid/receipts",
        signing_secret="receipt-signing-secret",
        transport=httpx.MockTransport(receipt_handler),
    )

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=now_epoch,
    )
    deps.receipt_notifier = notifier

    # 1. Success path -> SYNCED + receipt sent once + receipt_notified=True.
    o1, _ = repo.create_order(make_order(shopify_order_id="7201", order_token="tok_7201"))
    a1 = make_attempt(attempt_id="att_rec_1", shopify_order_id="7201", idempotency_key="idem_r1")
    o1, a1 = repo.reserve_attempt(o1.shop_domain, o1.shopify_order_id, a1, o1.version, "2026-12-14T00:00:00Z")
    a1 = repo.transition_attempt_to_in_flight(
        o1.shop_domain, o1.shopify_order_id, a1.attempt_id, a1.version, "2026-12-14T00:00:00Z"
    )
    repo.transition_attempt_to_awaiting_payment(
        o1.shop_domain,
        o1.shopify_order_id,
        a1.attempt_id,
        a1.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=now_epoch + 22,
        pey_qr_id="qr_rec_1",
        pey_payable_id="qr_rec_1",
    )

    wh1_raw = json.dumps(
        {
            "id": "evt_rec_1",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_rec_1",
                "transactionId": "tx_rec_1",
                "amount": 350.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
            },
        }
    ).encode("utf-8")
    resp1 = pey_webhook_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/pey",
            body=wh1_raw,
            headers=sign_pey_webhook(
                wh1_raw,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_rec_1",
                timestamp_epoch=now_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert resp1["statusCode"] == 200
    assert len(receipt_posts) == 1
    assert receipt_posts[0]["shopify_order_id"] == "7201"
    o1_done = repo.get_order(o1.shop_domain, o1.shopify_order_id)
    assert o1_done is not None
    assert o1_done.receipt_notified is True
    assert o1_done.shopify_sync_status.value == "SYNCED"

    # Re-calling sync_shopify_order_if_needed never re-sends receipt.
    deps.get_reconciliation_service().sync_shopify_order_if_needed(o1_done)
    assert len(receipt_posts) == 1

    # 2. Receipt webhook failure (500) MUST NOT revert SYNCED status.
    failing_notifier = HttpWebhookReceiptNotifier(
        webhook_url="https://mock.pey.invalid/receipts",
        transport=httpx.MockTransport(lambda req: httpx.Response(500)),
    )
    deps.receipt_notifier = failing_notifier
    deps.reconciliation_service = None

    o2, _ = repo.create_order(make_order(shopify_order_id="7202", order_token="tok_7202"))
    a2 = make_attempt(attempt_id="att_rec_2", shopify_order_id="7202", idempotency_key="idem_r2")
    o2, a2 = repo.reserve_attempt(o2.shop_domain, o2.shopify_order_id, a2, o2.version, "2026-12-14T00:00:00Z")
    a2 = repo.transition_attempt_to_in_flight(
        o2.shop_domain, o2.shopify_order_id, a2.attempt_id, a2.version, "2026-12-14T00:00:00Z"
    )
    repo.transition_attempt_to_awaiting_payment(
        o2.shop_domain,
        o2.shopify_order_id,
        a2.attempt_id,
        a2.version,
        "2026-12-14T00:00:00Z",
        next_poll_at_epoch=now_epoch + 22,
        pey_qr_id="qr_rec_2",
        pey_payable_id="qr_rec_2",
    )

    wh2_raw = json.dumps(
        {
            "id": "evt_rec_2",
            "type": "codi.qr.payment_received",
            "data": {
                "codiQrId": "qr_rec_2",
                "transactionId": "tx_rec_2",
                "amount": 350.0,
                "currency": "MXN",
                "bankAccountId": "acct_synthetic_01",
            },
        }
    ).encode("utf-8")
    resp2 = pey_webhook_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/pey",
            body=wh2_raw,
            headers=sign_pey_webhook(
                wh2_raw,
                synthetic_secrets["pey_webhook_secret"],
                msg_id="msg_rec_2",
                timestamp_epoch=now_epoch,
            ),
        ),
        None,
        deps=deps,
    )
    assert resp2["statusCode"] == 200
    assert json.loads(resp2["body"])["shopify_sync_status"] == "SYNCED"
    o2_done = repo.get_order(o2.shop_domain, o2.shopify_order_id)
    assert o2_done is not None
    assert o2_done.shopify_marked_paid is True
    assert o2_done.receipt_notified is False


def test_banxico_circular_2_2025_cap_enforcement_payment_link_spei_fallback_and_422_override(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    called_paths: list[str] = []

    def pey_handler(req: httpx.Request) -> httpx.Response:
        called_paths.append(req.url.path)
        if req.url.path == "/payment-link/create":
            return httpx.Response(
                201,
                json={
                    "id": "plink_cap_1",
                    "url": "https://mock.pey.invalid/pay/plink_cap_1",
                    "status": "PENDING",
                },
            )
        if req.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_above_cap_override", "qrString": "CODI_OVR"})
        return httpx.Response(404)

    # 1. Default enable_payment_link_fallback=True -> auto-routes > MXN 52,000 (5,500,000 centavos)
    # to PAYMENT_LINK; explicit QR/PN override rejected with 422 unless allow_above_codi_cap_override=True.
    repo.create_order(
        make_order(
            shopify_order_id="7301",
            order_token="tok_7301",
            expected_amount_centavos=5_500_000,
        )
    )
    deps_pl = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )

    qr_override_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7301/issue",
            body=json.dumps({"channel_override": "QR"}),
            path_params={"order_token": "tok_7301"},
        ),
        None,
        deps=deps_pl,
    )
    assert qr_override_resp["statusCode"] == 422
    assert "Circular 2/2025" in json.loads(qr_override_resp["body"])["message"]

    pn_override_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7301/issue",
            body=json.dumps({"channel_override": "PN", "phone_number": "5512345678"}),
            path_params={"order_token": "tok_7301"},
        ),
        None,
        deps=deps_pl,
    )
    assert pn_override_resp["statusCode"] == 422
    assert called_paths == []

    auto_pl_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7301/issue",
            body=json.dumps({}),
            path_params={"order_token": "tok_7301"},
        ),
        None,
        deps=deps_pl,
    )
    assert auto_pl_resp["statusCode"] == 201
    pl_body = json.loads(auto_pl_resp["body"])
    assert pl_body["exceeds_codi_cap"] is True
    assert pl_body["codi_cap_centavos"] == 5_200_000
    assert pl_body["exceeds_mtu_advisory"] is True
    assert pl_body["mtu_advisory_centavos"] == 1_280_000
    assert pl_body["advisory_fallback_rail"] == "PAYMENT_LINK"
    assert pl_body["attempt"]["channel"] == "PAYMENT_LINK"
    assert pl_body["policy_decision"]["fallback_rail"] == "PAYMENT_LINK"
    assert pl_body["policy_decision"]["reason"] == "banxico_codi_cap_circular_2_2025_fallback"
    assert called_paths == ["/payment-link/create"]

    # allow_above_codi_cap_override=True permits explicit QR override above MXN 52,000.
    repo.create_order(
        make_order(
            shopify_order_id="7301b",
            order_token="tok_7301b",
            expected_amount_centavos=5_500_000,
        )
    )
    deps_override_ok = _make_deps(
        repo=repo,
        settings=settings.model_copy(update={"allow_above_codi_cap_override": True}),
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )
    ovr_ok_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7301b/issue",
            body=json.dumps({"channel_override": "QR"}),
            path_params={"order_token": "tok_7301b"},
        ),
        None,
        deps=deps_override_ok,
    )
    assert ovr_ok_resp["statusCode"] == 201
    assert json.loads(ovr_ok_resp["body"])["attempt"]["channel"] == "QR"

    # 2. enable_payment_link_fallback=False -> returns HTTP 200 SPEI_CLABE without calling Pey.
    repo.create_order(
        make_order(
            shopify_order_id="7302",
            order_token="tok_7302",
            expected_amount_centavos=5_500_000,
        )
    )
    spei_settings = settings.model_copy(
        update={
            "enable_payment_link_fallback": False,
            "fallback_spei_clabe": "012180001234567890",
        }
    )
    deps_spei = _make_deps(
        repo=repo,
        settings=spei_settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )
    spei_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7302/issue",
            body=json.dumps({}),
            path_params={"order_token": "tok_7302"},
        ),
        None,
        deps=deps_spei,
    )
    assert spei_resp["statusCode"] == 200
    spei_body = json.loads(spei_resp["body"])
    assert spei_body["exceeds_codi_cap"] is True
    assert spei_body["exceeds_mtu_advisory"] is True
    assert spei_body["advisory_fallback_rail"] == "SPEI_CLABE"
    assert spei_body["fallback_rail"] == "SPEI_CLABE"
    assert spei_body["attempt"] is None
    assert spei_body["spei_fallback"]["clabe"] == "012180001234567890"
    assert spei_body["spei_fallback"]["amount_centavos"] == 5_500_000
    assert "spei_advisory" not in spei_body
    assert called_paths == ["/payment-link/create", "/codi/qr"]


def test_mxn_10000_order_succeeds_with_qr_and_pn_under_circular_2_2025(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_10k", "qrString": "CODI_QR_10K"})
        if req.url.path == "/codi/pn":
            return httpx.Response(201, json={"transactionId": "tx_pn_10k", "codiId": "codi_pn_10k"})
        return httpx.Response(404)

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )

    repo.create_order(
        make_order(
            shopify_order_id="7310",
            order_token="tok_7310",
            expected_amount_centavos=1_000_000,
        )
    )
    qr_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7310/issue",
            body=json.dumps({"channel_override": "QR"}),
            path_params={"order_token": "tok_7310"},
        ),
        None,
        deps=deps,
    )
    assert qr_resp["statusCode"] == 201
    qr_body = json.loads(qr_resp["body"])
    assert qr_body["attempt"]["channel"] == "QR"
    assert qr_body["exceeds_codi_cap"] is False
    assert qr_body["exceeds_mtu_advisory"] is False
    assert qr_body["advisory_fallback_rail"] is None
    assert qr_body.get("fallback_rail") is None

    repo.create_order(
        make_order(
            shopify_order_id="7311",
            order_token="tok_7311",
            expected_amount_centavos=1_000_000,
        )
    )
    pn_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7311/issue",
            body=json.dumps({"channel_override": "PN", "phone_number": "5512345678"}),
            path_params={"order_token": "tok_7311"},
        ),
        None,
        deps=deps,
    )
    assert pn_resp["statusCode"] == 201
    pn_body = json.loads(pn_resp["body"])
    assert pn_body["attempt"]["channel"] == "PN"
    assert pn_body["exceeds_codi_cap"] is False
    assert pn_body["exceeds_mtu_advisory"] is False
    assert pn_body["advisory_fallback_rail"] is None


def test_cnbv_mtu_soft_advisory_band_non_blocking_and_zero_disable(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    counter = {"qr": 0, "pn": 0}

    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/codi/qr":
            counter["qr"] += 1
            return httpx.Response(
                201, json={"id": f"qr_mtu_{counter['qr']}", "qrString": f"CODI_MTU_{counter['qr']}"}
            )
        if req.url.path == "/codi/pn":
            counter["pn"] += 1
            return httpx.Response(
                201,
                json={"transactionId": f"tx_mtu_{counter['pn']}", "codiId": f"codi_mtu_{counter['pn']}"},
            )
        return httpx.Response(404)

    # 1. Default enable_payment_link_fallback=True on MXN 15,000 (1,500,000 centavos).
    repo.create_order(
        make_order(
            shopify_order_id="7320",
            order_token="tok_7320",
            expected_amount_centavos=1_500_000,
            device_surface="desktop_browser",
            has_valid_phone=False,
        )
    )
    deps_pl = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )

    valid_by_order_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain="tienda-demo.myshopify.com",
        sub="gid://shopify/Order/7320",
    )
    for get_event in (
        _apigw_event(method="GET", path="/checkout/session/tok_7320"),
        _apigw_event(
            method="GET",
            path="/checkout/session/by-order/7320",
            headers={
                "x-shopify-shop-domain": "tienda-demo.myshopify.com",
                "Authorization": f"Bearer {valid_by_order_jwt}",
            },
        ),
        _apigw_event(method="GET", path="/checkout/session/tok_7320/status"),
    ):
        get_resp = checkout_session_handler(get_event, None, deps=deps_pl)
        assert get_resp["statusCode"] == 200
        get_body = json.loads(get_resp["body"])
        assert get_body["exceeds_codi_cap"] is False
        assert get_body["exceeds_mtu_advisory"] is True
        assert get_body["mtu_advisory_centavos"] == 1_280_000
        assert get_body["advisory_fallback_rail"] == "PAYMENT_LINK"
        assert "fallback_rail" not in get_body
        assert "spei_fallback" not in get_body

    # Auto-issue in MTU band -> HTTP 201 CoDi QR (non-blocking).
    auto_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7320/issue",
            body=json.dumps({}),
            path_params={"order_token": "tok_7320"},
        ),
        None,
        deps=deps_pl,
    )
    assert auto_resp["statusCode"] == 201
    auto_body = json.loads(auto_resp["body"])
    assert auto_body["attempt"]["channel"] == "QR"
    assert auto_body["exceeds_codi_cap"] is False
    assert auto_body["exceeds_mtu_advisory"] is True
    assert auto_body["mtu_advisory_centavos"] == 1_280_000
    assert auto_body["advisory_fallback_rail"] == "PAYMENT_LINK"
    assert "fallback_rail" not in auto_body
    assert "spei_fallback" not in auto_body

    # Idempotent reuse preserves advisory flags.
    reuse_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7320/issue",
            body=json.dumps({}),
            path_params={"order_token": "tok_7320"},
        ),
        None,
        deps=deps_pl,
    )
    assert reuse_resp["statusCode"] == 200
    reuse_body = json.loads(reuse_resp["body"])
    assert reuse_body["idempotent_reuse"] is True
    assert reuse_body["exceeds_codi_cap"] is False
    assert reuse_body["exceeds_mtu_advisory"] is True
    assert reuse_body["advisory_fallback_rail"] == "PAYMENT_LINK"

    # Explicit QR & PN overrides both succeed with HTTP 201 in MTU band.
    repo.create_order(
        make_order(
            shopify_order_id="7320b",
            order_token="tok_7320b",
            expected_amount_centavos=1_500_000,
        )
    )
    qr_ovr = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7320b/issue",
            body=json.dumps({"channel_override": "QR"}),
            path_params={"order_token": "tok_7320b"},
        ),
        None,
        deps=deps_pl,
    )
    assert qr_ovr["statusCode"] == 201
    assert json.loads(qr_ovr["body"])["attempt"]["channel"] == "QR"

    pn_ovr = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7320b/issue",
            body=json.dumps({"channel_override": "PN", "phone_number": "5512345678"}),
            path_params={"order_token": "tok_7320b"},
        ),
        None,
        deps=deps_pl,
    )
    assert pn_ovr["statusCode"] == 201
    pn_ovr_body = json.loads(pn_ovr["body"])
    assert pn_ovr_body["attempt"]["channel"] == "PN"
    assert pn_ovr_body["exceeds_mtu_advisory"] is True

    # 2. enable_payment_link_fallback=False -> emits spei_advisory (not spei_fallback) while issuing QR/PN.
    repo.create_order(
        make_order(
            shopify_order_id="7321",
            order_token="tok_7321",
            expected_amount_centavos=1_500_000,
            device_surface="desktop_browser",
            has_valid_phone=False,
        )
    )
    deps_spei_adv = _make_deps(
        repo=repo,
        settings=settings.model_copy(
            update={
                "enable_payment_link_fallback": False,
                "fallback_spei_clabe": "012180001234567890",
            }
        ),
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )
    sess_adv = json.loads(
        checkout_session_handler(
            _apigw_event(method="GET", path="/checkout/session/tok_7321"),
            None,
            deps=deps_spei_adv,
        )["body"]
    )
    assert sess_adv["exceeds_codi_cap"] is False
    assert sess_adv["exceeds_mtu_advisory"] is True
    assert sess_adv["advisory_fallback_rail"] == "SPEI_CLABE"
    assert sess_adv["spei_advisory"]["clabe"] == "012180001234567890"
    assert sess_adv["spei_advisory"]["amount_centavos"] == 1_500_000
    assert "spei_fallback" not in sess_adv
    assert "fallback_rail" not in sess_adv

    iss_adv_resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7321/issue",
            body=json.dumps({}),
            path_params={"order_token": "tok_7321"},
        ),
        None,
        deps=deps_spei_adv,
    )
    assert iss_adv_resp["statusCode"] == 201
    iss_adv_body = json.loads(iss_adv_resp["body"])
    assert iss_adv_body["attempt"]["channel"] == "QR"
    assert iss_adv_body["advisory_fallback_rail"] == "SPEI_CLABE"
    assert iss_adv_body["spei_advisory"]["clabe"] == "012180001234567890"
    assert "spei_fallback" not in iss_adv_body
    assert "fallback_rail" not in iss_adv_body

    # 3. MTU_ADVISORY_CENTAVOS=0 disables the advisory completely.
    deps_zero = _make_deps(
        repo=repo,
        settings=settings.model_copy(
            update={
                "mtu_advisory_centavos": 0,
                "enable_payment_link_fallback": False,
                "fallback_spei_clabe": "012180001234567890",
            }
        ),
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )
    zero_status = json.loads(
        checkout_session_handler(
            _apigw_event(method="GET", path="/checkout/session/tok_7321/status"),
            None,
            deps=deps_zero,
        )["body"]
    )
    assert zero_status["exceeds_mtu_advisory"] is False
    assert zero_status["mtu_advisory_centavos"] == 0
    assert zero_status["advisory_fallback_rail"] is None
    assert "spei_advisory" not in zero_status


def test_partial_payment_dynamically_updates_cap_and_mtu_status_flags(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    now_epoch = int(time.time())
    spei_settings = settings.model_copy(
        update={
            "enable_payment_link_fallback": False,
            "fallback_spei_clabe": "012180001234567890",
        }
    )
    deps = _make_deps(
        repo=repo,
        settings=spei_settings,
        synthetic_secrets=synthetic_secrets,
        now_epoch=now_epoch,
    )
    order, _ = repo.create_order(
        make_order(
            shopify_order_id="7330",
            order_token="tok_7330",
            expected_amount_centavos=5_500_000,
        )
    )
    att = make_attempt(
        attempt_id="att_partial_cap",
        shopify_order_id="7330",
        channel=Channel.PAYMENT_LINK,
        requested_amount_centavos=5_500_000,
        idempotency_key="idem_partial_cap",
    )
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
        next_poll_at_epoch=now_epoch + 22,
        pey_payment_link_id="plink_partial_cap",
        payment_link_url="https://mock.pey.invalid/pay/plink_partial_cap",
        pey_payable_id="plink_partial_cap",
    )

    # Above 5,200,000 -> exceeds_codi_cap=True + spei_fallback.
    s0 = json.loads(
        checkout_session_handler(
            _apigw_event(method="GET", path="/checkout/session/tok_7330/status"),
            None,
            deps=deps,
        )["body"]
    )
    assert s0["exceeds_codi_cap"] is True
    assert s0["exceeds_mtu_advisory"] is True
    assert s0["fallback_rail"] == "SPEI_CLABE"
    assert "spei_fallback" in s0
    assert "spei_advisory" not in s0

    # Partial payment #1 drops remaining_amount_centavos to 2,000,000 (inside MTU band).
    repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_part_cap_1",
        amount_centavos=3_500_000,
        channel=Channel.PAYMENT_LINK,
        payable_id="plink_partial_cap",
        source="webhook",
        now_epoch=now_epoch,
        now_iso="2026-12-14T00:00:00Z",
    )
    s1 = json.loads(
        checkout_session_handler(
            _apigw_event(method="GET", path="/checkout/session/tok_7330/status"),
            None,
            deps=deps,
        )["body"]
    )
    assert s1["remaining_amount_centavos"] == 2_000_000
    assert s1["exceeds_codi_cap"] is False
    assert s1["exceeds_mtu_advisory"] is True
    assert "fallback_rail" not in s1
    assert "spei_fallback" not in s1
    assert s1["spei_advisory"]["amount_centavos"] == 2_000_000

    # Partial payment #2 drops remaining_amount_centavos to 1,000,000 (below MTU threshold).
    repo.apply_verified_payment(
        shop_domain=order.shop_domain,
        shopify_order_id=order.shopify_order_id,
        attempt_id=att.attempt_id,
        transaction_id="tx_part_cap_2",
        amount_centavos=1_000_000,
        channel=Channel.PAYMENT_LINK,
        payable_id="plink_partial_cap",
        source="webhook",
        now_epoch=now_epoch + 5,
        now_iso="2026-12-14T00:00:05Z",
    )
    s2 = json.loads(
        checkout_session_handler(
            _apigw_event(method="GET", path="/checkout/session/tok_7330/status"),
            None,
            deps=deps,
        )["body"]
    )
    assert s2["remaining_amount_centavos"] == 1_000_000
    assert s2["exceeds_codi_cap"] is False
    assert s2["exceeds_mtu_advisory"] is False
    assert s2["advisory_fallback_rail"] is None
    assert "spei_fallback" not in s2
    assert "spei_advisory" not in s2


def test_stale_injected_policy_guard_and_handler_deps_adaptive_policy_settings(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_guard", "qrString": "CODI_GUARD"})
        if req.url.path == "/codi/pn":
            return httpx.Response(201, json={"transactionId": "tx_guard", "codiId": "codi_guard"})
        raise AssertionError(f"Unexpected Pey path called: {req.url.path}")

    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        bank_account_id=settings.effective_bank_account_id,
        transport=httpx.MockTransport(pey_handler),
    )

    # 1. Stale injected policy with codi_cap_centavos=800_000 must not divert MXN 10,000 away from CoDi.
    repo.create_order(
        make_order(
            shopify_order_id="7340",
            order_token="tok_7340",
            expected_amount_centavos=1_000_000,
            device_surface="desktop_browser",
            has_valid_phone=False,
        )
    )
    stale_policy = AdaptiveCodiPolicy(bandit=ContextualChannelBandit(codi_cap_centavos=800_000))
    service = CheckoutService(
        repo=repo,
        pey_client=pey_client,
        settings=settings,
        policy=stale_policy,
    )
    res = service.issue_codi_attempt(order_token="tok_7340", channel_override=None)
    assert res["attempt"]["channel"] in {"QR", "PN"}
    assert res["exceeds_codi_cap"] is False
    assert res["exceeds_mtu_advisory"] is False

    # 2. HandlerDependencies propagates effective settings to AdaptiveCodiPolicy.
    stale_adaptive = AdaptiveCodiPolicy(bandit=ContextualChannelBandit(codi_cap_centavos=800_000))
    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=pey_client,
        policy=stale_adaptive,
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
    )
    bound_default = deps.get_checkout_service()
    assert isinstance(bound_default._policy, AdaptiveCodiPolicy)
    assert bound_default._policy.bandit.codi_cap_centavos == 5_200_000

    custom = settings.model_copy(
        update={
            "codi_cap_centavos": 1_500_000,
            "mtu_advisory_centavos": 900_000,
            "enable_payment_link_fallback": False,
        }
    )
    bound_custom = deps.get_checkout_service(settings_override=custom)
    assert isinstance(bound_custom._policy, AdaptiveCodiPolicy)
    assert bound_custom._policy.bandit.codi_cap_centavos == 1_500_000
    assert bound_custom._policy.bandit.mtu_advisory_centavos == 900_000
    assert bound_custom._policy.bandit.high_cap_fallback_rail == "SPEI_CLABE"


def test_handler_deps_settings_override_propagates_pn_failures_to_shared_policy_breaker(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    def pey_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/codi/pn":
            return httpx.Response(400, json={"error": "pn_rejected", "message": "PN rejected"})
        if req.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_cb_fb", "qrString": "CODI_CB_FB"})
        raise AssertionError(f"Unexpected Pey path called: {req.url.path}")

    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        bank_account_id=settings.effective_bank_account_id,
        transport=httpx.MockTransport(pey_handler),
    )
    shared_policy = AdaptiveCodiPolicy(
        bandit=ContextualChannelBandit(
            pn_circuit_breaker_min_samples=2,
            pn_circuit_breaker_threshold=0.4,
        )
    )
    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=pey_client,
        policy=shared_policy,
        shopify_webhook_secret=synthetic_secrets["shopify_webhook_secret"],
        pey_webhook_secret=synthetic_secrets["pey_webhook_secret"],
    )
    ov_s = settings.model_copy(
        update={
            "enable_payment_link_fallback": False,
            "mtu_advisory_centavos": 1_000_000,
        }
    )

    for idx in range(1, 4):
        order_id = f"735{idx}"
        token = f"tok_735{idx}"
        repo.create_order(
            make_order(
                shopify_order_id=order_id,
                order_token=token,
                expected_amount_centavos=50_000,
                device_surface="mobile_inapp_webview",
                has_valid_phone=True,
            )
        )
        svc = deps.get_checkout_service(settings_override=ov_s)
        res = svc.issue_codi_attempt(
            order_token=token,
            channel_override="PN",
            phone_number="5512345678",
        )
        assert res["attempt"]["channel"] == "QR"

    assert shared_policy.is_pn_circuit_open is True
    assert len(shared_policy.bandit._pn_outcomes) == 3
    snapshot = shared_policy.bandit.snapshot()
    assert snapshot
    total_pn_pulls = sum(arms["PN"]["pulls"] for arms in snapshot.values())
    assert total_pn_pulls > 2.9
    assert all(arms["PN"]["beta"] > 1.0 for arms in snapshot.values())

    # Subsequent auto-routing through settings_override sees the tripped circuit breaker immediately.
    repo.create_order(
        make_order(
            shopify_order_id="7354",
            order_token="tok_7354",
            expected_amount_centavos=50_000,
            device_surface="mobile_inapp_webview",
            has_valid_phone=True,
        )
    )
    auto_res = deps.get_checkout_service(settings_override=ov_s).issue_codi_attempt(
        order_token="tok_7354",
        channel_override=None,
        phone_number="5512345678",
    )
    assert auto_res["attempt"]["channel"] == "QR"
    assert auto_res["policy_decision"]["circuit_breaker_open"] is True
    assert auto_res["policy_decision"]["reason"] == "pn_circuit_breaker_open"


class _StubPaymentLinkPolicy:
    """Black-box stub policy proposing PAYMENT_LINK below cap to test CheckoutService guard."""

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision:
        if ctx.ticket_centavos > 5_200_000:
            return ChannelDecision(
                selected_channel="PAYMENT_LINK",
                fallback_channel=None,
                fallback_rail="PAYMENT_LINK",
                exceeds_codi_cap=True,
                reason="stub_above_cap",
            )
        return ChannelDecision(
            selected_channel="PAYMENT_LINK",
            fallback_channel=None,
            exceeds_codi_cap=False,
            reason="stub_3arm_payment_link",
            ucb_scores={"QR": 0.4, "PN": 0.3, "PAYMENT_LINK": 0.9},
        )

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
    ) -> int | None:
        del elapsed_seconds, poll_count, channel, ticket_centavos
        return 20

    def record_outcome(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None:
        del ctx, channel, completed, latency_seconds


def test_checkout_service_3arm_routing_guard_and_above_cap_fallback(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    called_paths: list[str] = []

    def pey_handler(req: httpx.Request) -> httpx.Response:
        called_paths.append(req.url.path)
        if req.url.path == "/payment-link/create":
            return httpx.Response(
                201,
                json={
                    "id": "plink_3arm_1",
                    "url": "https://mock.pey.invalid/pay/plink_3arm_1",
                    "status": "PENDING",
                },
            )
        if req.url.path == "/codi/qr":
            return httpx.Response(201, json={"id": "qr_3arm_guard", "qrString": "CODI_3ARM_GUARD"})
        return httpx.Response(404)

    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=synthetic_secrets["pey_api_key"],
        bank_account_id=settings.effective_bank_account_id,
        transport=httpx.MockTransport(pey_handler),
    )

    # 1. enable_3arm_routing=False guards against non-cap PAYMENT_LINK from an injected policy.
    repo.create_order(
        make_order(
            shopify_order_id="7401",
            order_token="tok_7401",
            expected_amount_centavos=35_000,
            device_surface="desktop_browser",
            has_valid_phone=False,
        )
    )
    svc_2arm = CheckoutService(
        repo=repo,
        pey_client=pey_client,
        settings=settings.model_copy(update={"enable_3arm_routing": False}),
        policy=_StubPaymentLinkPolicy(),
    )
    guarded = svc_2arm.issue_codi_attempt(order_token="tok_7401")
    assert guarded["attempt"]["channel"] == "QR"
    assert guarded["exceeds_codi_cap"] is False
    assert called_paths == ["/codi/qr"]

    # 2. enable_3arm_routing=True allows PAYMENT_LINK below codi_cap_centavos.
    repo.create_order(
        make_order(
            shopify_order_id="7402",
            order_token="tok_7402",
            expected_amount_centavos=35_000,
            device_surface="desktop_browser",
            has_valid_phone=False,
        )
    )
    settings_3arm = settings.model_copy(update={"enable_3arm_routing": True})
    adaptive_3arm = AdaptiveCodiPolicy.from_settings(
        settings_3arm,
        bandit_kwargs={"min_exploration_pulls": 0},
    )
    ctx_desk = ChannelContext(
        device_surface="desktop_browser",
        ticket_centavos=35_000,
        has_valid_phone=False,
        order_flow="post_checkout_pending",
        vertical="general",
    )
    for _ in range(5):
        adaptive_3arm.record_outcome(ctx_desk, "PAYMENT_LINK", True, 20.0)
        adaptive_3arm.record_outcome(ctx_desk, "QR", False, 120.0)
    adaptive_3arm.freeze()

    svc_3arm = CheckoutService(
        repo=repo,
        pey_client=pey_client,
        settings=settings_3arm,
        policy=adaptive_3arm,
    )
    routed_pl = svc_3arm.issue_codi_attempt(order_token="tok_7402")
    assert routed_pl["attempt"]["channel"] == "PAYMENT_LINK"
    assert routed_pl["exceeds_codi_cap"] is False
    assert called_paths == ["/codi/qr", "/payment-link/create"]

    # 3. exceeds_codi_cap=True still routes to fallback rail (PAYMENT_LINK or SPEI_CLABE).
    repo.create_order(
        make_order(
            shopify_order_id="7403",
            order_token="tok_7403",
            expected_amount_centavos=5_500_000,
            device_surface="desktop_browser",
            has_valid_phone=False,
        )
    )
    spei_3arm = CheckoutService(
        repo=repo,
        pey_client=pey_client,
        settings=settings_3arm.model_copy(
            update={
                "enable_payment_link_fallback": False,
                "fallback_spei_clabe": "012180001234567890",
            }
        ),
        policy=adaptive_3arm,
    )
    above_cap = spei_3arm.issue_codi_attempt(order_token="tok_7403")
    assert above_cap["exceeds_codi_cap"] is True
    assert above_cap["fallback_rail"] == "SPEI_CLABE"
    assert above_cap["attempt"] is None


@pytest.mark.parametrize(
    ("adaptive_enabled", "surface", "channel_override", "expected_ttl"),
    [
        (True, "mobile_inapp_webview", "QR", 300),
        (True, "mobile_browser", "QR", 540),
        (True, "desktop_browser", "QR", 900),
        (True, "mobile_inapp_webview", "PN", 360),
        (False, "mobile_inapp_webview", "QR", 900),
        (False, "mobile_browser", "QR", 900),
    ],
)
def test_adaptive_inventory_hold_ttl_per_surface_and_flag(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
    adaptive_enabled: bool,
    surface: str,
    channel_override: str,
    expected_ttl: int,
) -> None:
    recorded_expirations: list[int] = []
    now_epoch = int(time.time())

    def pey_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        recorded_expirations.append(int(body["expiration"]))
        if req.url.path == "/codi/pn":
            return httpx.Response(201, json={"transactionId": "tx_ttl_1", "codiId": "codi_ttl_1"})
        return httpx.Response(201, json={"id": "qr_ttl_1", "qrString": "CODI_TTL_1"})

    deps = _make_deps(
        repo=repo,
        settings=settings.model_copy(update={"adaptive_hold_ttl_enabled": adaptive_enabled}),
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        now_epoch=now_epoch,
    )
    repo.create_order(
        make_order(
            shopify_order_id="7410",
            order_token="tok_7410",
            expected_amount_centavos=35_000,
            device_surface=surface,
            has_valid_phone=(channel_override == "PN"),
        )
    )
    payload: dict[str, Any] = {"channel_override": channel_override}
    if channel_override == "PN":
        payload["phone_number"] = "5512345678"
    resp = checkout_session_handler(
        _apigw_event(
            method="POST",
            path="/checkout/session/tok_7410/issue",
            body=json.dumps(payload),
            path_params={"order_token": "tok_7410"},
        ),
        None,
        deps=deps,
    )
    assert resp["statusCode"] == 201
    att = json.loads(resp["body"])["attempt"]
    assert att["expiration_seconds"] == expected_ttl
    assert att["expires_at_epoch"] == now_epoch + expected_ttl
    assert recorded_expirations == [expected_ttl]
    if channel_override == "PN":
        assert att["expiration_seconds"] >= 360


def test_adaptive_hold_ttl_triggers_sooner_webview_restock_without_cancelling_protected_orders(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    current_epoch = int(time.time())
    cancel_order_gids: list[str] = []
    qr_seq = 0

    def pey_handler(req: httpx.Request) -> httpx.Response:
        nonlocal qr_seq
        if req.url.path == "/codi/qr":
            qr_seq += 1
            return httpx.Response(201, json={"id": f"qr_restock_{qr_seq}", "qrString": f"CODI_R_{qr_seq}"})
        return httpx.Response(404)

    def shopify_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        if "orderCancel" in body.get("query", ""):
            assert body["variables"]["restock"] is True
            cancel_order_gids.append(body["variables"]["orderId"])
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderCancel": {
                            "job": {"id": "gid://shopify/Job/restock_webview", "done": True},
                            "orderCancelUserErrors": [],
                        }
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "data": {
                    "orderMarkAsPaid": {
                        "order": {"id": "gid://shopify/Order/7424", "displayFinancialStatus": "PAID"},
                        "userErrors": [],
                    }
                }
            },
        )

    deps = _make_deps(
        repo=repo,
        settings=settings.model_copy(update={"adaptive_hold_ttl_enabled": True}),
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
        shopify_transport=httpx.MockTransport(shopify_handler),
        now_epoch=current_epoch,
    )
    deps.now_epoch_fn = lambda: current_epoch

    # Issue 3 unpaid QR orders across surfaces (300s webview, 540s mobile_browser, 900s desktop_browser).
    for oid, surface in [
        ("7421", "mobile_inapp_webview"),
        ("7422", "mobile_browser"),
        ("7423", "desktop_browser"),
    ]:
        repo.create_order(
            make_order(
                shopify_order_id=oid,
                shopify_order_gid=f"gid://shopify/Order/{oid}",
                order_token=f"tok_{oid}",
                expected_amount_centavos=45_000,
                device_surface=surface,
                has_valid_phone=False,
            )
        )
        res = checkout_session_handler(
            _apigw_event(
                method="POST",
                path=f"/checkout/session/tok_{oid}/issue",
                body=json.dumps({"channel_override": "QR"}),
                path_params={"order_token": f"tok_{oid}"},
            ),
            None,
            deps=deps,
        )
        assert res["statusCode"] == 201

    # Seed PAID, PARTIALLY_PAID, and NEEDS_REVIEW webview orders with expired 300s attempts.
    for oid, status_target, paid_amt, review_reason in [
        ("7424", OrderStatus.PAID, 45_000, None),
        ("7425", OrderStatus.PARTIALLY_PAID, 20_000, None),
        ("7426", OrderStatus.NEEDS_REVIEW, 45_000, "BANK_ACCOUNT_MISMATCH"),
    ]:
        o_prot, _ = repo.create_order(
            make_order(
                shopify_order_id=oid,
                shopify_order_gid=f"gid://shopify/Order/{oid}",
                order_token=f"tok_{oid}",
                expected_amount_centavos=45_000,
                device_surface="mobile_inapp_webview",
                has_valid_phone=False,
            )
        )
        att_prot = make_attempt(
            attempt_id=f"att_{oid}_1",
            shopify_order_id=oid,
            requested_amount_centavos=45_000,
            expiration_seconds=300,
            expires_at_epoch=current_epoch + 300,
            idempotency_key=f"idem_{oid}_1",
        )
        o_prot, att_prot = repo.reserve_attempt(
            o_prot.shop_domain, o_prot.shopify_order_id, att_prot, o_prot.version, "2026-12-14T00:00:00Z"
        )
        att_prot = repo.transition_attempt_to_in_flight(
            o_prot.shop_domain, o_prot.shopify_order_id, att_prot.attempt_id, att_prot.version, "2026-12-14T00:00:00Z"
        )
        repo.transition_attempt_to_awaiting_payment(
            o_prot.shop_domain,
            o_prot.shopify_order_id,
            att_prot.attempt_id,
            att_prot.version,
            "2026-12-14T00:00:00Z",
            next_poll_at_epoch=current_epoch + 22,
            pey_qr_id=f"qr_{oid}_1",
            pey_payable_id=f"qr_{oid}_1",
        )
        repo.apply_verified_payment(
            shop_domain=o_prot.shop_domain,
            shopify_order_id=o_prot.shopify_order_id,
            attempt_id=att_prot.attempt_id,
            transaction_id=f"tx_{oid}_1",
            amount_centavos=paid_amt,
            channel=Channel.QR,
            payable_id=f"qr_{oid}_1",
            source="webhook",
            now_epoch=current_epoch,
            now_iso="2026-12-14T00:00:00Z",
            forced_review_reason=review_reason,
        )
        if status_target == OrderStatus.PARTIALLY_PAID:
            o_part = repo.get_order(o_prot.shop_domain, o_prot.shopify_order_id)
            assert o_part is not None
            att2 = make_attempt(
                attempt_id=f"att_{oid}_2",
                shopify_order_id=oid,
                requested_amount_centavos=25_000,
                expiration_seconds=300,
                expires_at_epoch=current_epoch + 300,
                idempotency_key=f"idem_{oid}_2",
            )
            o_part, att2 = repo.reserve_attempt(
                o_part.shop_domain, o_part.shopify_order_id, att2, o_part.version, "2026-12-14T00:00:00Z"
            )
            att2 = repo.transition_attempt_to_in_flight(
                o_part.shop_domain, o_part.shopify_order_id, att2.attempt_id, att2.version, "2026-12-14T00:00:00Z"
            )
            repo.transition_attempt_to_awaiting_payment(
                o_part.shop_domain,
                o_part.shopify_order_id,
                att2.attempt_id,
                att2.version,
                "2026-12-14T00:00:00Z",
                next_poll_at_epoch=current_epoch + 22,
                pey_qr_id=f"qr_{oid}_2",
                pey_payable_id=f"qr_{oid}_2",
            )

    # Advance 305s: past webview 300s TTL, before mobile_browser 540s and desktop_browser 900s.
    current_epoch += 305
    summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
    assert summary["expired_attempts"] == 2
    assert summary["cancelled_expired_orders"] == 1
    assert summary["restocked_orders"] == 1
    assert cancel_order_gids == ["gid://shopify/Order/7421"]

    assert repo.get_order("tienda-demo.myshopify.com", "7421").status == OrderStatus.EXPIRED  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "7421").shopify_restock_status == "RESTOCKED"  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "7422").status == OrderStatus.CODI_ISSUED  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "7423").status == OrderStatus.CODI_ISSUED  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "7424").status == OrderStatus.PAID  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "7425").status == OrderStatus.PARTIALLY_PAID  # type: ignore[union-attr]
    assert repo.get_order("tienda-demo.myshopify.com", "7426").status == OrderStatus.NEEDS_REVIEW  # type: ignore[union-attr]


def test_by_order_lookup_requires_verified_shopify_session_token(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    now_epoch = 1_770_000_000
    shop_domain = "tienda-demo.myshopify.com"
    order_id = "5001001"
    repo.create_order(
        make_order(
            shop_domain=shop_domain,
            shopify_order_id=order_id,
            order_token="tok_secret_5001001",
            expected_amount_centavos=42000,
        )
    )
    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        now_epoch=now_epoch,
    )

    def _by_order_event(headers: dict[str, str], *, query_shop: str = shop_domain) -> dict[str, Any]:
        return {
            "version": "2.0",
            "requestContext": {
                "http": {"method": "GET", "path": f"/checkout/session/by-order/{order_id}"}
            },
            "rawPath": f"/checkout/session/by-order/{order_id}",
            "pathParameters": {"shopify_order_id": order_id},
            "queryStringParameters": {"shop_domain": query_shop},
            "headers": headers,
        }

    # 1. Missing Authorization header -> 401 and never exposes order_token.
    resp_missing = checkout_session_handler(_by_order_event({}), None, deps=deps)
    assert resp_missing["statusCode"] == 401
    assert "order_token" not in json.loads(resp_missing["body"])

    # 2. Non-Bearer / malformed JWT / alg=none -> 401.
    for bad_header in (
        "Basic dXNlcjpwYXNz",
        "Bearer not-a-jwt",
        "Bearer "
        + sign_shopify_session_token(
            client_secret=synthetic_secrets["shopify_app_client_secret"],
            client_id=synthetic_secrets["shopify_app_client_id"],
            shop_domain=shop_domain,
            sub=order_id,
            exp=now_epoch + 60,
            nbf=now_epoch,
            alg="none",
        ),
    ):
        resp_bad = checkout_session_handler(
            _by_order_event({"Authorization": bad_header}), None, deps=deps
        )
        assert resp_bad["statusCode"] == 401
        assert "order_token" not in json.loads(resp_bad["body"])

    # 3. Invalid signature -> 401.
    wrong_sig_jwt = sign_shopify_session_token(
        client_secret="wrong-shopify-client-secret",
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain=shop_domain,
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch + 60,
        nbf=now_epoch,
    )
    resp_wrong_sig = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {wrong_sig_jwt}"}), None, deps=deps
    )
    assert resp_wrong_sig["statusCode"] == 401
    assert "order_token" not in json.loads(resp_wrong_sig["body"])

    # 4. Expired JWT (beyond 30s clock skew) -> 401.
    expired_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain=shop_domain,
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch - 31,
        nbf=now_epoch - 120,
    )
    resp_expired = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {expired_jwt}"}), None, deps=deps
    )
    assert resp_expired["statusCode"] == 401
    assert "order_token" not in json.loads(resp_expired["body"])

    # 5. Not-yet-valid JWT (nbf beyond 30s clock skew) -> 401.
    future_nbf_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain=shop_domain,
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch + 120,
        nbf=now_epoch + 31,
    )
    resp_nbf = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {future_nbf_jwt}"}), None, deps=deps
    )
    assert resp_nbf["statusCode"] == 401
    assert "order_token" not in json.loads(resp_nbf["body"])

    # 6. Wrong aud (different Shopify app client ID) -> 401.
    wrong_aud_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id="other-app-client-id",
        shop_domain=shop_domain,
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch + 60,
        nbf=now_epoch,
    )
    resp_aud = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {wrong_aud_jwt}"}), None, deps=deps
    )
    assert resp_aud["statusCode"] == 401
    assert "order_token" not in json.loads(resp_aud["body"])

    # 7. Mismatched shop_domain in dest or iss -> 403.
    wrong_shop_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain="otra-tienda.myshopify.com",
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch + 60,
        nbf=now_epoch,
    )
    resp_wrong_shop = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {wrong_shop_jwt}"}), None, deps=deps
    )
    assert resp_wrong_shop["statusCode"] == 403
    assert "order_token" not in json.loads(resp_wrong_shop["body"])

    evil_shop = "evil-shop.myshopify.com"
    wrong_iss_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain=shop_domain,
        iss=f"https://{evil_shop}/admin",
        dest=f"https://{shop_domain}",
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch + 60,
        nbf=now_epoch,
    )
    resp_wrong_iss = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {wrong_iss_jwt}"}), None, deps=deps
    )
    assert resp_wrong_iss["statusCode"] == 403
    assert "order_token" not in json.loads(resp_wrong_iss["body"])

    # 8. Mismatched order ID or customer-only sub without order claim -> 403.
    customer_issuer_host = "shopify.com"
    for unbound_token in (
        sign_shopify_session_token(
            client_secret=synthetic_secrets["shopify_app_client_secret"],
            client_id=synthetic_secrets["shopify_app_client_id"],
            shop_domain=shop_domain,
            sub="gid://shopify/Order/9999999",
            exp=now_epoch + 60,
            nbf=now_epoch,
        ),
        sign_shopify_session_token(
            client_secret=synthetic_secrets["shopify_app_client_secret"],
            client_id=synthetic_secrets["shopify_app_client_id"],
            shop_domain=shop_domain,
            iss=f"https://{customer_issuer_host}/123456/account",
            sub="gid://shopify/Customer/42",
            exp=now_epoch + 60,
            nbf=now_epoch,
        ),
        sign_shopify_session_token(
            client_secret=synthetic_secrets["shopify_app_client_secret"],
            client_id=synthetic_secrets["shopify_app_client_id"],
            shop_domain=shop_domain,
            iss=f"https://{customer_issuer_host}/123456/account",
            sub="gid://shopify/Customer/42",
            order_id="gid://shopify/Order/9999999",
            exp=now_epoch + 60,
            nbf=now_epoch,
        ),
    ):
        resp_order_mismatch = checkout_session_handler(
            _by_order_event({"Authorization": f"Bearer {unbound_token}"}), None, deps=deps
        )
        assert resp_order_mismatch["statusCode"] == 403
        assert "order_token" not in json.loads(resp_order_mismatch["body"])

    # 9. Valid signed Shopify session token (with trailing slash in dest and within 30s clock skew) -> 200.
    valid_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain=shop_domain,
        dest=f"https://{shop_domain}/",
        sub=f"gid://shopify/Order/{order_id}",
        exp=now_epoch - 15,  # within 30s skew
        nbf=now_epoch + 15,  # within 30s skew
    )
    resp_ok = checkout_session_handler(
        _by_order_event({"authorization": f"Bearer {valid_jwt}"}), None, deps=deps
    )
    assert resp_ok["statusCode"] == 200
    body_ok = json.loads(resp_ok["body"])
    assert body_ok["order_token"] == "tok_secret_5001001"
    assert body_ok["shopify_order_id"] == order_id

    # 10. Valid customer-account session token with shopify.com issuer + matching order_id claim -> 200.
    customer_acct_jwt = sign_shopify_session_token(
        client_secret=synthetic_secrets["shopify_app_client_secret"],
        client_id=synthetic_secrets["shopify_app_client_id"],
        shop_domain=shop_domain,
        iss=f"https://{customer_issuer_host}/123456/account",
        dest=f"https://{shop_domain}",
        sub="gid://shopify/Customer/42",
        order_id=f"gid://shopify/Order/{order_id}",
        exp=now_epoch + 60,
        nbf=now_epoch,
    )
    resp_cust_ok = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {customer_acct_jwt}"}), None, deps=deps
    )
    assert resp_cust_ok["statusCode"] == 200
    assert json.loads(resp_cust_ok["body"])["order_token"] == "tok_secret_5001001"

    # 11. Unconfigured app client secret fails closed with 401.
    unconfigured_deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        now_epoch_fn=lambda: now_epoch,
    )
    resp_unconf = checkout_session_handler(
        _by_order_event({"Authorization": f"Bearer {valid_jwt}"}), None, deps=unconfigured_deps
    )
    assert resp_unconf["statusCode"] == 401
    assert "order_token" not in json.loads(resp_unconf["body"])


def test_fallback_order_tokens_are_random_and_reject_offline_sha256_forgeries(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    from shopify_codi.shopify.webhooks import parse_draft_orders_create, parse_orders_create

    def pey_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"id": "qr_rand_1", "qrString": "CODI_RAND_QR"})

    deps = _make_deps(
        repo=repo,
        settings=settings,
        synthetic_secrets=synthetic_secrets,
        pey_transport=httpx.MockTransport(pey_handler),
    )
    secret = synthetic_secrets["shopify_webhook_secret"]
    shop_domain = "tienda.myshopify.com"
    draft_id = 987654321
    order_id = 5551234

    draft_payload = {
        "id": draft_id,
        "name": f"#D{draft_id}",
        "currency": "MXN",
        "total_price": "400.00",
    }
    order_payload = {
        "id": order_id,
        "name": f"#{order_id}",
        "currency": "MXN",
        "financial_status": "pending",
        "total_price": "350.00",
    }

    # Repeated parsing of identical tokenless payloads must yield distinct random tokens.
    parsed_order_a = parse_orders_create(order_payload, shop_domain)
    parsed_order_b = parse_orders_create(order_payload, shop_domain)
    assert parsed_order_a.order_token != parsed_order_b.order_token
    assert parsed_order_a.order_token.startswith("tok_")
    assert len(parsed_order_a.order_token.removeprefix("tok_")) >= 32

    parsed_draft_a = parse_draft_orders_create(draft_payload, shop_domain)
    parsed_draft_b = parse_draft_orders_create(draft_payload, shop_domain)
    assert parsed_draft_a.order_token != parsed_draft_b.order_token
    assert parsed_draft_a.order_token.startswith("dtok_")
    assert len(parsed_draft_a.order_token.removeprefix("dtok_")) >= 32

    forged_draft_token = (
        "dtok_" + hashlib.sha256(f"{shop_domain}:draft_{draft_id}".encode()).hexdigest()[:24]
    )
    forged_order_token = (
        "tok_" + hashlib.sha256(f"{shop_domain}:{order_id}".encode()).hexdigest()[:24]
    )

    draft_raw = json.dumps(draft_payload).encode("utf-8")
    draft_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/draft-orders-create",
            body=draft_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(draft_raw, secret),
                "x-shopify-shop-domain": shop_domain,
                "x-shopify-topic": "draft_orders/create",
                "x-shopify-webhook-id": "wh_rand_draft_1",
            },
        ),
        None,
        deps=deps,
    )
    assert draft_resp["statusCode"] == 200
    draft_token = json.loads(draft_resp["body"])["order_token"]
    assert draft_token.startswith("dtok_")
    assert draft_token != forged_draft_token

    order_raw = json.dumps(order_payload).encode("utf-8")
    order_resp = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=order_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(order_raw, secret),
                "x-shopify-shop-domain": shop_domain,
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_rand_order_1",
            },
        ),
        None,
        deps=deps,
    )
    assert order_resp["statusCode"] == 200
    order_token = json.loads(order_resp["body"])["order_token"]
    assert order_token.startswith("tok_")
    assert order_token != forged_order_token

    # Offline-computed SHA-256 tokens must all return HTTP 404.
    assert (
        checkout_session_handler(
            _apigw_event(
                method="GET",
                path=f"/checkout/session/{forged_draft_token}",
                path_params={"order_token": forged_draft_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 404
    )
    assert (
        checkout_session_handler(
            _apigw_event(
                method="POST",
                path=f"/checkout/session/{forged_draft_token}/issue",
                body=json.dumps({"channel_override": "QR"}),
                path_params={"order_token": forged_draft_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 404
    )
    assert (
        checkout_session_handler(
            _apigw_event(
                method="GET",
                path=f"/checkout/session/{forged_order_token}",
                path_params={"order_token": forged_order_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 404
    )
    assert (
        checkout_session_handler(
            _apigw_event(
                method="POST",
                path=f"/checkout/session/{forged_order_token}/issue",
                body=json.dumps({"channel_override": "QR"}),
                path_params={"order_token": forged_order_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 404
    )

    # Real generated tokens remain accessible for session lookup and CoDi attempt issuance.
    assert (
        checkout_session_handler(
            _apigw_event(
                method="GET",
                path=f"/checkout/session/{draft_token}",
                path_params={"order_token": draft_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 200
    )
    assert (
        checkout_session_handler(
            _apigw_event(
                method="POST",
                path=f"/checkout/session/{draft_token}/issue",
                body=json.dumps({"channel_override": "QR"}),
                path_params={"order_token": draft_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 201
    )
    assert (
        checkout_session_handler(
            _apigw_event(
                method="GET",
                path=f"/checkout/session/{order_token}",
                path_params={"order_token": order_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 200
    )


def test_duplicate_tokenless_webhooks_preserve_original_random_order_token(
    repo: DynamoRepository,
    settings: Settings,
    synthetic_secrets: dict[str, str],
) -> None:
    deps = _make_deps(repo=repo, settings=settings, synthetic_secrets=synthetic_secrets)
    secret = synthetic_secrets["shopify_webhook_secret"]
    shop_domain = "tienda.myshopify.com"

    # Duplicate orders/create with a different webhook ID returns the original stored token.
    order_raw = json.dumps(
        {
            "id": 5559001,
            "name": "#5559001",
            "currency": "MXN",
            "financial_status": "pending",
            "total_price": "275.00",
        }
    ).encode("utf-8")
    first_order = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=order_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(order_raw, secret),
                "x-shopify-shop-domain": shop_domain,
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_dup_order_1",
            },
        ),
        None,
        deps=deps,
    )
    assert first_order["statusCode"] == 200
    first_order_body = json.loads(first_order["body"])
    assert first_order_body["status"] == "created"
    original_order_token = first_order_body["order_token"]

    second_order = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/orders-create",
            body=order_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(order_raw, secret),
                "x-shopify-shop-domain": shop_domain,
                "x-shopify-topic": "orders/create",
                "x-shopify-webhook-id": "wh_dup_order_2",
            },
        ),
        None,
        deps=deps,
    )
    assert second_order["statusCode"] == 200
    second_order_body = json.loads(second_order["body"])
    assert second_order_body["status"] == "duplicate_order"
    assert second_order_body["order_token"] == original_order_token

    stored_order = repo.get_order(shop_domain, "5559001")
    assert stored_order is not None
    assert stored_order.order_token == original_order_token

    # Duplicate draft_orders/create with a different webhook ID returns the original stored token.
    draft_raw = json.dumps(
        {
            "id": 987659001,
            "name": "#D987659001",
            "currency": "MXN",
            "total_price": "425.00",
        }
    ).encode("utf-8")
    first_draft = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/draft-orders-create",
            body=draft_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(draft_raw, secret),
                "x-shopify-shop-domain": shop_domain,
                "x-shopify-topic": "draft_orders/create",
                "x-shopify-webhook-id": "wh_dup_draft_1",
            },
        ),
        None,
        deps=deps,
    )
    assert first_draft["statusCode"] == 200
    first_draft_body = json.loads(first_draft["body"])
    assert first_draft_body["status"] == "created"
    original_draft_token = first_draft_body["order_token"]

    second_draft = orders_create_handler(
        _apigw_event(
            method="POST",
            path="/webhooks/shopify/draft-orders-create",
            body=draft_raw,
            headers={
                "x-shopify-hmac-sha256": sign_shopify_hmac(draft_raw, secret),
                "x-shopify-shop-domain": shop_domain,
                "x-shopify-topic": "draft_orders/create",
                "x-shopify-webhook-id": "wh_dup_draft_2",
            },
        ),
        None,
        deps=deps,
    )
    assert second_draft["statusCode"] == 200
    second_draft_body = json.loads(second_draft["body"])
    assert second_draft_body["status"] == "duplicate_order"
    assert second_draft_body["order_token"] == original_draft_token

    stored_draft = repo.get_order(shop_domain, "draft_987659001")
    assert stored_draft is not None
    assert stored_draft.order_token == original_draft_token
    assert (
        checkout_session_handler(
            _apigw_event(
                method="GET",
                path=f"/checkout/session/{original_draft_token}",
                path_params={"order_token": original_draft_token},
            ),
            None,
            deps=deps,
        )["statusCode"]
        == 200
    )

