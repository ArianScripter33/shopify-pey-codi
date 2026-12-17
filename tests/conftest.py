"""Shared moto DynamoDB fixtures, synthetic secrets, and domain factories."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from moto import mock_aws

from shopify_codi.config import Settings
from shopify_codi.domain.models import (
    Attempt,
    AttemptStatus,
    Channel,
    Order,
    OrderStatus,
)
from shopify_codi.storage.dynamo_repo import DynamoRepository

TEST_TABLE_NAME = "ShopifyCodiTable-Test"
TEST_REGION = "us-east-1"


@pytest.fixture(autouse=True)
def _isolated_aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ensure tests never touch real AWS credentials or live endpoints."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", TEST_REGION)


@pytest.fixture()
def synthetic_secrets() -> dict[str, str]:
    """Synthetic secrets for offline verification (never real credentials)."""
    raw_whsec_bytes = b"synthetic-pey-webhook-secret-32b"
    return {
        "shopify_webhook_secret": "synthetic-shopify-hmac-secret-test",
        "shopify_admin_token": "synthetic-shopify-admin-token-test",
        "shopify_app_client_id": "synthetic-shopify-client-id-test",
        "shopify_app_client_secret": "synthetic-shopify-client-secret-test",
        "pey_api_key": "synthetic-pey-api-key-test",
        "pey_webhook_secret": "whsec_" + base64.b64encode(raw_whsec_bytes).decode("ascii"),
    }


@pytest.fixture()
def settings() -> Settings:
    """Typed Settings fixture configured for local mock runs."""
    return Settings(
        dynamodb_table_name=TEST_TABLE_NAME,
        aws_region=TEST_REGION,
        pey_base_url="https://mock.pey.invalid",
        pey_bank_account_id="acct_synthetic_01",
        shopify_api_version="2026-10",
        allow_test_account_null_id=False,
        overpayment_tolerance_centavos=0,
    )


@pytest.fixture()
def dynamodb_client() -> Iterator[Any]:
    """Create a moto-backed DynamoDB client with the ShopifyCodiTable schema."""
    with mock_aws():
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
        client.update_time_to_live(
            TableName=TEST_TABLE_NAME,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl_epoch"},
        )
        yield client


@pytest.fixture()
def repo(dynamodb_client: Any) -> DynamoRepository:
    """Return a DynamoRepository bound to the moto test table."""
    return DynamoRepository(TEST_TABLE_NAME, client=dynamodb_client, region_name=TEST_REGION)


@pytest.fixture()
def kms_client(dynamodb_client: Any) -> Any:
    """Return a moto-backed KMS client sharing the active mock_aws context."""
    del dynamodb_client
    return boto3.client("kms", region_name=TEST_REGION)


@pytest.fixture()
def kms_key_id(kms_client: Any) -> str:
    """Create a synthetic symmetric KMS CMK inside the active moto context."""
    resp = kms_client.create_key(
        Description="Synthetic ShopifyCodi test CMK",
        KeyUsage="ENCRYPT_DECRYPT",
    )
    return str(resp["KeyMetadata"]["Arn"])


@pytest.fixture()
def scheduler_boto_client(dynamodb_client: Any) -> Any:
    """Return a moto-backed EventBridge Scheduler client with test schedule group."""
    del dynamodb_client
    client = boto3.client("scheduler", region_name=TEST_REGION)
    client.create_schedule_group(Name="ShopifyCodiReconcileGroup-Test")
    return client


def make_order(
    *,
    shop_domain: str = "tienda-demo.myshopify.com",
    shopify_order_id: str = "5001001",
    shopify_order_gid: str | None = "gid://shopify/Order/5001001",
    shopify_draft_order_gid: str | None = None,
    order_name: str = "#1001",
    order_token: str = "tok_order_5001001",
    expected_amount_centavos: int = 35000,
    paid_amount_centavos: int = 0,
    status: OrderStatus = OrderStatus.PENDING_PAYMENT,
    device_surface: str = "mobile_browser",
    has_valid_phone: bool = True,
    order_flow: str = "post_checkout_pending",
    vertical: str = "reposteria_encargos",
) -> Order:
    """Factory for synthetic Order domain models."""
    return Order(
        shop_domain=shop_domain,
        shopify_order_id=shopify_order_id,
        shopify_order_gid=shopify_order_gid,
        shopify_draft_order_gid=shopify_draft_order_gid,
        order_name=order_name,
        order_token=order_token,
        currency="MXN",
        expected_amount_centavos=expected_amount_centavos,
        paid_amount_centavos=paid_amount_centavos,
        status=status,
        device_surface=device_surface,
        has_valid_phone=has_valid_phone,
        order_flow=order_flow,
        vertical=vertical,
        created_at="2026-12-14T00:00:00Z",
        updated_at="2026-12-14T00:00:00Z",
    )


def make_attempt(
    *,
    attempt_id: str = "att_001",
    shop_domain: str = "tienda-demo.myshopify.com",
    shopify_order_id: str = "5001001",
    channel: Channel = Channel.QR,
    requested_amount_centavos: int = 35000,
    status: AttemptStatus = AttemptStatus.RESERVED,
    expiration_seconds: int = 900,
    expires_at_epoch: int = 1797207300,
    idempotency_key: str = "idem_att_001",
) -> Attempt:
    """Factory for synthetic Attempt domain models."""
    return Attempt(
        attempt_id=attempt_id,
        shop_domain=shop_domain,
        shopify_order_id=shopify_order_id,
        channel=channel,
        requested_amount_centavos=requested_amount_centavos,
        status=status,
        expiration_seconds=expiration_seconds,
        expires_at_epoch=expires_at_epoch,
        idempotency_key=idempotency_key,
        created_at="2026-12-14T00:00:00Z",
        updated_at="2026-12-14T00:00:00Z",
    )


def sign_shopify_session_token(
    *,
    client_secret: str,
    client_id: str,
    shop_domain: str,
    sub: str | None = None,
    order_id: str | None = None,
    iss: str | None = None,
    dest: str | None = None,
    exp: int | None = None,
    nbf: int | None = None,
    iat: int | None = None,
    alg: str = "HS256",
    extra_claims: dict[str, Any] | None = None,
) -> str:
    """Mint a signed HS256 Shopify UI Extension session token JWT for offline tests."""
    now = int(time.time())
    header = {"alg": alg, "typ": "JWT"}
    payload: dict[str, Any] = {
        "iss": iss if iss is not None else f"https://{shop_domain}/admin",
        "dest": dest if dest is not None else f"https://{shop_domain}",
        "aud": client_id,
        "iat": iat if iat is not None else now,
        "nbf": nbf if nbf is not None else now,
        "exp": exp if exp is not None else now + 60,
    }
    if sub is not None:
        payload["sub"] = sub
    if order_id is not None:
        payload["order_id"] = order_id
    if extra_claims:
        payload.update(extra_claims)

    def _b64u(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

    h_b64 = _b64u(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p_b64 = _b64u(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    sig = hmac.new(
        client_secret.encode("utf-8"),
        f"{h_b64}.{p_b64}".encode("ascii"),
        hashlib.sha256,
    ).digest()
    return f"{h_b64}.{p_b64}.{_b64u(sig)}"


def clear_aws_env_vars_for_cdk() -> dict[str, str | None]:
    """Helper used if needed to snapshot env."""
    return {k: os.environ.get(k) for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")}
