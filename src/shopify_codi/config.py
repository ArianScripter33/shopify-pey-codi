"""Typed configuration loaded from environment variables without hardcoded secrets."""

from __future__ import annotations

import os
from collections.abc import Mapping

from pydantic import BaseModel, Field

from shopify_codi.domain.policy_interface import (
    BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
    CNBV_MTU_ADVISORY_CENTAVOS,
)


def _parse_bool(raw: str | None, default: bool = False) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int(raw: str | None, default: int) -> int:
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


def _parse_float(raw: str | None, default: float) -> float:
    if raw is None or not raw.strip():
        return default
    return float(raw.strip())


class Settings(BaseModel):
    """Runtime settings for the Shopify CoDi-via-Pey connector."""

    dynamodb_table_name: str = Field(default="ShopifyCodiTable", min_length=1)
    aws_region: str = Field(default="us-east-1", min_length=1)
    pey_base_url: str = Field(default="https://api.pey.mx", min_length=1)
    pey_bank_account_id: str | None = Field(default=None)
    shopify_api_version: str = Field(default="2026-10", min_length=1)
    allow_test_account_null_id: bool = Field(default=False)
    overpayment_tolerance_centavos: int = Field(default=0, ge=0)

    kms_key_arn: str = Field(default="")
    secret_cache_ttl_seconds: int = Field(default=300, ge=0)
    scheduler_group_name: str = Field(default="")
    scheduler_target_lambda_arn: str = Field(default="")
    scheduler_role_arn: str = Field(default="")
    auto_cancel_expired_orders: bool = Field(default=True)
    enable_payment_link_fallback: bool = Field(default=True)
    allow_above_codi_cap_override: bool = Field(default=False)
    codi_cap_centavos: int = Field(default=BANXICO_CODI_REGULATORY_CAP_CENTAVOS, gt=0)
    mtu_advisory_centavos: int = Field(default=CNBV_MTU_ADVISORY_CENTAVOS, ge=0)
    fallback_spei_clabe: str | None = Field(default=None)
    max_tip_centavos: int = Field(default=0, ge=0)
    receipt_webhook_url: str | None = Field(default=None)

    pey_api_key_secret_arn: str = Field(default="")
    pey_webhook_secret_arn: str = Field(default="")
    shopify_webhook_secret_arn: str = Field(default="")
    shopify_admin_token_secret_arn: str = Field(default="")
    shopify_app_client_id: str = Field(default="")
    shopify_app_client_secret_arn: str = Field(default="")
    session_token_clock_skew_seconds: int = Field(default=30, ge=0)

    pey_api_timeout_seconds: float = Field(default=8.0, gt=0)
    shopify_api_timeout_seconds: float = Field(default=8.0, gt=0)
    default_qr_expiration_seconds: int = Field(default=900, ge=60)
    default_pn_expiration_seconds: int = Field(default=360, ge=360)
    webhook_lease_seconds: int = Field(default=30, ge=5)
    shopify_sync_lease_seconds: int = Field(default=60, ge=10)
    webhook_inbox_ttl_seconds: int = Field(default=2592000, ge=60)

    enable_3arm_routing: bool = Field(default=False)
    bandit_gross_margin: float = Field(default=0.40, gt=0.0, le=1.0)
    bandit_reference_psp_fee_mxn: float = Field(default=8.12, ge=0.0)
    bandit_d_star_tighten_threshold: float = Field(default=0.02, gt=0.0)
    enable_bulk_coalescing: bool = Field(default=True)
    coalesce_window_seconds: int = Field(default=15, ge=0)
    coalesce_min_batch_size: int = Field(default=2, ge=2)
    coalesce_max_pages: int = Field(default=5, ge=1)
    adaptive_hold_ttl_enabled: bool = Field(default=True)
    webview_qr_expiration_seconds: int = Field(default=300, ge=60)
    mobile_browser_qr_expiration_seconds: int = Field(default=540, ge=60)
    desktop_qr_expiration_seconds: int = Field(default=900, ge=60)
    payment_link_expiration_seconds: int = Field(default=900, ge=60)

    @property
    def effective_bank_account_id(self) -> str | None:
        if self.pey_bank_account_id is None:
            return None
        cleaned = self.pey_bank_account_id.strip()
        if not cleaned or cleaned.lower() == "default":
            return None
        return cleaned

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        source = os.environ if env is None else env
        return cls(
            dynamodb_table_name=source.get("DYNAMODB_TABLE_NAME", "ShopifyCodiTable"),
            aws_region=source.get("AWS_REGION", source.get("AWS_DEFAULT_REGION", "us-east-1")),
            pey_base_url=source.get("PEY_BASE_URL", "https://api.pey.mx").rstrip("/"),
            pey_bank_account_id=source.get("PEY_BANK_ACCOUNT_ID") or None,
            shopify_api_version=source.get("SHOPIFY_API_VERSION", "2026-10"),
            allow_test_account_null_id=_parse_bool(
                source.get("ALLOW_TEST_ACCOUNT_NULL_ID"), default=False
            ),
            overpayment_tolerance_centavos=_parse_int(
                source.get("OVERPAYMENT_TOLERANCE_CENTAVOS"), default=0
            ),
            kms_key_arn=source.get("KMS_KEY_ARN", ""),
            secret_cache_ttl_seconds=_parse_int(
                source.get("SECRET_CACHE_TTL_SECONDS"), default=300
            ),
            scheduler_group_name=source.get("SCHEDULER_GROUP_NAME", ""),
            scheduler_target_lambda_arn=source.get("SCHEDULER_TARGET_LAMBDA_ARN", ""),
            scheduler_role_arn=source.get("SCHEDULER_ROLE_ARN", ""),
            auto_cancel_expired_orders=_parse_bool(
                source.get("AUTO_CANCEL_EXPIRED_ORDERS"), default=True
            ),
            enable_payment_link_fallback=_parse_bool(
                source.get("ENABLE_PAYMENT_LINK_FALLBACK"), default=True
            ),
            allow_above_codi_cap_override=_parse_bool(
                source.get("ALLOW_ABOVE_CODI_CAP_OVERRIDE"), default=False
            ),
            codi_cap_centavos=_parse_int(
                source.get("CODI_CAP_CENTAVOS"),
                default=BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
            ),
            mtu_advisory_centavos=_parse_int(
                source.get("MTU_ADVISORY_CENTAVOS"),
                default=CNBV_MTU_ADVISORY_CENTAVOS,
            ),
            fallback_spei_clabe=(source.get("FALLBACK_SPEI_CLABE") or "").strip() or None,
            max_tip_centavos=_parse_int(source.get("MAX_TIP_CENTAVOS"), default=0),
            receipt_webhook_url=(source.get("RECEIPT_WEBHOOK_URL") or "").strip() or None,
            pey_api_key_secret_arn=source.get("PEY_API_KEY_SECRET_ARN", ""),
            pey_webhook_secret_arn=source.get("PEY_WEBHOOK_SECRET_ARN", ""),
            shopify_webhook_secret_arn=source.get("SHOPIFY_WEBHOOK_SECRET_ARN", ""),
            shopify_admin_token_secret_arn=source.get("SHOPIFY_ADMIN_TOKEN_SECRET_ARN", ""),
            shopify_app_client_id=source.get("SHOPIFY_APP_CLIENT_ID", "").strip(),
            shopify_app_client_secret_arn=source.get("SHOPIFY_APP_CLIENT_SECRET_ARN", ""),
            session_token_clock_skew_seconds=_parse_int(
                source.get("SESSION_TOKEN_CLOCK_SKEW_SECONDS"), default=30
            ),
            pey_api_timeout_seconds=_parse_float(
                source.get("PEY_API_TIMEOUT_SECONDS"), default=8.0
            ),
            shopify_api_timeout_seconds=_parse_float(
                source.get("SHOPIFY_API_TIMEOUT_SECONDS"), default=8.0
            ),
            default_qr_expiration_seconds=_parse_int(
                source.get("DEFAULT_QR_EXPIRATION_SECONDS"), default=900
            ),
            default_pn_expiration_seconds=_parse_int(
                source.get("DEFAULT_PN_EXPIRATION_SECONDS"), default=360
            ),
            webhook_lease_seconds=_parse_int(source.get("WEBHOOK_LEASE_SECONDS"), default=30),
            shopify_sync_lease_seconds=_parse_int(
                source.get("SHOPIFY_SYNC_LEASE_SECONDS"), default=60
            ),
            webhook_inbox_ttl_seconds=_parse_int(
                source.get("WEBHOOK_INBOX_TTL_SECONDS"), default=2592000
            ),
            enable_3arm_routing=_parse_bool(
                source.get("ENABLE_3ARM_ROUTING"), default=False
            ),
            bandit_gross_margin=_parse_float(
                source.get("BANDIT_GROSS_MARGIN"), default=0.40
            ),
            bandit_reference_psp_fee_mxn=_parse_float(
                source.get("BANDIT_REFERENCE_PSP_FEE_MXN"), default=8.12
            ),
            bandit_d_star_tighten_threshold=_parse_float(
                source.get("BANDIT_D_STAR_TIGHTEN_THRESHOLD"), default=0.02
            ),
            enable_bulk_coalescing=_parse_bool(
                source.get("ENABLE_BULK_COALESCING"), default=True
            ),
            coalesce_window_seconds=_parse_int(
                source.get("COALESCE_WINDOW_SECONDS"), default=15
            ),
            coalesce_min_batch_size=_parse_int(
                source.get("COALESCE_MIN_BATCH_SIZE"), default=2
            ),
            coalesce_max_pages=_parse_int(
                source.get("COALESCE_MAX_PAGES"), default=5
            ),
            adaptive_hold_ttl_enabled=_parse_bool(
                source.get("ADAPTIVE_HOLD_TTL_ENABLED"), default=True
            ),
            webview_qr_expiration_seconds=_parse_int(
                source.get("WEBVIEW_QR_EXPIRATION_SECONDS"), default=300
            ),
            mobile_browser_qr_expiration_seconds=_parse_int(
                source.get("MOBILE_BROWSER_QR_EXPIRATION_SECONDS"), default=540
            ),
            desktop_qr_expiration_seconds=_parse_int(
                source.get("DESKTOP_QR_EXPIRATION_SECONDS"), default=900
            ),
            payment_link_expiration_seconds=_parse_int(
                source.get("PAYMENT_LINK_EXPIRATION_SECONDS"), default=900
            ),
        )
