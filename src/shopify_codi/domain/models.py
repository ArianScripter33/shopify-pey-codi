"""Core domain models, enums, integer-centavo helpers, and strict phone redaction."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from shopify_codi.domain.exceptions import ValidationError

_TEN_PLUS_DIGITS_RE = re.compile(r"\b\d{10,15}\b")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")


class OrderStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    CODI_ISSUED = "CODI_ISSUED"
    PARTIALLY_PAID = "PARTIALLY_PAID"
    PAID = "PAID"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"


class AttemptStatus(StrEnum):
    RESERVED = "RESERVED"
    IN_FLIGHT = "IN_FLIGHT"
    AWAITING_PAYMENT = "AWAITING_PAYMENT"
    OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"
    PAID = "PAID"
    FAILED_PRE_SEND = "FAILED_PRE_SEND"
    EXPIRED = "EXPIRED"
    SUPERSEDED = "SUPERSEDED"


class Channel(StrEnum):
    QR = "QR"
    PN = "PN"
    PAYMENT_LINK = "PAYMENT_LINK"
    SPEI_CLABE = "SPEI_CLABE"


class ShopifySyncStatus(StrEnum):
    NOT_READY = "NOT_READY"
    PENDING_SYNC = "PENDING_SYNC"
    SYNCING = "SYNCING"
    SYNCED = "SYNCED"
    SYNC_FAILED = "SYNC_FAILED"


class LedgerStatus(StrEnum):
    APPLIED = "APPLIED"
    IN_REVIEW = "IN_REVIEW"


class WebhookProcessingStatus(StrEnum):
    RECEIVED = "RECEIVED"
    PROCESSED = "PROCESSED"
    FAILED = "FAILED"


class WebhookProvider(StrEnum):
    SHOPIFY = "shopify"
    PEY = "pey"


def utc_now_iso() -> str:
    """Return current UTC timestamp formatted in ISO-8601 Z notation."""
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch_12d(epoch: int) -> str:
    """Zero-pad an epoch timestamp to 12 ASCII digits for lexicographic GSI2 sorting."""
    if isinstance(epoch, bool) or not isinstance(epoch, int):
        raise ValidationError("epoch must be an integer")
    return f"{max(0, epoch):012d}"


def amount_to_centavos(
    value: Decimal | int | str | float,
    *,
    require_positive: bool = True,
) -> int:
    """Convert a monetary MXN peso amount into exact integer centavos using Decimal."""
    if isinstance(value, bool):
        raise ValidationError("Boolean values are not valid monetary amounts")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise ValidationError("Invalid monetary amount format") from exc

    if not dec.is_finite():
        raise ValidationError("Monetary amount must be finite")

    scaled = dec * Decimal(100)
    if scaled != scaled.to_integral_value():
        raise ValidationError("Monetary amount cannot have sub-centavo precision")

    centavos = int(scaled)
    if require_positive and centavos <= 0:
        raise ValidationError("Monetary amount must be strictly greater than zero")
    if not require_positive and centavos < 0:
        raise ValidationError("Monetary amount cannot be negative")
    return centavos


def centavos_to_pesos_decimal(centavos: int, *, require_positive: bool = True) -> Decimal:
    """Convert integer centavos to a 2-decimal-place MXN Decimal."""
    if isinstance(centavos, bool) or not isinstance(centavos, int):
        raise ValidationError("centavos must be an integer")
    if require_positive and centavos <= 0:
        raise ValidationError("centavos must be strictly positive")
    if not require_positive and centavos < 0:
        raise ValidationError("centavos cannot be negative")
    return (Decimal(centavos) / Decimal(100)).quantize(Decimal("0.01"))


def centavos_to_pesos_float(centavos: int) -> float:
    """Convert positive integer centavos to a float strictly for Pey JSON transport."""
    return float(centavos_to_pesos_decimal(centavos, require_positive=True))


def normalize_mx_phone_10d(phone: str) -> str:
    """Validate and normalize a Mexican 10-digit ASCII phone number in memory only."""
    if not isinstance(phone, str):
        raise ValidationError("Phone number must be a string")
    stripped = re.sub(r"[\s\-\(\)\+]+", "", phone.strip())
    if not stripped.isascii() or not stripped.isdigit():
        raise ValidationError("Phone number must contain ASCII digits only")
    if len(stripped) == 13 and stripped.startswith("521"):
        stripped = stripped[3:]
    elif len(stripped) == 12 and stripped.startswith("52"):
        stripped = stripped[2:]
    if len(stripped) != 10 or not stripped.isdigit():
        raise ValidationError("Phone number must normalize to exactly 10 MX digits")
    return stripped


def redact_phone(text: str | None) -> str:
    """Redact any 10-15 digit phone-like sequences from diagnostic strings."""
    if not text:
        return ""
    return _TEN_PLUS_DIGITS_RE.sub("[REDACTED_PHONE]", text)


def sanitize_concept(concept: str, *, max_length: int = 40) -> str:
    """Sanitize CoDi concept text: remove control chars, redact phone numbers, clamp length."""
    cleaned = _CONTROL_CHARS_RE.sub(" ", concept or "").strip()
    cleaned = redact_phone(cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if not cleaned:
        return "Pago CoDi"
    return cleaned[:max_length]


def _reject_raw_phone_fields(data: Any) -> Any:
    if isinstance(data, dict):
        forbidden = {"phone", "phone_number", "phonenumber"}
        present = forbidden.intersection({str(k).lower() for k in data})
        if present:
            raise ValidationError("Raw phone numbers must never be stored in domain/storage models")
    return data


def make_order_pk(shop_domain: str, shopify_order_id: str) -> str:
    return f"MERCHANT#{shop_domain}#ORDER#{shopify_order_id}"


def make_attempt_sk(attempt_id: str) -> str:
    return f"ATTEMPT#{attempt_id}"


def make_order_token_gsi1pk(order_token: str) -> str:
    return f"ORDER_TOKEN#{order_token}"


def make_payable_gsi1pk(payable_id: str) -> str:
    return f"PEY_PAYABLE#{payable_id}"


def make_tx_gsi1pk(transaction_id: str) -> str:
    return f"PEY_TX#{transaction_id}"


def make_payment_link_gsi1pk(payment_link_id: str) -> str:
    return f"PEY_PAYMENT_LINK#{payment_link_id}"


def make_merchant_config_pk(shop_domain: str) -> str:
    return f"MERCHANT#{shop_domain}#CONFIG"


def make_tx_ledger_pk(transaction_id: str) -> str:
    return f"PEY_TX#{transaction_id}"


def make_webhook_pk(provider: WebhookProvider | str, delivery_id: str) -> str:
    prov = provider.value if isinstance(provider, WebhookProvider) else str(provider)
    return f"WEBHOOK#{prov}#{delivery_id}"


class PaymentRecord(BaseModel):
    """Immutable record of a verified CoDi payment applied to an Order."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(min_length=1)
    amount_centavos: int = Field(gt=0)
    tip_amount_centavos: int = Field(default=0, ge=0)
    channel: Channel
    payable_id: str = Field(min_length=1)
    source: Literal["webhook", "poll"]
    applied_at: str = Field(min_length=1)


class Order(BaseModel):
    """Single-table Order entity (PK=MERCHANT#<shop>#ORDER#<order_id>, SK=META)."""

    model_config = ConfigDict(extra="ignore")

    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    shopify_order_gid: str | None = None
    shopify_draft_order_gid: str | None = None
    order_name: str = Field(min_length=1)
    order_token: str = Field(min_length=1)
    currency: Literal["MXN"] = "MXN"
    expected_amount_centavos: int = Field(gt=0)
    paid_amount_centavos: int = Field(default=0, ge=0)
    status: OrderStatus = OrderStatus.PENDING_PAYMENT
    version: int = Field(default=1, ge=1)
    payments: list[PaymentRecord] = Field(default_factory=list)
    active_attempt_id: str | None = None

    shopify_sync_status: ShopifySyncStatus = ShopifySyncStatus.NOT_READY
    shopify_sync_attempts: int = Field(default=0, ge=0)
    shopify_sync_lease_until_epoch: int | None = None
    shopify_marked_paid: bool = False
    shopify_mark_paid_at: str | None = None
    shopify_restock_status: Literal[
        "NONE", "PENDING_RESTOCK", "RESTOCKED", "RESTOCK_FAILED"
    ] = "NONE"
    receipt_notified: bool = False

    device_surface: str = "mobile_browser"
    has_valid_phone: bool = False
    order_flow: str = "post_checkout_pending"
    vertical: str = "general"
    review_reason: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="before")
    @classmethod
    def _guard_no_phone(cls, data: Any) -> Any:
        return _reject_raw_phone_fields(data)

    @property
    def pk(self) -> str:
        return make_order_pk(self.shop_domain, self.shopify_order_id)

    @property
    def sk(self) -> str:
        return "META"

    @property
    def remaining_amount_centavos(self) -> int:
        return max(0, self.expected_amount_centavos - self.paid_amount_centavos)


class Attempt(BaseModel):
    """CoDi payment attempt entity (PK=MERCHANT#<shop>#ORDER#<order_id>, SK=ATTEMPT#<id>)."""

    model_config = ConfigDict(extra="ignore")

    attempt_id: str = Field(min_length=1)
    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    channel: Channel
    requested_amount_centavos: int = Field(gt=0)
    status: AttemptStatus = AttemptStatus.RESERVED
    pey_qr_id: str | None = None
    pey_codi_id: str | None = None
    pey_transaction_id: str | None = None
    pey_payable_id: str | None = None
    pey_payment_link_id: str | None = None
    payment_link_url: str | None = None
    is_multiple_payments: bool = False
    has_tip: bool = False
    reconcile_schedule_name: str | None = None
    fallback_rail: str | None = None
    qr_string: str | None = None
    expiration_seconds: int = Field(gt=0)
    expires_at_epoch: int = Field(gt=0)
    next_poll_at_epoch: int | None = None
    poll_count: int = Field(default=0, ge=0)
    idempotency_key: str = Field(min_length=1)
    version: int = Field(default=1, ge=1)
    failure_reason: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="before")
    @classmethod
    def _guard_no_phone(cls, data: Any) -> Any:
        return _reject_raw_phone_fields(data)

    @property
    def pk(self) -> str:
        return make_order_pk(self.shop_domain, self.shopify_order_id)

    @property
    def sk(self) -> str:
        return make_attempt_sk(self.attempt_id)


class PeyTransactionLedger(BaseModel):
    """Immutable Pey transaction deduplication ledger (PK=PEY_TX#<tx_id>, SK=LEDGER)."""

    model_config = ConfigDict(extra="ignore")

    transaction_id: str = Field(min_length=1)
    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    payable_id: str = Field(min_length=1)
    amount_centavos: int = Field(gt=0)
    currency: Literal["MXN"] = "MXN"
    ledger_status: LedgerStatus
    review_reason: str | None = None
    first_seen_source: Literal["webhook", "poll"]
    created_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="before")
    @classmethod
    def _guard_no_phone(cls, data: Any) -> Any:
        return _reject_raw_phone_fields(data)

    @property
    def pk(self) -> str:
        return make_tx_ledger_pk(self.transaction_id)

    @property
    def sk(self) -> str:
        return "LEDGER"


class WebhookInbox(BaseModel):
    """Webhook inbox deduplication & lease record (PK=WEBHOOK#<provider>#<delivery_id>, SK=INBOX)."""

    model_config = ConfigDict(extra="ignore")

    provider: WebhookProvider
    delivery_id: str = Field(min_length=1)
    payload_sha256: str = Field(min_length=64, max_length=64)
    event_type: str = Field(min_length=1)
    processing_status: WebhookProcessingStatus = WebhookProcessingStatus.RECEIVED
    locked_until_epoch: int = Field(ge=0)
    received_at: str = Field(default_factory=utc_now_iso)
    ttl_epoch: int = Field(gt=0)
    error_message: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _guard_no_phone(cls, data: Any) -> Any:
        return _reject_raw_phone_fields(data)

    @property
    def pk(self) -> str:
        return make_webhook_pk(self.provider, self.delivery_id)

    @property
    def sk(self) -> str:
        return "INBOX"


class MerchantSecrets(BaseModel):
    """Decrypted per-merchant credentials held in memory only (5-minute TTL cache)."""

    model_config = ConfigDict(extra="ignore")

    shop_domain: str = Field(min_length=1)
    pey_api_key: str = Field(default="")
    pey_webhook_secret: str = Field(default="")
    shopify_webhook_secret: str = Field(default="")
    shopify_admin_token: str = Field(default="")
    shopify_app_client_id: str = Field(default="")
    shopify_app_client_secret: str = Field(default="")
    pey_bank_account_id: str | None = None
    allow_test_account_null_id: bool = False
    receipt_webhook_url: str | None = None
    spei_clabe: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _guard_no_phone(cls, data: Any) -> Any:
        return _reject_raw_phone_fields(data)


class EncryptedMerchantConfig(BaseModel):
    """KMS envelope-encrypted merchant credentials stored in DynamoDB."""

    model_config = ConfigDict(extra="ignore")

    shop_domain: str = Field(min_length=1)
    kms_key_id: str = Field(min_length=1)
    encrypted_data_key_b64: str = Field(min_length=1)
    nonce_b64: str = Field(min_length=1)
    ciphertext_b64: str = Field(min_length=1)
    config_version: int = Field(default=1, ge=1)
    updated_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="before")
    @classmethod
    def _guard_no_phone(cls, data: Any) -> Any:
        return _reject_raw_phone_fields(data)

    @property
    def pk(self) -> str:
        return make_merchant_config_pk(self.shop_domain)

    @property
    def sk(self) -> str:
        return "SECRETS"
