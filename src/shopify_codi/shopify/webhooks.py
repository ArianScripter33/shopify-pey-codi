"""Shopify Custom App webhook raw-byte extraction, HMAC-SHA256 verification, and parsers."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
from collections.abc import Mapping
from typing import Any, Literal

from pydantic import BaseModel, Field

from shopify_codi.domain.exceptions import InvalidWebhookSignatureError, ValidationError
from shopify_codi.domain.models import (
    amount_to_centavos,
    normalize_mx_phone_10d,
    redact_phone,
)

_ELIGIBLE_FINANCIAL_STATUSES = frozenset({"pending", "authorized", "partially_paid"})
_ALLOWED_SURFACES = frozenset({"mobile_inapp_webview", "mobile_browser", "desktop_browser"})


class ParsedOrderCreate(BaseModel):
    """Sanitized order creation payload extracted from Shopify `orders/create`."""

    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    shopify_order_gid: str = Field(min_length=1)
    shopify_draft_order_gid: str | None = None
    order_name: str = Field(min_length=1)
    order_token: str = Field(min_length=1)
    currency: Literal["MXN"] = "MXN"
    expected_amount_centavos: int = Field(gt=0)
    financial_status: str = Field(min_length=1)
    device_surface: str = Field(default="mobile_browser", min_length=1)
    has_valid_phone: bool = False
    order_flow: str = Field(default="post_checkout_pending", min_length=1)
    vertical: str = Field(default="general", min_length=1)


class ParsedDraftOrderCreate(BaseModel):
    """Sanitized draft-order payload extracted from Shopify `draft_orders/create`."""

    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    linked_order_id: str | None = None
    shopify_draft_order_gid: str = Field(min_length=1)
    order_name: str = Field(min_length=1)
    order_token: str = Field(min_length=1)
    currency: Literal["MXN"] = "MXN"
    expected_amount_centavos: int = Field(gt=0)
    device_surface: str = Field(default="mobile_browser", min_length=1)
    has_valid_phone: bool = False
    order_flow: str = Field(default="draft_order_invoice", min_length=1)
    vertical: str = Field(default="general", min_length=1)


class ParsedOrderCancel(BaseModel):
    """Sanitized order cancellation payload extracted from Shopify `orders/cancelled`."""

    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    cancel_reason: str | None = None


def extract_raw_body_and_headers(event: Mapping[str, Any]) -> tuple[bytes, dict[str, str]]:
    """Normalize API Gateway headers case-insensitively and return exact raw body bytes."""
    raw_headers = event.get("headers") or {}
    normalized_headers = {
        str(k).strip().lower(): str(v)
        for k, v in raw_headers.items()
        if k is not None and v is not None
    }

    body = event.get("body")
    if body is None:
        raw_body = b""
    elif isinstance(body, (bytes, bytearray)):
        raw_body = bytes(body)
    elif isinstance(body, str):
        if event.get("isBase64Encoded"):
            try:
                raw_body = base64.b64decode(body, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise ValidationError("Invalid base64-encoded webhook body") from exc
        else:
            raw_body = body.encode("utf-8")
    else:
        raise ValidationError("Unsupported webhook body type")

    return raw_body, normalized_headers


def verify_shopify_hmac(raw_body: bytes, hmac_header: str | None, secret: str) -> None:
    """Verify Shopify X-Shopify-Hmac-Sha256 signature over exact raw body bytes."""
    if not hmac_header or not hmac_header.strip():
        raise InvalidWebhookSignatureError("Missing X-Shopify-Hmac-Sha256 header")
    if not secret:
        raise InvalidWebhookSignatureError("Missing Shopify webhook secret")

    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).digest()
    expected_b64 = base64.b64encode(digest)
    try:
        provided_bytes = hmac_header.strip().encode("ascii")
    except UnicodeEncodeError as exc:
        raise InvalidWebhookSignatureError("Invalid Shopify webhook HMAC signature") from exc
    if not hmac.compare_digest(expected_b64, provided_bytes):
        raise InvalidWebhookSignatureError("Invalid Shopify webhook HMAC signature")


def extract_shopify_headers(headers: Mapping[str, str]) -> tuple[str, str, str]:
    """Extract and validate required Shopify webhook headers (already lowercased)."""
    shop_domain = (headers.get("x-shopify-shop-domain") or "").strip().lower()
    topic = (headers.get("x-shopify-topic") or "").strip().lower()
    webhook_id = (headers.get("x-shopify-webhook-id") or "").strip()
    if not shop_domain or not topic or not webhook_id:
        raise ValidationError(
            "Missing required Shopify headers: x-shopify-shop-domain, x-shopify-topic, x-shopify-webhook-id"
        )
    return shop_domain, topic, webhook_id


def _deterministic_order_token(shop_domain: str, entity_id: str, prefix: str = "tok") -> str:
    digest = hashlib.sha256(f"{shop_domain}:{entity_id}".encode()).hexdigest()[:24]
    return f"{prefix}_{digest}"


def _extract_note_attr(payload: Mapping[str, Any], key: str) -> str | None:
    attrs = payload.get("note_attributes")
    if isinstance(attrs, list):
        for item in attrs:
            if isinstance(item, Mapping) and str(item.get("name", "")).strip().lower() == key:
                val = item.get("value")
                if val is not None and str(val).strip():
                    return str(val).strip()
    return None


def _sanitize_device_surface(payload: Mapping[str, Any]) -> str:
    explicit = (
        payload.get("device_surface")
        or _extract_note_attr(payload, "device_surface")
        or ""
    )
    explicit_clean = str(explicit).strip().lower()
    if explicit_clean in _ALLOWED_SURFACES:
        return explicit_clean

    client_details = payload.get("client_details")
    user_agent = ""
    if isinstance(client_details, Mapping):
        user_agent = str(client_details.get("user_agent") or "").lower()

    if any(tok in user_agent for tok in ("wv)", "; wv", "instagram", "fban", "fbav", "tiktok", "line/")):
        return "mobile_inapp_webview"
    if any(tok in user_agent for tok in ("iphone", "android", "mobile")):
        return "mobile_browser"
    if any(tok in user_agent for tok in ("windows nt", "macintosh", "x11", "linux x86_64")):
        return "desktop_browser"
    return "mobile_browser"


def _detect_has_valid_phone(payload: Mapping[str, Any]) -> bool:
    """Validate phone in memory strictly to compute a boolean flag; never persist the phone."""
    candidates: list[Any] = [payload.get("phone")]
    for key in ("customer", "billing_address", "shipping_address"):
        nested = payload.get(key)
        if isinstance(nested, Mapping):
            candidates.append(nested.get("phone"))

    for raw_phone in candidates:
        if isinstance(raw_phone, str) and raw_phone.strip():
            try:
                normalize_mx_phone_10d(raw_phone)
                return True
            except ValidationError:
                continue
    return False


def _extract_vertical(payload: Mapping[str, Any]) -> str:
    raw = payload.get("vertical") or _extract_note_attr(payload, "vertical") or "general"
    cleaned = redact_phone(str(raw).strip().lower())
    return cleaned[:64] if cleaned else "general"


def _compute_already_paid_centavos(payload: Mapping[str, Any]) -> int:
    if payload.get("total_paid") is not None:
        return amount_to_centavos(payload["total_paid"], require_positive=False)

    transactions = payload.get("transactions")
    if isinstance(transactions, list) and transactions:
        paid = 0
        for tx in transactions:
            if not isinstance(tx, Mapping):
                continue
            kind = str(tx.get("kind") or "").lower()
            status = str(tx.get("status") or "").lower()
            if kind in {"sale", "capture"} and status == "success":
                paid += amount_to_centavos(tx.get("amount", 0), require_positive=False)
        return paid
    return 0


def parse_orders_create(payload: Mapping[str, Any], shop_domain: str) -> ParsedOrderCreate:
    """Parse and validate a Shopify `orders/create` webhook payload."""
    currency = str(payload.get("currency") or payload.get("presentment_currency") or "").strip().upper()
    if currency != "MXN":
        raise ValidationError(f"Unsupported order currency: {currency or 'MISSING'}")

    financial_status = str(payload.get("financial_status") or "pending").strip().lower()
    if financial_status not in _ELIGIBLE_FINANCIAL_STATUSES:
        raise ValidationError(f"Order financial_status {financial_status!r} is not eligible for CoDi")

    raw_id = payload.get("id")
    if raw_id is None or str(raw_id).strip() == "":
        raise ValidationError("Missing Shopify order id")
    shopify_order_id = str(raw_id).strip()
    shopify_order_gid = str(
        payload.get("admin_graphql_api_id") or f"gid://shopify/Order/{shopify_order_id}"
    ).strip()
    if not shopify_order_gid.startswith("gid://shopify/Order/"):
        raise ValidationError("Invalid Shopify Order GID")

    draft_gid: str | None = None
    if payload.get("shopify_draft_order_gid"):
        draft_gid = str(payload["shopify_draft_order_gid"]).strip()
    elif payload.get("draft_order_id") is not None:
        draft_gid = f"gid://shopify/DraftOrder/{str(payload['draft_order_id']).strip()}"

    if payload.get("total_outstanding") is not None:
        expected_centavos = amount_to_centavos(
            payload["total_outstanding"], require_positive=False
        )
        if expected_centavos <= 0:
            raise ValidationError("Order has no outstanding balance to collect")
    else:
        total_raw = (
            payload.get("current_total_price")
            if payload.get("current_total_price") is not None
            else payload.get("total_price")
        )
        if total_raw is None:
            raise ValidationError("Missing order total price")
        total_centavos = amount_to_centavos(total_raw, require_positive=True)
        if financial_status == "partially_paid":
            already_paid = _compute_already_paid_centavos(payload)
            remaining = total_centavos - already_paid
            if remaining <= 0:
                raise ValidationError("Partially paid order has no remaining balance")
            expected_centavos = remaining
        else:
            expected_centavos = total_centavos

    order_name = redact_phone(str(payload.get("name") or f"#{shopify_order_id}").strip())
    raw_token = payload.get("token")
    raw_checkout_token = payload.get("checkout_token")
    cleaned_token = raw_token.strip() if isinstance(raw_token, str) else ""
    cleaned_checkout_token = (
        raw_checkout_token.strip() if isinstance(raw_checkout_token, str) else ""
    )
    order_token = (
        cleaned_token
        or cleaned_checkout_token
        or _deterministic_order_token(shop_domain, shopify_order_id)
    )

    order_flow = str(
        payload.get("order_flow")
        or _extract_note_attr(payload, "order_flow")
        or ("draft_order_invoice" if draft_gid else "post_checkout_pending")
    ).strip()

    return ParsedOrderCreate(
        shop_domain=shop_domain,
        shopify_order_id=shopify_order_id,
        shopify_order_gid=shopify_order_gid,
        shopify_draft_order_gid=draft_gid,
        order_name=order_name or f"#{shopify_order_id}",
        order_token=order_token,
        currency="MXN",
        expected_amount_centavos=expected_centavos,
        financial_status=financial_status,
        device_surface=_sanitize_device_surface(payload),
        has_valid_phone=_detect_has_valid_phone(payload),
        order_flow=order_flow,
        vertical=_extract_vertical(payload),
    )


def parse_draft_orders_create(
    payload: Mapping[str, Any], shop_domain: str
) -> ParsedDraftOrderCreate:
    """Parse and validate a Shopify `draft_orders/create` webhook payload."""
    currency = str(payload.get("currency") or "MXN").strip().upper()
    if currency != "MXN":
        raise ValidationError(f"Unsupported draft order currency: {currency}")

    raw_id = payload.get("id")
    if raw_id is None or str(raw_id).strip() == "":
        raise ValidationError("Missing Shopify draft order id")
    draft_id = str(raw_id).strip()
    draft_gid = str(
        payload.get("admin_graphql_api_id") or f"gid://shopify/DraftOrder/{draft_id}"
    ).strip()
    if not draft_gid.startswith("gid://shopify/DraftOrder/"):
        raise ValidationError("Invalid Shopify DraftOrder GID")

    linked_order_id = (
        str(payload["order_id"]).strip() if payload.get("order_id") is not None else None
    )
    shopify_order_id = linked_order_id or f"draft_{draft_id}"

    total_raw = payload.get("total_price") if payload.get("total_price") is not None else payload.get("subtotal_price")
    if total_raw is None:
        raise ValidationError("Missing draft order total_price")
    expected_centavos = amount_to_centavos(total_raw, require_positive=True)

    order_name = redact_phone(str(payload.get("name") or f"#D{draft_id}").strip())
    raw_token = payload.get("token")
    cleaned_token = raw_token.strip() if isinstance(raw_token, str) else ""
    order_token = cleaned_token or _deterministic_order_token(
        shop_domain, shopify_order_id, prefix="dtok"
    )

    return ParsedDraftOrderCreate(
        shop_domain=shop_domain,
        shopify_order_id=shopify_order_id,
        linked_order_id=linked_order_id,
        shopify_draft_order_gid=draft_gid,
        order_name=order_name or f"#D{draft_id}",
        order_token=order_token,
        currency="MXN",
        expected_amount_centavos=expected_centavos,
        device_surface=_sanitize_device_surface(payload),
        has_valid_phone=_detect_has_valid_phone(payload),
        order_flow="draft_order_invoice",
        vertical=_extract_vertical(payload),
    )


def parse_orders_cancelled(payload: Mapping[str, Any], shop_domain: str) -> ParsedOrderCancel:
    """Parse and validate a Shopify `orders/cancelled` webhook payload."""
    raw_id = payload.get("id")
    if raw_id is None or str(raw_id).strip() == "":
        raise ValidationError("Missing Shopify order id in orders/cancelled")
    cancel_reason = (
        redact_phone(str(payload["cancel_reason"]))
        if payload.get("cancel_reason") is not None
        else None
    )
    return ParsedOrderCancel(
        shop_domain=shop_domain,
        shopify_order_id=str(raw_id).strip(),
        cancel_reason=cancel_reason,
    )
