"""Pey Standard Webhooks verification and payment event parsing."""

from __future__ import annotations

import binascii
import json
import math
import time
from collections.abc import Mapping
from typing import Any, Literal

from pydantic import BaseModel, Field
from standardwebhooks import Webhook
from standardwebhooks.webhooks import EmptyWebhookSecretError, WebhookVerificationError

from shopify_codi.domain.exceptions import InvalidWebhookSignatureError, ValidationError
from shopify_codi.domain.models import Channel, amount_to_centavos
from shopify_codi.pey.client import _extract_external_metadata, _parse_tip_centavos

_REPLAY_TOLERANCE_SECONDS = 300
_ALLOWED_LINK_STATUSES = frozenset({"PENDING", "PARTIAL", "PAID", "EXPIRED", "CANCELLED"})


class PeyPaymentWebhookEvent(BaseModel):
    """Normalized Pey CoDi and Payment Link webhook event."""

    event_type: Literal[
        "codi.qr.payment_received",
        "codi.pn.payment_received",
        "payment_link.status_updated",
    ]
    delivery_id: str = Field(min_length=1)
    channel: Channel
    transaction_id: str | None = None
    payable_id: str = Field(min_length=1)
    payment_link_id: str | None = None
    link_status: Literal["PENDING", "PARTIAL", "PAID", "EXPIRED", "CANCELLED"] | None = None
    is_multiple_payments: bool = False
    has_tip: bool = False
    amount_centavos: int | None = Field(default=None, ge=0)
    tip_amount_centavos: int = Field(default=0, ge=0)
    currency: str = Field(min_length=1)
    bank_account_id: str | None = None
    external_metadata: dict[str, Any] = Field(default_factory=dict)


def verify_pey_standard_webhook(
    raw_body: bytes,
    headers: Mapping[str, str],
    whsec_secret: str,
    *,
    now_epoch: int | None = None,
) -> dict[str, Any]:
    """Verify Pey Standard Webhooks signature and 300s timestamp tolerance over raw bytes."""
    if not whsec_secret or not whsec_secret.strip():
        raise InvalidWebhookSignatureError("Missing Pey Standard Webhooks secret")

    normalized_headers = {
        str(k).strip().lower(): str(v)
        for k, v in headers.items()
        if k is not None and v is not None
    }

    ts_raw = normalized_headers.get("webhook-timestamp")
    if ts_raw is not None:
        try:
            ts_val = float(ts_raw)
        except ValueError as exc:
            raise InvalidWebhookSignatureError("Invalid webhook-timestamp header") from exc
        ref_now = float(now_epoch if now_epoch is not None else time.time())
        if not math.isfinite(ts_val) or abs(ref_now - ts_val) > _REPLAY_TOLERANCE_SECONDS:
            raise InvalidWebhookSignatureError("Webhook timestamp outside 300s tolerance window")

    try:
        wh = Webhook(whsec_secret.strip())
        # Verify signature over exact raw bytes without internal json_parse first,
        # so signature mismatches are strictly distinguished from malformed JSON.
        wh.verify(raw_body, normalized_headers, json_parse=False)
    except (
        WebhookVerificationError,
        EmptyWebhookSecretError,
        binascii.Error,
        ValueError,
        TypeError,
    ) as exc:
        raise InvalidWebhookSignatureError(f"Invalid Pey Standard Webhooks signature: {exc}") from exc

    try:
        parsed = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValidationError("Verified Pey webhook body is not valid UTF-8 JSON") from exc

    if not isinstance(parsed, dict):
        raise ValidationError("Pey webhook payload must be a JSON object")
    return parsed


def parse_pey_webhook_event(
    payload: Mapping[str, Any],
    delivery_id: str,
) -> PeyPaymentWebhookEvent:
    """Parse a verified Pey CoDi or Payment Link webhook payload."""
    event_type = str(
        payload.get("type") or payload.get("event") or payload.get("eventType") or ""
    ).strip()
    if event_type not in {
        "codi.qr.payment_received",
        "codi.pn.payment_received",
        "payment_link.status_updated",
    }:
        raise ValidationError(f"Unsupported Pey webhook event type: {event_type!r}")

    data = payload.get("data")
    body: Mapping[str, Any] = data if isinstance(data, Mapping) else payload

    currency = str(body.get("currency") or "MXN").strip().upper()
    if currency != "MXN":
        raise ValidationError(f"Unsupported Pey webhook currency: {currency}")

    bank_raw = (
        body.get("bankAccountId")
        if body.get("bankAccountId") is not None
        else body.get("bank_account_id")
    )
    bank_account_id = str(bank_raw).strip() if bank_raw is not None else None

    ext_meta = _extract_external_metadata(body) or _extract_external_metadata(payload)
    resolved_delivery_id = (delivery_id or str(payload.get("id") or "")).strip()
    if not resolved_delivery_id:
        raise ValidationError("Missing Pey webhook delivery_id")

    if event_type == "payment_link.status_updated":
        payment_link_id = str(
            body.get("paymentLinkId")
            or body.get("payment_link_id")
            or body.get("id")
            or body.get("payableId")
            or ""
        ).strip()
        if not payment_link_id:
            raise ValidationError("Pey payment_link.status_updated missing paymentLinkId")

        link_status = str(body.get("status") or body.get("linkStatus") or "").strip().upper()
        if link_status not in _ALLOWED_LINK_STATUSES:
            raise ValidationError(
                f"Unsupported payment_link.status_updated status: {link_status!r}"
            )

        payable_id = str(body.get("payableId") or payment_link_id).strip()
        tx_raw = body.get("transactionId") or body.get("latestTransactionId")
        tx_id = str(tx_raw).strip() if tx_raw is not None and str(tx_raw).strip() else None

        is_multiple = bool(
            body.get("isMultiplePayments")
            if body.get("isMultiplePayments") is not None
            else body.get("is_multiple_payments", False)
        )
        has_tip = bool(
            body.get("hasTip") if body.get("hasTip") is not None else body.get("has_tip", False)
        )

        raw_amount = body.get("amount") if body.get("amount") is not None else body.get("paidAmount")
        if link_status in {"PARTIAL", "PAID"}:
            if raw_amount is None:
                raise ValidationError(
                    f"Pey payment_link.status_updated {link_status} missing amount"
                )
            amount_centavos: int | None = amount_to_centavos(raw_amount, require_positive=True)
        else:
            amount_centavos = (
                amount_to_centavos(raw_amount, require_positive=False)
                if raw_amount is not None
                else None
            )

        return PeyPaymentWebhookEvent(
            event_type="payment_link.status_updated",
            delivery_id=resolved_delivery_id,
            channel=Channel.PAYMENT_LINK,
            transaction_id=tx_id,
            payable_id=payable_id,
            payment_link_id=payment_link_id,
            link_status=link_status,  # type: ignore[arg-type]
            is_multiple_payments=is_multiple,
            has_tip=has_tip,
            amount_centavos=amount_centavos,
            tip_amount_centavos=_parse_tip_centavos(body),
            currency=currency,
            bank_account_id=bank_account_id,
            external_metadata=ext_meta,
        )

    tx_id = str(body.get("transactionId") or body.get("id") or "").strip()
    if not tx_id:
        raise ValidationError("Pey webhook missing transactionId")

    if event_type == "codi.qr.payment_received":
        channel = Channel.QR
        payable_raw = body.get("codiQrId") or body.get("qrId") or body.get("payableId")
    else:
        channel = Channel.PN
        payable_raw = (
            body.get("codiId")
            or body.get("codiPnId")
            or body.get("pushNotificationId")
            or body.get("payableId")
        )

    payable_id = str(payable_raw or "").strip()
    if not payable_id:
        raise ValidationError(f"Pey {event_type} webhook missing payable identifier")

    raw_amount = body.get("amount")
    if raw_amount is None:
        raise ValidationError("Pey webhook missing amount")
    amount_centavos = amount_to_centavos(raw_amount, require_positive=True)

    return PeyPaymentWebhookEvent(
        event_type=event_type,  # type: ignore[arg-type]
        delivery_id=resolved_delivery_id,
        channel=channel,
        transaction_id=tx_id,
        payable_id=payable_id,
        amount_centavos=amount_centavos,
        tip_amount_centavos=_parse_tip_centavos(body),
        currency=currency,
        bank_account_id=bank_account_id,
        external_metadata=ext_meta,
    )
