"""Post-orderMarkAsPaid transactional receipt notification hook without raw phone PII."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any, Literal, Protocol, runtime_checkable

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

from shopify_codi.domain.exceptions import ValidationError
from shopify_codi.domain.telemetry import _guard_telemetry_no_phone


class TransactionalReceiptEvent(BaseModel):
    """Privacy-safe receipt payload emitted after Shopify `orderMarkAsPaid` succeeds."""

    model_config = ConfigDict(extra="forbid")

    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    shopify_order_gid: str = Field(min_length=1)
    order_name: str = Field(min_length=1)
    paid_amount_centavos: int = Field(gt=0)
    tip_amount_centavos: int = Field(default=0, ge=0)
    currency: Literal["MXN"] = "MXN"
    marked_paid_at: str = Field(min_length=1)
    payment_channels: list[str] = Field(default_factory=list)
    transaction_ids: list[str] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _reject_raw_phone_in_input(cls, data: Any) -> Any:
        return _guard_telemetry_no_phone(data)

    @model_validator(mode="after")
    def _reject_raw_phone_in_fields(self) -> TransactionalReceiptEvent:
        _guard_telemetry_no_phone(self.model_dump(mode="json"))
        return self


@runtime_checkable
class ReceiptNotifierProtocol(Protocol):
    """Protocol for best-effort post-settlement customer receipt notifications."""

    def send_payment_receipt(self, receipt: TransactionalReceiptEvent) -> bool: ...


class NoopReceiptNotifier:
    """Default offline notifier that performs no external HTTP call and returns False."""

    def send_payment_receipt(self, receipt: TransactionalReceiptEvent) -> bool:
        del receipt
        return False


class HttpWebhookReceiptNotifier:
    """Signed JSON webhook notifier with injectable httpx.BaseTransport (non-blocking)."""

    def __init__(
        self,
        *,
        webhook_url: str,
        signing_secret: str | None = None,
        timeout_seconds: float = 5.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        cleaned = (webhook_url or "").strip()
        if not cleaned.startswith("https://"):
            raise ValidationError("receipt_webhook_url must start with https://")
        self._webhook_url = cleaned
        self._signing_secret = (signing_secret or "").strip() or None
        self._client = httpx.Client(timeout=timeout_seconds, transport=transport)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> HttpWebhookReceiptNotifier:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def send_payment_receipt(self, receipt: TransactionalReceiptEvent) -> bool:
        """POST receipt JSON to merchant webhook; returns True on 2xx and False on error."""
        body_bytes = receipt.model_dump_json().encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if self._signing_secret:
            sig = hmac.new(
                self._signing_secret.encode("utf-8"),
                body_bytes,
                hashlib.sha256,
            ).hexdigest()
            headers["X-Receipt-Signature-256"] = f"sha256={sig}"

        try:
            resp = self._client.post(
                self._webhook_url,
                headers=headers,
                content=body_bytes,
            )
            return 200 <= resp.status_code < 300
        except Exception:
            return False
