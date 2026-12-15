"""Pey CoDi HTTP API client and strict transaction cross-verification."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field

from shopify_codi.domain.exceptions import PeyApiError, ValidationError
from shopify_codi.domain.models import (
    Attempt,
    AttemptStatus,
    Channel,
    amount_to_centavos,
    centavos_to_pesos_float,
    normalize_mx_phone_10d,
    redact_phone,
    sanitize_concept,
)


class PeyQrResponse(BaseModel):
    """Response model for `POST /codi/qr`."""

    id: str = Field(min_length=1)
    qr_string: str = Field(min_length=1)


class PeyPnResponse(BaseModel):
    """Response model for `POST /codi/pn`."""

    transaction_id: str | None = None
    codi_id: str | None = None
    payable_id: str | None = None


class PeyTransaction(BaseModel):
    """Normalized representation of a Pey transaction returned by `GET /transaction/...`."""

    id: str = Field(min_length=1)
    status: str = Field(min_length=1)
    payment_method: str = Field(default="CODI", min_length=1)
    payable_type: str = Field(min_length=1)
    payable_id: str | None = None
    currency: str = Field(min_length=1)
    amount_centavos: int = Field(gt=0)
    tip_amount_centavos: int = Field(default=0, ge=0)
    bank_account_id: str | None = None
    external_metadata: dict[str, Any] = Field(default_factory=dict)


class PeyPaymentLinkResponse(BaseModel):
    """Response model for `POST /payment-link/create` and `POST /payment-link/update`."""

    id: str = Field(min_length=1)
    url: str = Field(min_length=1)
    status: str = "PENDING"
    is_multiple_payments: bool = False
    has_tip: bool = False


class PeyPaymentLink(BaseModel):
    """Normalized representation of a Pey Payment Link returned by `GET /payment-link/{id}`."""

    id: str = Field(min_length=1)
    status: str = Field(min_length=1)
    amount_centavos: int = Field(gt=0)
    paid_amount_centavos: int = Field(default=0, ge=0)
    currency: str = "MXN"
    url: str | None = None
    is_multiple_payments: bool = False
    has_tip: bool = False
    bank_account_id: str | None = None
    external_metadata: dict[str, Any] = Field(default_factory=dict)
    transactions: list[PeyTransaction] = Field(default_factory=list)


class PeyTransactionPage(BaseModel):
    """Paginated response returned by `GET /transaction/bank-account/{id}` and `/transaction/api-key`."""

    transactions: list[PeyTransaction] = Field(default_factory=list)
    next_token: str | None = None
    endpoint_supported: bool = True


class VerificationOutcome(BaseModel):
    """Cross-verification verdict of a Pey transaction against a stored Attempt."""

    verified: bool
    is_review: bool = False
    review_reason: str | None = None
    transaction_id: str = Field(min_length=1)
    payable_id: str = Field(min_length=1)
    amount_centavos: int = Field(gt=0)
    tip_amount_centavos: int = Field(default=0, ge=0)
    channel: Channel


def _extract_external_metadata(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize `externalMetadata` from either `metadata.externalMetadata` or top-level."""
    metadata_obj = raw.get("metadata")
    if isinstance(metadata_obj, Mapping):
        nested = metadata_obj.get("externalMetadata")
        if isinstance(nested, Mapping):
            return dict(nested)
    top_level = raw.get("externalMetadata")
    if isinstance(top_level, Mapping):
        return dict(top_level)
    return {}


def _clean_bank_account_id(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned or cleaned.lower() == "default":
        return None
    return cleaned


def _parse_tip_centavos(raw: Mapping[str, Any]) -> int:
    breakdown = raw.get("amountBreakdown") or raw.get("amount_breakdown")
    if isinstance(breakdown, Mapping) and breakdown.get("tip") is not None:
        return amount_to_centavos(breakdown["tip"], require_positive=False)
    for key in ("tipAmount", "tip_amount", "tip"):
        if raw.get(key) is not None:
            return amount_to_centavos(raw[key], require_positive=False)
    return 0


def _parse_pey_transaction(raw: Mapping[str, Any]) -> PeyTransaction:
    tx_id = str(raw.get("id") or raw.get("transactionId") or "").strip()
    status = str(raw.get("status") or "").strip()
    payment_method = str(raw.get("paymentMethod") or raw.get("payment_method") or "CODI").strip()
    payable_type = str(raw.get("payableType") or raw.get("payable_type") or "").strip()
    payable_id_raw = raw.get("payableId") or raw.get("payable_id")
    payable_id = str(payable_id_raw).strip() if payable_id_raw is not None else None
    currency = str(raw.get("currency") or "MXN").strip().upper()

    raw_amount = raw.get("amount")
    if raw_amount is None:
        breakdown = raw.get("amountBreakdown") or raw.get("amount_breakdown")
        if isinstance(breakdown, Mapping):
            raw_amount = breakdown.get("total")
    if raw_amount is None:
        raise PeyApiError("Pey transaction missing amount", retryable=False)
    amount_centavos = amount_to_centavos(raw_amount, require_positive=True)
    tip_amount_centavos = _parse_tip_centavos(raw)
    if tip_amount_centavos > amount_centavos:
        raise PeyApiError("Pey transaction tip exceeds total amount", retryable=False)

    bank_raw = (
        raw.get("bankAccountId")
        if raw.get("bankAccountId") is not None
        else raw.get("bank_account_id")
    )
    bank_account_id = str(bank_raw).strip() if bank_raw is not None else None

    if not tx_id or not status or not payable_type:
        raise PeyApiError("Pey transaction payload missing required identifiers", retryable=False)

    return PeyTransaction(
        id=tx_id,
        status=status,
        payment_method=payment_method,
        payable_type=payable_type,
        payable_id=payable_id,
        currency=currency,
        amount_centavos=amount_centavos,
        tip_amount_centavos=tip_amount_centavos,
        bank_account_id=bank_account_id,
        external_metadata=_extract_external_metadata(raw),
    )


def _parse_pey_payment_link(raw: Mapping[str, Any]) -> PeyPaymentLink:
    link_id = str(raw.get("id") or raw.get("paymentLinkId") or "").strip()
    status = str(raw.get("status") or "PENDING").strip().upper()
    raw_amount = raw.get("amount")
    if raw_amount is None:
        raise PeyApiError("Pey payment link missing amount", retryable=False)
    amount_centavos = amount_to_centavos(raw_amount, require_positive=True)
    raw_paid = (
        raw.get("paidAmount")
        if raw.get("paidAmount") is not None
        else raw.get("paid_amount")
    )
    paid_amount_centavos = (
        amount_to_centavos(raw_paid, require_positive=False)
        if raw_paid is not None
        else 0
    )
    currency = str(raw.get("currency") or "MXN").strip().upper()
    url_raw = raw.get("url") or raw.get("paymentLinkUrl")
    url = str(url_raw).strip() if url_raw is not None else None
    is_multiple = bool(
        raw.get("isMultiplePayments")
        if raw.get("isMultiplePayments") is not None
        else raw.get("is_multiple_payments", False)
    )
    has_tip = bool(
        raw.get("hasTip") if raw.get("hasTip") is not None else raw.get("has_tip", False)
    )
    bank_raw = (
        raw.get("bankAccountId")
        if raw.get("bankAccountId") is not None
        else raw.get("bank_account_id")
    )
    bank_account_id = str(bank_raw).strip() if bank_raw is not None else None
    raw_txs = raw.get("transactions")
    transactions: list[PeyTransaction] = []
    if isinstance(raw_txs, list):
        for item in raw_txs:
            if isinstance(item, Mapping):
                transactions.append(_parse_pey_transaction(item))
    if not link_id:
        raise PeyApiError("Pey payment link missing id", retryable=False)
    if paid_amount_centavos == 0 and transactions:
        paid_amount_centavos = sum(
            tx.amount_centavos for tx in transactions if tx.status.upper() == "PAID"
        )
    return PeyPaymentLink(
        id=link_id,
        status=status,
        amount_centavos=amount_centavos,
        paid_amount_centavos=paid_amount_centavos,
        currency=currency,
        url=url,
        is_multiple_payments=is_multiple,
        has_tip=has_tip,
        bank_account_id=bank_account_id,
        external_metadata=_extract_external_metadata(raw),
        transactions=transactions,
    )


def verify_transaction_against_attempt(
    tx: PeyTransaction,
    attempt: Attempt,
    *,
    configured_bank_account_id: str | None = None,
    allow_test_account_null_id: bool = False,
    max_tip_centavos: int = 0,
    overpayment_tolerance_centavos: int = 0,
    from_payment_link: bool = False,
    source: Literal["webhook", "poll"] = "poll",
    webhook_bank_account_id: str | None = None,
) -> VerificationOutcome:
    """Apply SPEC §4.3 cross-verification rules between a Pey transaction and an Attempt."""
    payable_id_fallback = (
        tx.payable_id
        or attempt.pey_payable_id
        or attempt.pey_payment_link_id
        or attempt.pey_qr_id
        or attempt.pey_codi_id
        or tx.id
    )

    if tx.status.upper() != "PAID":
        return VerificationOutcome(
            verified=False,
            is_review=False,
            transaction_id=tx.id,
            payable_id=payable_id_fallback,
            amount_centavos=tx.amount_centavos,
            tip_amount_centavos=tx.tip_amount_centavos,
            channel=attempt.channel,
        )

    if attempt.channel == Channel.PAYMENT_LINK:
        if tx.payment_method.upper() not in {"CODI", "SPEI", "PAYMENT_LINK"}:
            raise PeyApiError(
                f"Unexpected paymentMethod {tx.payment_method!r} for Payment Link attempt",
                retryable=False,
            )
    elif tx.payment_method.upper() != "CODI":
        raise PeyApiError(
            f"Unexpected paymentMethod {tx.payment_method!r} for CoDi attempt",
            retryable=False,
        )
    if tx.currency.upper() != "MXN":
        raise PeyApiError(
            f"Unexpected currency {tx.currency!r} for CoDi attempt",
            retryable=False,
        )

    payable_type = tx.payable_type.upper()
    ext_attempt_ref = tx.external_metadata.get("connector_attempt_ref")
    ext_shop = tx.external_metadata.get("shop_domain")
    ext_order_id = tx.external_metadata.get("shopify_order_id")
    ext_link_id = tx.external_metadata.get("payment_link_id")
    is_pre_ack_state = attempt.status in {AttemptStatus.IN_FLIGHT, AttemptStatus.OUTCOME_UNKNOWN}

    if ext_shop is not None and str(ext_shop) != attempt.shop_domain:
        raise PeyApiError("Transaction externalMetadata.shop_domain mismatch", retryable=False)
    if ext_order_id is not None and str(ext_order_id) != attempt.shopify_order_id:
        raise PeyApiError("Transaction externalMetadata.shopify_order_id mismatch", retryable=False)

    if attempt.channel == Channel.PAYMENT_LINK:
        if payable_type not in {
            "PAYMENT_LINK",
            "API_PAYMENT_LINK",
            "API_CODI_QR",
            "CODI_QR",
            "API_CODI_PN",
            "CODI_PN",
        }:
            raise PeyApiError(
                f"Unsupported Pey payableType {tx.payable_type!r} for Payment Link",
                retryable=False,
            )
        if ext_attempt_ref is not None and str(ext_attempt_ref) != attempt.attempt_id:
            raise PeyApiError(
                "Payment Link transaction externalMetadata.connector_attempt_ref mismatch",
                retryable=False,
            )
        if (
            payable_type in {"PAYMENT_LINK", "API_PAYMENT_LINK"}
            and attempt.pey_payment_link_id
            and tx.payable_id is not None
            and tx.payable_id != attempt.pey_payment_link_id
        ):
            raise PeyApiError(
                "Payment Link transaction payableId does not match attempt pey_payment_link_id",
                retryable=False,
            )
        if not from_payment_link:
            link_id_matches = (
                attempt.pey_payment_link_id is not None
                and (
                    tx.payable_id == attempt.pey_payment_link_id
                    or str(ext_link_id or "") == attempt.pey_payment_link_id
                )
            )
            if not link_id_matches and str(ext_attempt_ref or "") != attempt.attempt_id:
                raise PeyApiError(
                    "Payment Link transaction failed correlation against attempt",
                    retryable=False,
                )
    elif payable_type in {"API_CODI_QR", "CODI_QR"}:
        if attempt.channel != Channel.QR:
            raise PeyApiError("API_CODI_QR transaction matched against non-QR attempt", retryable=False)
        expected_qr_id = attempt.pey_qr_id or attempt.pey_payable_id
        if expected_qr_id:
            if tx.payable_id != expected_qr_id:
                raise PeyApiError(
                    "QR transaction payableId does not match attempt pey_qr_id",
                    retryable=False,
                )
            if tx.id == expected_qr_id:
                raise PeyApiError("QR transaction id cannot equal pey_qr_id", retryable=False)
            if ext_attempt_ref is not None and str(ext_attempt_ref) != attempt.attempt_id:
                raise PeyApiError(
                    "QR transaction externalMetadata.connector_attempt_ref mismatch",
                    retryable=False,
                )
        else:
            if not is_pre_ack_state or str(ext_attempt_ref or "") != attempt.attempt_id:
                raise PeyApiError(
                    "QR transaction missing attempt pey_qr_id and strict externalMetadata match",
                    retryable=False,
                )
            if tx.payable_id and tx.id == tx.payable_id:
                raise PeyApiError("QR transaction id cannot equal payableId", retryable=False)
    elif payable_type in {"API_CODI_PN", "CODI_PN"}:
        if attempt.channel != Channel.PN:
            raise PeyApiError("PN transaction matched against non-PN attempt", retryable=False)
        has_recorded_ids = any(
            x is not None
            for x in (attempt.pey_transaction_id, attempt.pey_codi_id, attempt.pey_payable_id)
        )
        if has_recorded_ids:
            id_matches = (
                (attempt.pey_transaction_id is not None and tx.id == attempt.pey_transaction_id)
                or (attempt.pey_codi_id is not None and tx.payable_id == attempt.pey_codi_id)
                or (attempt.pey_payable_id is not None and tx.payable_id == attempt.pey_payable_id)
            )
            if not id_matches:
                raise PeyApiError(
                    "PN transaction does not match attempt transaction/codi IDs",
                    retryable=False,
                )
        elif not is_pre_ack_state:
            raise PeyApiError(
                "PN transaction arrived for attempt with no Pey IDs outside IN_FLIGHT/OUTCOME_UNKNOWN",
                retryable=False,
            )
        if str(ext_attempt_ref or "") != attempt.attempt_id:
            raise PeyApiError(
                "PN transaction missing or mismatched externalMetadata.connector_attempt_ref",
                retryable=False,
            )
    else:
        raise PeyApiError(f"Unsupported Pey payableType {tx.payable_type!r}", retryable=False)

    is_review = False
    review_reason: str | None = None

    principal_centavos = tx.amount_centavos
    applied_tip_centavos = 0
    if tx.tip_amount_centavos > 0:
        if attempt.has_tip and tx.tip_amount_centavos <= max_tip_centavos:
            candidate_principal = tx.amount_centavos - tx.tip_amount_centavos
            if candidate_principal <= 0:
                is_review = True
                review_reason = "AMOUNT_MISMATCH"
            else:
                principal_centavos = candidate_principal
                applied_tip_centavos = tx.tip_amount_centavos
        else:
            is_review = True
            review_reason = "OVERPAYMENT"

    if not is_review:
        if attempt.is_multiple_payments:
            if principal_centavos > attempt.requested_amount_centavos + overpayment_tolerance_centavos:
                is_review = True
                review_reason = "OVERPAYMENT"
        elif principal_centavos > attempt.requested_amount_centavos + overpayment_tolerance_centavos:
            is_review = True
            review_reason = "OVERPAYMENT"
        elif principal_centavos < attempt.requested_amount_centavos:
            is_review = True
            review_reason = "AMOUNT_MISMATCH"

    configured_bank = _clean_bank_account_id(configured_bank_account_id)
    tx_bank = _clean_bank_account_id(tx.bank_account_id)
    hook_bank = _clean_bank_account_id(webhook_bank_account_id)

    if configured_bank is not None:
        if tx_bank is not None and tx_bank != configured_bank:
            is_review = True
            review_reason = "BANK_ACCOUNT_MISMATCH"
        elif hook_bank is not None and hook_bank != configured_bank:
            is_review = True
            review_reason = "BANK_ACCOUNT_MISMATCH"
        elif source == "webhook" and hook_bank is None and tx_bank is None:
            if not allow_test_account_null_id:
                is_review = True
                review_reason = "BANK_ACCOUNT_MISMATCH"
            elif not from_payment_link and str(ext_attempt_ref or "") != attempt.attempt_id:
                raise PeyApiError(
                    "Webhook with null bankAccountId failed strict externalMetadata correlation",
                    retryable=False,
                )
        elif source == "poll" and tx_bank is None:
            # SPEC §4.3: GET /transaction/{id} omits bankAccountId; enforce strict correlation lock.
            if (
                not from_payment_link
                and not allow_test_account_null_id
                and str(ext_attempt_ref or "") != attempt.attempt_id
            ):
                raise PeyApiError(
                    "Active poll with null bankAccountId failed strict externalMetadata correlation",
                    retryable=False,
                )

    return VerificationOutcome(
        verified=True,
        is_review=is_review,
        review_reason=review_reason,
        transaction_id=tx.id,
        payable_id=tx.payable_id or payable_id_fallback,
        amount_centavos=principal_centavos,
        tip_amount_centavos=applied_tip_centavos,
        channel=attempt.channel,
    )


def verify_payment_link_against_attempt(
    link: PeyPaymentLink,
    attempt: Attempt,
    *,
    configured_bank_account_id: str | None = None,
    allow_test_account_null_id: bool = False,
    max_tip_centavos: int = 0,
    overpayment_tolerance_centavos: int = 0,
    source: Literal["webhook", "poll"] = "poll",
    webhook_bank_account_id: str | None = None,
) -> VerificationOutcome:
    """Cross-verify a `GET /payment-link/{id}` response against an Attempt."""
    if attempt.channel != Channel.PAYMENT_LINK:
        raise PeyApiError("Payment link matched against non-PAYMENT_LINK attempt", retryable=False)
    if attempt.pey_payment_link_id and link.id != attempt.pey_payment_link_id:
        raise PeyApiError(
            "Payment link id does not match attempt pey_payment_link_id",
            retryable=False,
        )

    link_status = link.status.upper()
    if link_status not in {"PARTIAL", "PAID"}:
        return VerificationOutcome(
            verified=False,
            is_review=False,
            transaction_id=link.id,
            payable_id=link.id,
            amount_centavos=max(1, link.paid_amount_centavos or link.amount_centavos),
            tip_amount_centavos=0,
            channel=attempt.channel,
        )

    if link.currency.upper() != "MXN":
        raise PeyApiError(f"Unexpected Payment Link currency {link.currency!r}", retryable=False)

    ext_shop = link.external_metadata.get("shop_domain")
    ext_order_id = link.external_metadata.get("shopify_order_id")
    ext_attempt_ref = link.external_metadata.get("connector_attempt_ref")
    if ext_shop is not None and str(ext_shop) != attempt.shop_domain:
        raise PeyApiError("Payment link externalMetadata.shop_domain mismatch", retryable=False)
    if ext_order_id is not None and str(ext_order_id) != attempt.shopify_order_id:
        raise PeyApiError(
            "Payment link externalMetadata.shopify_order_id mismatch",
            retryable=False,
        )
    if ext_attempt_ref is not None and str(ext_attempt_ref) != attempt.attempt_id:
        raise PeyApiError(
            "Payment link externalMetadata.connector_attempt_ref mismatch",
            retryable=False,
        )

    is_review = False
    review_reason: str | None = None

    total_tip = sum(
        tx.tip_amount_centavos for tx in link.transactions if tx.status.upper() == "PAID"
    )
    paid_total = link.paid_amount_centavos or link.amount_centavos
    applied_tip = 0
    principal_total = paid_total
    if total_tip > 0:
        if attempt.has_tip and total_tip <= max_tip_centavos:
            candidate_principal = paid_total - total_tip
            if candidate_principal <= 0:
                is_review = True
                review_reason = "AMOUNT_MISMATCH"
            else:
                principal_total = candidate_principal
                applied_tip = total_tip
        else:
            is_review = True
            review_reason = "OVERPAYMENT"

    if not is_review:
        if principal_total > attempt.requested_amount_centavos + overpayment_tolerance_centavos:
            is_review = True
            review_reason = "OVERPAYMENT"
        elif (
            link_status == "PAID"
            and not attempt.is_multiple_payments
            and principal_total < attempt.requested_amount_centavos
        ):
            is_review = True
            review_reason = "AMOUNT_MISMATCH"

    configured_bank = _clean_bank_account_id(configured_bank_account_id)
    link_bank = _clean_bank_account_id(link.bank_account_id)
    hook_bank = _clean_bank_account_id(webhook_bank_account_id)

    if configured_bank is not None:
        if link_bank is not None and link_bank != configured_bank:
            is_review = True
            review_reason = "BANK_ACCOUNT_MISMATCH"
        elif hook_bank is not None and hook_bank != configured_bank:
            is_review = True
            review_reason = "BANK_ACCOUNT_MISMATCH"
        elif source == "webhook" and hook_bank is None and link_bank is None:
            if not allow_test_account_null_id:
                is_review = True
                review_reason = "BANK_ACCOUNT_MISMATCH"
            elif str(ext_attempt_ref or "") != attempt.attempt_id:
                raise PeyApiError(
                    "Payment link webhook with null bankAccountId failed correlation",
                    retryable=False,
                )
        elif source == "poll" and link_bank is None:
            if str(ext_attempt_ref or "") != attempt.attempt_id:
                raise PeyApiError(
                    "Payment link poll with null bankAccountId failed correlation",
                    retryable=False,
                )

    return VerificationOutcome(
        verified=True,
        is_review=is_review,
        review_reason=review_reason,
        transaction_id=link.id,
        payable_id=link.id,
        amount_centavos=max(1, principal_total),
        tip_amount_centavos=applied_tip,
        channel=attempt.channel,
    )


class PeyCoDiClient:
    """HTTP client for Pey CoDi QR, Push Notification, and Transaction endpoints."""

    def __init__(
        self,
        *,
        base_url: str = "https://api.pey.mx",
        api_key: str,
        bank_account_id: str | None = None,
        timeout_seconds: float = 8.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._bank_account_id = _clean_bank_account_id(bank_account_id)
        self._client = httpx.Client(
            base_url=self._base_url,
            timeout=timeout_seconds,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> PeyCoDiClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._api_key}",
            "x-api-key": self._api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def create_qr(
        self,
        *,
        amount_centavos: int,
        concept: str,
        expiration_seconds: int,
        attempt_id: str,
        shopify_order_id: str,
        shop_domain: str,
        bank_account_id: str | None = None,
    ) -> PeyQrResponse:
        """Issue a CoDi QR via `POST /codi/qr`."""
        if expiration_seconds <= 0:
            raise ValidationError("expiration_seconds must be positive")
        payload: dict[str, Any] = {
            "amount": centavos_to_pesos_float(amount_centavos),
            "concept": sanitize_concept(concept, max_length=40),
            "expiration": int(expiration_seconds),
            "metadata": {
                "connector_attempt_ref": attempt_id,
                "shopify_order_id": shopify_order_id,
                "shop_domain": shop_domain,
            },
        }
        effective_bank = _clean_bank_account_id(bank_account_id) or self._bank_account_id
        if effective_bank is not None:
            payload["bankAccountId"] = effective_bank

        resp = self._post_json("/codi/qr", payload)
        qr_id = str(resp.get("id") or "").strip()
        qr_string = str(resp.get("qrString") or resp.get("qr_string") or "").strip()
        if not qr_id or not qr_string:
            raise PeyApiError("Pey /codi/qr response missing id or qrString", retryable=False)
        return PeyQrResponse(id=qr_id, qr_string=qr_string)

    def create_pn(
        self,
        *,
        amount_centavos: int,
        phone_number: str,
        concept: str,
        expiration_seconds: int,
        attempt_id: str,
        shopify_order_id: str,
        shop_domain: str,
        bank_account_id: str | None = None,
    ) -> PeyPnResponse:
        """Issue a CoDi Push Notification via `POST /codi/pn` without persisting/logging phone."""
        phone_10d = normalize_mx_phone_10d(phone_number)
        if expiration_seconds <= 0:
            raise ValidationError("expiration_seconds must be positive")

        payload: dict[str, Any] = {
            "amount": centavos_to_pesos_float(amount_centavos),
            "phoneNumber": phone_10d,
            "concept": sanitize_concept(concept, max_length=40),
            "expiration": max(360, int(expiration_seconds)),
            "metadata": {
                "connector_attempt_ref": attempt_id,
                "shopify_order_id": shopify_order_id,
                "shop_domain": shop_domain,
            },
        }
        effective_bank = _clean_bank_account_id(bank_account_id) or self._bank_account_id
        if effective_bank is not None:
            payload["bankAccountId"] = effective_bank

        resp = self._post_json("/codi/pn", payload)
        tx_id_raw = resp.get("transactionId") or resp.get("id")
        codi_id_raw = (
            resp.get("codiId")
            or resp.get("codiPnId")
            or resp.get("pushNotificationId")
            or resp.get("payableId")
        )
        tx_id = str(tx_id_raw).strip() if tx_id_raw is not None else None
        codi_id = str(codi_id_raw).strip() if codi_id_raw is not None else None
        if not tx_id and not codi_id:
            raise PeyApiError(
                "Pey /codi/pn response missing transactionId and codiId",
                retryable=False,
            )
        return PeyPnResponse(
            transaction_id=tx_id,
            codi_id=codi_id,
            payable_id=codi_id or tx_id,
        )

    def create_payment_link(
        self,
        *,
        amount_centavos: int,
        concept: str,
        expiration_seconds: int,
        attempt_id: str,
        shopify_order_id: str,
        shop_domain: str,
        is_multiple_payments: bool = True,
        has_tip: bool = False,
        bank_account_id: str | None = None,
    ) -> PeyPaymentLinkResponse:
        """Issue a hosted Pey Payment Link via `POST /payment-link/create`."""
        if expiration_seconds <= 0:
            raise ValidationError("expiration_seconds must be positive")
        payload: dict[str, Any] = {
            "amount": centavos_to_pesos_float(amount_centavos),
            "concept": sanitize_concept(concept, max_length=40),
            "expiration": int(expiration_seconds),
            "isMultiplePayments": bool(is_multiple_payments),
            "hasTip": bool(has_tip),
            "metadata": {
                "connector_attempt_ref": attempt_id,
                "shopify_order_id": shopify_order_id,
                "shop_domain": shop_domain,
            },
        }
        effective_bank = _clean_bank_account_id(bank_account_id) or self._bank_account_id
        if effective_bank is not None:
            payload["bankAccountId"] = effective_bank

        resp = self._post_json("/payment-link/create", payload)
        link_id = str(resp.get("id") or resp.get("paymentLinkId") or "").strip()
        link_url = str(resp.get("url") or resp.get("paymentLinkUrl") or "").strip()
        if not link_id or not link_url:
            raise PeyApiError(
                "Pey /payment-link/create response missing id or url",
                retryable=False,
            )
        return PeyPaymentLinkResponse(
            id=link_id,
            url=link_url,
            status=str(resp.get("status") or "PENDING").strip().upper(),
            is_multiple_payments=bool(
                resp.get("isMultiplePayments", is_multiple_payments)
            ),
            has_tip=bool(resp.get("hasTip", has_tip)),
        )

    def update_payment_link(
        self,
        *,
        payment_link_id: str,
        amount_centavos: int | None = None,
        concept: str | None = None,
        expiration_seconds: int | None = None,
    ) -> PeyPaymentLinkResponse:
        """Update an open Pey Payment Link via `POST /payment-link/update`."""
        cleaned_id = (payment_link_id or "").strip()
        if not cleaned_id:
            raise ValidationError("payment_link_id must be a non-empty string")
        payload: dict[str, Any] = {"id": cleaned_id}
        if amount_centavos is not None:
            payload["amount"] = centavos_to_pesos_float(amount_centavos)
        if concept is not None:
            payload["concept"] = sanitize_concept(concept, max_length=40)
        if expiration_seconds is not None:
            if expiration_seconds <= 0:
                raise ValidationError("expiration_seconds must be positive")
            payload["expiration"] = int(expiration_seconds)

        resp = self._post_json("/payment-link/update", payload)
        link_id = str(resp.get("id") or resp.get("paymentLinkId") or cleaned_id).strip()
        link_url = str(resp.get("url") or resp.get("paymentLinkUrl") or "").strip()
        if not link_url:
            raise PeyApiError(
                "Pey /payment-link/update response missing url",
                retryable=False,
            )
        return PeyPaymentLinkResponse(
            id=link_id,
            url=link_url,
            status=str(resp.get("status") or "PENDING").strip().upper(),
            is_multiple_payments=bool(resp.get("isMultiplePayments", False)),
            has_tip=bool(resp.get("hasTip", False)),
        )

    def get_payment_link(self, payment_link_id: str) -> PeyPaymentLink | None:
        """Query `GET /payment-link/{id}` and return normalized `PeyPaymentLink` or `None` on 404."""
        cleaned_id = (payment_link_id or "").strip()
        if not cleaned_id:
            raise ValidationError("payment_link_id must be a non-empty string")
        body = self._get_json(f"/payment-link/{cleaned_id}")
        if body is None:
            return None
        if isinstance(body, Mapping):
            if "paymentLink" in body and isinstance(body["paymentLink"], Mapping):
                return _parse_pey_payment_link(body["paymentLink"])
            if not body:
                return None
            return _parse_pey_payment_link(body)
        raise PeyApiError("Pey GET /payment-link returned unexpected JSON shape", retryable=False)

    def get_transaction(self, transaction_id: str) -> PeyTransaction | None:
        """Query `GET /transaction/{id}` and return normalized `PeyTransaction` or `None` on 404."""
        return self._get_transaction_path(f"/transaction/{transaction_id}")

    def get_qr_transaction(self, qr_id: str) -> PeyTransaction | None:
        """Query `GET /transaction/codi/qr/{qr_id}` and return normalized `PeyTransaction` or `None`."""
        return self._get_transaction_path(f"/transaction/codi/qr/{qr_id}")

    def list_transactions_by_bank_account(
        self,
        bank_account_id: str,
        *,
        next_token: str | None = None,
        limit: int = 80,
    ) -> PeyTransactionPage:
        """Query `GET /transaction/bank-account/{id}` with cursor pagination (1 <= limit <= 80)."""
        cleaned_bank = (bank_account_id or "").strip()
        if not cleaned_bank:
            raise ValidationError("bank_account_id must be a non-empty string")
        if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 80):
            raise ValidationError("limit must be an integer between 1 and 80")
        params: dict[str, Any] = {"limit": limit}
        if next_token:
            params["nextToken"] = next_token
        body = self._get_json(f"/transaction/bank-account/{cleaned_bank}", params=params)
        return self._parse_transaction_page(body, endpoint_supported=body is not None)

    def list_transactions_by_api_key(
        self,
        *,
        next_token: str | None = None,
        limit: int = 80,
    ) -> PeyTransactionPage:
        """Query `GET /transaction/api-key` with cursor pagination (1 <= limit <= 80)."""
        if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 80):
            raise ValidationError("limit must be an integer between 1 and 80")
        params: dict[str, Any] = {"limit": limit}
        if next_token:
            params["nextToken"] = next_token
        body = self._get_json("/transaction/api-key", params=params)
        return self._parse_transaction_page(body, endpoint_supported=body is not None)

    @staticmethod
    def _parse_transaction_page(
        body: Any, *, endpoint_supported: bool = True
    ) -> PeyTransactionPage:
        if body is None:
            return PeyTransactionPage(
                transactions=[],
                next_token=None,
                endpoint_supported=False,
            )
        if isinstance(body, list):
            return PeyTransactionPage(
                transactions=[
                    _parse_pey_transaction(item) for item in body if isinstance(item, Mapping)
                ],
                next_token=None,
                endpoint_supported=endpoint_supported,
            )
        if isinstance(body, Mapping):
            raw_items = body.get("transactions")
            if raw_items is None:
                raw_items = body.get("items") or body.get("data") or []
            if not isinstance(raw_items, list):
                raise PeyApiError("Pey transaction page returned non-list items", retryable=False)
            txs = [
                _parse_pey_transaction(item)
                for item in raw_items
                if isinstance(item, Mapping)
            ]
            raw_next = body.get("nextToken") or body.get("next_token")
            next_tok = (
                str(raw_next).strip() if raw_next is not None and str(raw_next).strip() else None
            )
            return PeyTransactionPage(
                transactions=txs,
                next_token=next_tok,
                endpoint_supported=endpoint_supported,
            )
        raise PeyApiError("Pey transaction page returned unexpected JSON shape", retryable=False)

    def _get_json(
        self, path: str, *, params: Mapping[str, Any] | None = None
    ) -> Any:
        if not self._api_key:
            raise PeyApiError("Missing Pey API key", retryable=False)
        try:
            resp = self._client.get(path, headers=self._headers(), params=params)
        except httpx.TimeoutException as exc:
            raise PeyApiError(
                f"Pey GET {path} timed out",
                retryable=True,
                is_timeout=True,
            ) from exc
        except httpx.RequestError as exc:
            raise PeyApiError(
                redact_phone(f"Pey GET {path} transport error: {exc}"),
                retryable=True,
            ) from exc

        if resp.status_code == 404:
            return None
        if resp.status_code == 408 or resp.status_code == 429 or resp.status_code >= 500:
            raise PeyApiError(
                f"Pey GET {path} transient HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=True,
                is_timeout=(resp.status_code == 408),
            )
        if resp.status_code >= 400:
            raise PeyApiError(
                f"Pey GET {path} rejected with HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=False,
            )

        try:
            return resp.json()
        except ValueError as exc:
            raise PeyApiError(
                f"Pey GET {path} returned invalid JSON",
                status_code=resp.status_code,
                retryable=True,
            ) from exc

    def _post_json(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not self._api_key:
            raise PeyApiError("Missing Pey API key", retryable=False)
        try:
            resp = self._client.post(path, headers=self._headers(), json=payload)
        except httpx.TimeoutException as exc:
            raise PeyApiError(
                f"Pey POST {path} timed out",
                retryable=True,
                is_timeout=True,
            ) from exc
        except httpx.RequestError as exc:
            raise PeyApiError(
                redact_phone(f"Pey POST {path} transport error: {exc}"),
                retryable=True,
                is_timeout=False,
            ) from exc

        if resp.status_code in {200, 201}:
            try:
                data = resp.json()
            except ValueError as exc:
                raise PeyApiError(
                    f"Pey POST {path} returned invalid JSON",
                    status_code=resp.status_code,
                    retryable=True,
                ) from exc
            if not isinstance(data, dict):
                raise PeyApiError(
                    f"Pey POST {path} returned non-object JSON",
                    status_code=resp.status_code,
                    retryable=False,
                )
            return data

        error_code: str | None = None
        safe_detail = ""
        try:
            err_body = resp.json()
            if isinstance(err_body, dict):
                error_code = str(err_body.get("code") or err_body.get("errorCode") or "") or None
                safe_detail = redact_phone(str(err_body.get("message") or err_body.get("error") or ""))
        except ValueError:
            safe_detail = redact_phone(resp.text[:200])

        if resp.status_code == 408 or resp.status_code >= 500:
            raise PeyApiError(
                f"Pey POST {path} uncertain outcome HTTP {resp.status_code}: {safe_detail}".strip(),
                status_code=resp.status_code,
                retryable=True,
                error_code=error_code,
                is_timeout=(resp.status_code == 408),
            )

        raise PeyApiError(
            f"Pey POST {path} rejected with HTTP {resp.status_code}: {safe_detail}".strip(),
            status_code=resp.status_code,
            retryable=False,
            error_code=error_code,
            is_timeout=False,
        )

    def _get_transaction_path(self, path: str) -> PeyTransaction | None:
        if not self._api_key:
            raise PeyApiError("Missing Pey API key", retryable=False)
        try:
            resp = self._client.get(path, headers=self._headers())
        except httpx.TimeoutException as exc:
            raise PeyApiError(
                f"Pey GET {path} timed out",
                retryable=True,
                is_timeout=True,
            ) from exc
        except httpx.RequestError as exc:
            raise PeyApiError(
                redact_phone(f"Pey GET {path} transport error: {exc}"),
                retryable=True,
            ) from exc

        if resp.status_code == 404:
            return None
        if resp.status_code == 408 or resp.status_code == 429 or resp.status_code >= 500:
            raise PeyApiError(
                f"Pey GET {path} transient HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=True,
                is_timeout=(resp.status_code == 408),
            )
        if resp.status_code >= 400:
            raise PeyApiError(
                f"Pey GET {path} rejected with HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=False,
            )

        try:
            body = resp.json()
        except ValueError as exc:
            raise PeyApiError(
                f"Pey GET {path} returned invalid JSON",
                status_code=resp.status_code,
                retryable=True,
            ) from exc

        if isinstance(body, list):
            if not body:
                return None
            paid = [
                item
                for item in body
                if isinstance(item, Mapping) and str(item.get("status") or "").upper() == "PAID"
            ]
            chosen = paid[0] if paid else body[0]
            if not isinstance(chosen, Mapping):
                return None
            return _parse_pey_transaction(chosen)

        if isinstance(body, Mapping):
            if "transaction" in body and isinstance(body["transaction"], Mapping):
                return _parse_pey_transaction(body["transaction"])
            if "transactions" in body and isinstance(body["transactions"], list):
                txs = body["transactions"]
                if not txs:
                    return None
                paid = [
                    item
                    for item in txs
                    if isinstance(item, Mapping) and str(item.get("status") or "").upper() == "PAID"
                ]
                chosen = paid[0] if paid else txs[0]
                if not isinstance(chosen, Mapping):
                    return None
                return _parse_pey_transaction(chosen)
            if not body:
                return None
            return _parse_pey_transaction(body)

        raise PeyApiError(f"Pey GET {path} returned unexpected JSON shape", retryable=False)
