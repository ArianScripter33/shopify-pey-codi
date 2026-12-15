"""Checkout session service: Shopify webhook ingestion and adaptive CoDi attempt issuance."""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Literal

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import (
    PeyApiError,
    StateConflictError,
    ValidationError,
)
from shopify_codi.domain.models import (
    Attempt,
    AttemptStatus,
    Channel,
    Order,
    OrderStatus,
    WebhookProvider,
    centavos_to_pesos_decimal,
    normalize_mx_phone_10d,
    redact_phone,
    sanitize_concept,
)
from shopify_codi.domain.policy_interface import (
    BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
    CNBV_MTU_ADVISORY_CENTAVOS,
    ChannelContext,
    ChannelDecision,
    CodiPolicyProtocol,
)
from shopify_codi.optimizer import compute_adaptive_hold_ttl_seconds
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.services.scheduler_client import (
    NoopSchedulerClient,
    ReconcileSchedulerProtocol,
)
from shopify_codi.shopify.webhooks import (
    extract_shopify_headers,
    parse_draft_orders_create,
    parse_orders_cancelled,
    parse_orders_create,
    verify_shopify_hmac,
)
from shopify_codi.storage.dynamo_repo import DynamoRepository


def _epoch_to_iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _serialize_attempt_public(attempt: Attempt | None) -> dict[str, Any] | None:
    if attempt is None:
        return None
    payload: dict[str, Any] = {
        "attempt_id": attempt.attempt_id,
        "channel": attempt.channel.value,
        "status": attempt.status.value,
        "requested_amount_centavos": attempt.requested_amount_centavos,
        "qr_string": attempt.qr_string,
        "expiration_seconds": attempt.expiration_seconds,
        "expires_at_epoch": attempt.expires_at_epoch,
    }
    if attempt.payment_link_url is not None:
        payload["payment_link_url"] = attempt.payment_link_url
    if attempt.pey_payment_link_id is not None:
        payload["pey_payment_link_id"] = attempt.pey_payment_link_id
    if attempt.is_multiple_payments:
        payload["is_multiple_payments"] = True
    if attempt.has_tip:
        payload["has_tip"] = True
    return payload


def _serialize_policy_decision(decision: ChannelDecision) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "selected_channel": decision.selected_channel,
        "fallback_channel": decision.fallback_channel,
        "reason": decision.reason,
    }
    if decision.fallback_rail is not None:
        payload["fallback_rail"] = decision.fallback_rail
    if decision.exceeds_codi_cap:
        payload["exceeds_codi_cap"] = True
    if decision.exceeds_mtu_advisory:
        payload["exceeds_mtu_advisory"] = True
    if decision.mtu_advisory_centavos is not None:
        payload["mtu_advisory_centavos"] = decision.mtu_advisory_centavos
    if decision.advisory_fallback_rail is not None:
        payload["advisory_fallback_rail"] = decision.advisory_fallback_rail
    if decision.observation_mode:
        payload["observation_mode"] = True
    if decision.circuit_breaker_open:
        payload["circuit_breaker_open"] = True
    if decision.shadow_channel is not None:
        payload["shadow_channel"] = decision.shadow_channel
    if decision.d_star is not None:
        payload["d_star"] = decision.d_star
    if decision.effective_kappa is not None:
        payload["effective_kappa"] = decision.effective_kappa
    return payload


class DefaultFallbackPolicy:
    """Simple fallback CodiPolicyProtocol used when AdaptiveCodiPolicy is not injected."""

    def __init__(
        self,
        *,
        codi_cap_centavos: int = BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
        mtu_advisory_centavos: int = CNBV_MTU_ADVISORY_CENTAVOS,
        high_cap_fallback_rail: Literal["PAYMENT_LINK", "SPEI_CLABE"] = "PAYMENT_LINK",
    ) -> None:
        if codi_cap_centavos <= 0:
            raise ValueError("codi_cap_centavos must be positive")
        if mtu_advisory_centavos < 0:
            raise ValueError("mtu_advisory_centavos must be non-negative")
        if high_cap_fallback_rail not in {"PAYMENT_LINK", "SPEI_CLABE"}:
            raise ValueError("high_cap_fallback_rail must be 'PAYMENT_LINK' or 'SPEI_CLABE'")
        self.codi_cap_centavos = codi_cap_centavos
        self.mtu_advisory_centavos = mtu_advisory_centavos
        self.high_cap_fallback_rail: Literal["PAYMENT_LINK", "SPEI_CLABE"] = high_cap_fallback_rail

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision:
        exceeds_mtu = (
            self.mtu_advisory_centavos > 0 and ctx.ticket_centavos > self.mtu_advisory_centavos
        )
        mtu_decision_val = self.mtu_advisory_centavos if self.mtu_advisory_centavos > 0 else None
        advisory_rail: Literal["PAYMENT_LINK", "SPEI_CLABE"] | None = (
            self.high_cap_fallback_rail if exceeds_mtu else None
        )
        if ctx.ticket_centavos > self.codi_cap_centavos:
            return ChannelDecision(
                selected_channel=self.high_cap_fallback_rail,
                fallback_channel=None,
                fallback_rail=self.high_cap_fallback_rail,
                exceeds_codi_cap=True,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=mtu_decision_val,
                advisory_fallback_rail=advisory_rail,
                reason="banxico_codi_cap_circular_2_2025_fallback",
                ucb_scores={"QR": 0.0, "PN": 0.0, self.high_cap_fallback_rail: 1.0},
            )
        if not ctx.has_valid_phone or ctx.previous_pn_failures > 0:
            return ChannelDecision(
                selected_channel="QR",
                fallback_channel=None,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=mtu_decision_val,
                advisory_fallback_rail=advisory_rail,
                reason="default_qr_no_phone_or_prior_pn_failure",
                ucb_scores={"QR": 1.0, "PN": 0.0},
            )
        if ctx.device_surface in {"mobile_inapp_webview", "mobile_browser"}:
            return ChannelDecision(
                selected_channel="PN",
                fallback_channel="QR",
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=mtu_decision_val,
                advisory_fallback_rail=advisory_rail,
                reason="default_mobile_pn_with_qr_fallback",
                ucb_scores={"QR": 0.5, "PN": 0.8},
            )
        return ChannelDecision(
            selected_channel="QR",
            fallback_channel=None,
            exceeds_codi_cap=False,
            exceeds_mtu_advisory=exceeds_mtu,
            mtu_advisory_centavos=mtu_decision_val,
            advisory_fallback_rail=advisory_rail,
            reason="default_desktop_qr",
            ucb_scores={"QR": 0.9, "PN": 0.4},
        )

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
    ) -> int | None:
        del channel, ticket_centavos
        if poll_count == 0:
            return 20
        if elapsed_seconds < 300:
            return 30
        return 60

    def record_outcome(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None:
        del ctx, channel, completed, latency_seconds


class CheckoutService:
    """Coordinates Shopify webhook ingestion, checkout session queries, and CoDi issuance."""

    def __init__(
        self,
        *,
        repo: DynamoRepository,
        pey_client: PeyCoDiClient | None,
        settings: Settings,
        policy: CodiPolicyProtocol | None = None,
        scheduler_client: ReconcileSchedulerProtocol | None = None,
        now_epoch_fn: Callable[[], int] | None = None,
    ) -> None:
        self._repo = repo
        self._pey_client = pey_client
        self._settings = settings
        self._policy: CodiPolicyProtocol = policy or DefaultFallbackPolicy(
            codi_cap_centavos=settings.codi_cap_centavos,
            mtu_advisory_centavos=settings.mtu_advisory_centavos,
            high_cap_fallback_rail=(
                "PAYMENT_LINK" if settings.enable_payment_link_fallback else "SPEI_CLABE"
            ),
        )
        self._scheduler_client: ReconcileSchedulerProtocol = (
            scheduler_client or NoopSchedulerClient()
        )
        self._now_epoch_fn = now_epoch_fn or (lambda: int(time.time()))

    def ingest_shopify_webhook(
        self,
        *,
        raw_body: bytes,
        headers: Mapping[str, str],
        shopify_webhook_secret: str,
    ) -> dict[str, Any]:
        """Verify HMAC, deduplicate inbox, and ingest Shopify order/draft/cancel webhooks."""
        norm_headers = {
            str(k).strip().lower(): str(v)
            for k, v in headers.items()
            if k is not None and v is not None
        }
        verify_shopify_hmac(
            raw_body,
            norm_headers.get("x-shopify-hmac-sha256"),
            shopify_webhook_secret,
        )
        shop_domain, topic, webhook_id = extract_shopify_headers(norm_headers)

        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)
        payload_sha256 = hashlib.sha256(raw_body).hexdigest()

        _, claimed = self._repo.claim_webhook_delivery(
            provider=WebhookProvider.SHOPIFY,
            delivery_id=webhook_id,
            payload_sha256=payload_sha256,
            event_type=topic,
            now_epoch=now_epoch,
            now_iso=now_iso,
            lease_seconds=self._settings.webhook_lease_seconds,
            ttl_seconds=self._settings.webhook_inbox_ttl_seconds,
        )
        if not claimed:
            return {"status": "duplicate", "delivery_id": webhook_id, "topic": topic}

        try:
            try:
                payload = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValidationError("Invalid Shopify webhook JSON body") from exc
            if not isinstance(payload, dict):
                raise ValidationError("Shopify webhook payload must be a JSON object")

            result = self._dispatch_shopify_topic(
                topic=topic,
                shop_domain=shop_domain,
                payload=payload,
                now_iso=now_iso,
            )
            self._repo.complete_webhook_delivery(WebhookProvider.SHOPIFY, webhook_id)
            return result
        except Exception as exc:
            self._repo.fail_webhook_delivery(
                WebhookProvider.SHOPIFY,
                webhook_id,
                redact_phone(str(exc)),
            )
            raise

    def _dispatch_shopify_topic(
        self,
        *,
        topic: str,
        shop_domain: str,
        payload: dict[str, Any],
        now_iso: str,
    ) -> dict[str, Any]:
        if topic == "orders/create":
            parsed = parse_orders_create(payload, shop_domain)
            order = Order(
                shop_domain=parsed.shop_domain,
                shopify_order_id=parsed.shopify_order_id,
                shopify_order_gid=parsed.shopify_order_gid,
                shopify_draft_order_gid=parsed.shopify_draft_order_gid,
                order_name=parsed.order_name,
                order_token=parsed.order_token,
                currency=parsed.currency,
                expected_amount_centavos=parsed.expected_amount_centavos,
                device_surface=parsed.device_surface,
                has_valid_phone=parsed.has_valid_phone,
                order_flow=parsed.order_flow,
                vertical=parsed.vertical,
                created_at=now_iso,
                updated_at=now_iso,
            )
            stored, created = self._repo.create_order(order)
            return {
                "status": "created" if created else "duplicate_order",
                "order_token": stored.order_token,
                "shopify_order_id": stored.shopify_order_id,
            }

        if topic == "draft_orders/create":
            parsed_draft = parse_draft_orders_create(payload, shop_domain)
            if parsed_draft.linked_order_id is not None:
                existing = self._repo.get_order(shop_domain, parsed_draft.linked_order_id)
                if existing is not None:
                    if existing.shopify_draft_order_gid == parsed_draft.shopify_draft_order_gid:
                        return {
                            "status": "duplicate_order",
                            "order_token": existing.order_token,
                            "shopify_order_id": existing.shopify_order_id,
                        }
                    updated = self._repo.attach_draft_order_gid(
                        shop_domain,
                        parsed_draft.linked_order_id,
                        parsed_draft.shopify_draft_order_gid,
                        existing.version,
                        now_iso,
                    )
                    return {
                        "status": "draft_attached",
                        "order_token": updated.order_token,
                        "shopify_order_id": updated.shopify_order_id,
                    }

            draft_order = Order(
                shop_domain=parsed_draft.shop_domain,
                shopify_order_id=parsed_draft.shopify_order_id,
                shopify_order_gid=None,
                shopify_draft_order_gid=parsed_draft.shopify_draft_order_gid,
                order_name=parsed_draft.order_name,
                order_token=parsed_draft.order_token,
                currency=parsed_draft.currency,
                expected_amount_centavos=parsed_draft.expected_amount_centavos,
                device_surface=parsed_draft.device_surface,
                has_valid_phone=parsed_draft.has_valid_phone,
                order_flow=parsed_draft.order_flow,
                vertical=parsed_draft.vertical,
                created_at=now_iso,
                updated_at=now_iso,
            )
            stored, created = self._repo.create_order(draft_order)
            return {
                "status": "created" if created else "duplicate_order",
                "order_token": stored.order_token,
                "shopify_order_id": stored.shopify_order_id,
            }

        if topic == "orders/cancelled":
            parsed_cancel = parse_orders_cancelled(payload, shop_domain)
            cancelled, expired_attempts = self._repo.cancel_order(
                shop_domain, parsed_cancel.shopify_order_id, now_iso
            )
            return {
                "status": "cancelled" if cancelled is not None else "not_found",
                "shopify_order_id": parsed_cancel.shopify_order_id,
                "order_status": cancelled.status.value if cancelled is not None else None,
                "expired_attempts": len(expired_attempts),
            }

        raise ValidationError(f"Unsupported Shopify webhook topic: {topic}")

    def _threshold_flags(
        self, amount_centavos: int
    ) -> tuple[bool, bool, Literal["PAYMENT_LINK", "SPEI_CLABE"] | None, int | None]:
        exceeds_cap = amount_centavos > self._settings.codi_cap_centavos
        exceeds_mtu = (
            self._settings.mtu_advisory_centavos > 0
            and amount_centavos > self._settings.mtu_advisory_centavos
        )
        advisory_rail: Literal["PAYMENT_LINK", "SPEI_CLABE"] | None = (
            ("PAYMENT_LINK" if self._settings.enable_payment_link_fallback else "SPEI_CLABE")
            if exceeds_mtu
            else None
        )
        decision_mtu_centavos = (
            self._settings.mtu_advisory_centavos
            if self._settings.mtu_advisory_centavos > 0
            else None
        )
        return exceeds_cap, exceeds_mtu, advisory_rail, decision_mtu_centavos

    def _attach_threshold_fields(
        self,
        payload: dict[str, Any],
        *,
        order: Order,
        amount_centavos: int,
    ) -> dict[str, Any]:
        exceeds_cap, exceeds_mtu, advisory_rail, _ = self._threshold_flags(amount_centavos)
        payload["exceeds_codi_cap"] = exceeds_cap
        payload["codi_cap_centavos"] = self._settings.codi_cap_centavos
        payload["exceeds_mtu_advisory"] = exceeds_mtu
        payload["mtu_advisory_centavos"] = self._settings.mtu_advisory_centavos
        payload["advisory_fallback_rail"] = advisory_rail
        if (
            exceeds_mtu
            and not exceeds_cap
            and not self._settings.enable_payment_link_fallback
        ):
            payload["spei_advisory"] = self._build_spei_fallback(
                order=order, amount_centavos=amount_centavos
            )
        return payload

    def _build_session_payload(self, order: Order) -> dict[str, Any]:
        active = (
            self._repo.get_attempt(order.shop_domain, order.shopify_order_id, order.active_attempt_id)
            if order.active_attempt_id
            else None
        )
        exceeds_cap, exceeds_mtu, advisory_rail, _ = self._threshold_flags(
            order.remaining_amount_centavos
        )
        payload: dict[str, Any] = {
            "order_token": order.order_token,
            "order_name": order.order_name,
            "shop_domain": order.shop_domain,
            "shopify_order_id": order.shopify_order_id,
            "status": order.status.value,
            "currency": order.currency,
            "expected_amount_centavos": order.expected_amount_centavos,
            "paid_amount_centavos": order.paid_amount_centavos,
            "remaining_amount_centavos": order.remaining_amount_centavos,
            "exceeds_codi_cap": exceeds_cap,
            "codi_cap_centavos": self._settings.codi_cap_centavos,
            "exceeds_mtu_advisory": exceeds_mtu,
            "mtu_advisory_centavos": self._settings.mtu_advisory_centavos,
            "advisory_fallback_rail": advisory_rail,
            "active_attempt": _serialize_attempt_public(active),
        }
        if exceeds_cap and not self._settings.enable_payment_link_fallback:
            payload["fallback_rail"] = "SPEI_CLABE"
            payload["spei_fallback"] = self._build_spei_fallback(
                order=order, amount_centavos=order.remaining_amount_centavos
            )
        elif exceeds_mtu and not exceeds_cap and not self._settings.enable_payment_link_fallback:
            payload["spei_advisory"] = self._build_spei_fallback(
                order=order, amount_centavos=order.remaining_amount_centavos
            )
        return payload

    def _build_spei_fallback(self, *, order: Order, amount_centavos: int) -> dict[str, Any]:
        return {
            "clabe": self._settings.fallback_spei_clabe or "000000000000000000",
            "amount_centavos": amount_centavos,
            "amount_mxn": str(centavos_to_pesos_decimal(amount_centavos)),
            "concept": sanitize_concept(f"Orden {order.order_name}", max_length=40),
        }

    def _cancel_attempt_schedule_best_effort(self, attempt: Attempt) -> None:
        if not attempt.reconcile_schedule_name:
            return
        try:
            self._scheduler_client.cancel_schedule(attempt.reconcile_schedule_name)
        except Exception:
            pass

    def _schedule_attempt_poll(
        self,
        *,
        attempt: Attempt,
        run_at_epoch: int,
        now_iso: str,
    ) -> Attempt:
        if isinstance(self._scheduler_client, NoopSchedulerClient):
            return attempt
        if attempt.status not in {
            AttemptStatus.AWAITING_PAYMENT,
            AttemptStatus.OUTCOME_UNKNOWN,
        }:
            return attempt
        schedule_name = self._scheduler_client.schedule_attempt_reconcile(
            attempt_id=attempt.attempt_id,
            shop_domain=attempt.shop_domain,
            shopify_order_id=attempt.shopify_order_id,
            run_at_epoch=run_at_epoch,
            poll_count=attempt.poll_count,
        )
        try:
            return self._repo.update_attempt_schedule_name(
                attempt.shop_domain,
                attempt.shopify_order_id,
                attempt.attempt_id,
                schedule_name,
                attempt.version,
                now_iso,
            )
        except StateConflictError:
            return (
                self._repo.get_attempt(
                    attempt.shop_domain, attempt.shopify_order_id, attempt.attempt_id
                )
                or attempt
            )

    def get_session(self, order_token: str) -> dict[str, Any] | None:
        """Return public checkout session details without any raw phone PII."""
        order = self._repo.get_order_by_token(order_token)
        if order is None:
            return None
        return self._build_session_payload(order)

    def get_session_by_order(self, shop_domain: str, shopify_order_id: str) -> dict[str, Any] | None:
        """Return public checkout session details looked up by shop_domain + shopify_order_id."""
        clean_shop = (shop_domain or "").strip().lower()
        clean_order_id = (shopify_order_id or "").strip()
        if not clean_shop or not clean_order_id:
            return None
        order = self._repo.get_order(clean_shop, clean_order_id)
        if order is None:
            return None
        return self._build_session_payload(order)

    def get_status(self, order_token: str) -> dict[str, Any] | None:
        """Return lightweight polling status for checkout UI without raw phone PII."""
        order = self._repo.get_order_by_token(order_token)
        if order is None:
            return None
        active = (
            self._repo.get_attempt(order.shop_domain, order.shopify_order_id, order.active_attempt_id)
            if order.active_attempt_id
            else None
        )
        exceeds_cap, exceeds_mtu, advisory_rail, _ = self._threshold_flags(
            order.remaining_amount_centavos
        )
        payload: dict[str, Any] = {
            "order_token": order.order_token,
            "status": order.status.value,
            "paid_amount_centavos": order.paid_amount_centavos,
            "remaining_amount_centavos": order.remaining_amount_centavos,
            "shopify_sync_status": order.shopify_sync_status.value,
            "exceeds_codi_cap": exceeds_cap,
            "codi_cap_centavos": self._settings.codi_cap_centavos,
            "exceeds_mtu_advisory": exceeds_mtu,
            "mtu_advisory_centavos": self._settings.mtu_advisory_centavos,
            "advisory_fallback_rail": advisory_rail,
            "active_attempt": _serialize_attempt_public(active),
            "updated_at": order.updated_at,
        }
        if exceeds_cap and not self._settings.enable_payment_link_fallback:
            payload["fallback_rail"] = "SPEI_CLABE"
            payload["spei_fallback"] = self._build_spei_fallback(
                order=order, amount_centavos=order.remaining_amount_centavos
            )
        elif exceeds_mtu and not exceeds_cap and not self._settings.enable_payment_link_fallback:
            payload["spei_advisory"] = self._build_spei_fallback(
                order=order, amount_centavos=order.remaining_amount_centavos
            )
        return payload

    def issue_codi_attempt(
        self,
        *,
        order_token: str,
        amount_centavos: int | None = None,
        channel_override: Literal["QR", "PN", "PAYMENT_LINK"] | None = None,
        phone_number: str | None = None,
        device_surface: str | None = None,
        is_multiple_payments: bool | None = None,
        has_tip: bool = False,
    ) -> dict[str, Any]:
        """Select CoDi/Payment Link channel, enforce Banxico cap, reserve attempt, and dispatch."""
        order = self._repo.get_order_by_token(order_token)
        if order is None:
            raise LookupError(f"Unknown order_token: {order_token}")

        if order.status not in {
            OrderStatus.PENDING_PAYMENT,
            OrderStatus.CODI_ISSUED,
            OrderStatus.PARTIALLY_PAID,
        }:
            raise StateConflictError(f"Order is not payable in status {order.status.value}")

        requested_amount = (
            order.remaining_amount_centavos if amount_centavos is None else amount_centavos
        )
        if (
            isinstance(requested_amount, bool)
            or not isinstance(requested_amount, int)
            or requested_amount <= 0
            or requested_amount > order.remaining_amount_centavos
        ):
            raise ValidationError(
                "Requested CoDi amount must be a positive integer <= remaining_amount_centavos"
            )

        normalized_phone: str | None = None
        if phone_number is not None and phone_number != "":
            normalized_phone = normalize_mx_phone_10d(phone_number)

        if channel_override not in {None, "QR", "PN", "PAYMENT_LINK"}:
            raise ValidationError(f"Invalid channel_override: {channel_override!r}")
        if channel_override == "PN" and normalized_phone is None:
            raise ValidationError(
                "A valid 10-digit MX phone_number is required for channel_override='PN'"
            )

        if device_surface is not None:
            if not isinstance(device_surface, str) or not device_surface.strip():
                raise ValidationError("device_surface must be a non-empty string")
            resolved_device_surface = device_surface.strip()
        else:
            resolved_device_surface = order.device_surface or "mobile_browser"

        exceeds_cap, exceeds_mtu, advisory_rail, decision_mtu_centavos = self._threshold_flags(
            requested_amount
        )
        if exceeds_cap:
            if (
                channel_override in {"QR", "PN"}
                and not self._settings.allow_above_codi_cap_override
            ):
                raise ValidationError(
                    f"Requested amount {requested_amount} centavos exceeds Banxico Circular 2/2025 "
                    f"CoDi cap (~6,000 UDIs / {self._settings.codi_cap_centavos} centavos)"
                )
            if (
                channel_override in {None, "PAYMENT_LINK"}
                and not self._settings.enable_payment_link_fallback
            ):
                spei_decision = ChannelDecision(
                    selected_channel="SPEI_CLABE",
                    fallback_channel=None,
                    fallback_rail="SPEI_CLABE",
                    exceeds_codi_cap=True,
                    exceeds_mtu_advisory=exceeds_mtu,
                    mtu_advisory_centavos=decision_mtu_centavos,
                    advisory_fallback_rail=advisory_rail,
                    reason="banxico_codi_cap_circular_2_2025_fallback",
                )
                return self._attach_threshold_fields(
                    {
                        "order_token": order.order_token,
                        "status": order.status.value,
                        "attempt": None,
                        "fallback_rail": "SPEI_CLABE",
                        "spei_fallback": self._build_spei_fallback(
                            order=order, amount_centavos=requested_amount
                        ),
                        "policy_decision": _serialize_policy_decision(spei_decision),
                    },
                    order=order,
                    amount_centavos=requested_amount,
                )

        if self._pey_client is None:
            raise RuntimeError("PeyCoDiClient is required to issue CoDi attempts")

        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)

        attempts = self._repo.list_attempts_for_order(order.shop_domain, order.shopify_order_id)
        previous_pn_failures = sum(
            1
            for item in attempts
            if item.channel == Channel.PN
            and item.status
            in {
                AttemptStatus.FAILED_PRE_SEND,
                AttemptStatus.OUTCOME_UNKNOWN,
                AttemptStatus.EXPIRED,
            }
        )

        if order.active_attempt_id:
            active = self._repo.get_attempt(
                order.shop_domain, order.shopify_order_id, order.active_attempt_id
            )
            if active is not None:
                if active.status in {
                    AttemptStatus.RESERVED,
                    AttemptStatus.IN_FLIGHT,
                    AttemptStatus.OUTCOME_UNKNOWN,
                }:
                    raise StateConflictError(
                        f"Active attempt {active.attempt_id} is {active.status.value}"
                    )
                if active.status == AttemptStatus.AWAITING_PAYMENT:
                    if active.expires_at_epoch <= now_epoch:
                        self._repo.expire_attempt(
                            order.shop_domain,
                            order.shopify_order_id,
                            active.attempt_id,
                            active.version,
                            now_iso,
                        )
                        self._cancel_attempt_schedule_best_effort(active)
                    elif (
                        active.requested_amount_centavos == requested_amount
                        and (channel_override is None or channel_override == active.channel.value)
                    ):
                        reused_channel: Literal["QR", "PN", "PAYMENT_LINK", "SPEI_CLABE"] = (
                            active.channel.value
                            if active.channel.value in {"QR", "PN", "PAYMENT_LINK", "SPEI_CLABE"}
                            else "QR"
                        )  # type: ignore[assignment]
                        reused_decision = ChannelDecision(
                            selected_channel=reused_channel,
                            fallback_channel=None,
                            fallback_rail=active.fallback_rail if exceeds_cap else None,
                            exceeds_codi_cap=exceeds_cap,
                            exceeds_mtu_advisory=exceeds_mtu,
                            mtu_advisory_centavos=decision_mtu_centavos,
                            advisory_fallback_rail=advisory_rail,
                            reason="existing_active_attempt",
                        )
                        return self._attach_threshold_fields(
                            {
                                "order_token": order.order_token,
                                "status": order.status.value,
                                "attempt": _serialize_attempt_public(active),
                                "policy_decision": _serialize_policy_decision(reused_decision),
                                "idempotent_reuse": True,
                            },
                            order=order,
                            amount_centavos=requested_amount,
                        )
                    else:
                        self._repo.supersede_attempt(
                            order.shop_domain,
                            order.shopify_order_id,
                            active.attempt_id,
                            active.version,
                            now_iso,
                        )
                        self._cancel_attempt_schedule_best_effort(active)

        ctx = ChannelContext(
            device_surface=resolved_device_surface,
            ticket_centavos=requested_amount,
            has_valid_phone=(normalized_phone is not None),
            order_flow=order.order_flow,
            vertical=order.vertical,
            previous_pn_failures=previous_pn_failures,
        )
        decision = self._policy.select_channel(ctx)
        three_arm_enabled = bool(
            self._settings.enable_3arm_routing
            or getattr(getattr(self._policy, "bandit", None), "enable_payment_link_arm", False)
        )
        disallowed_below_cap_channel = (
            decision.selected_channel == "SPEI_CLABE"
            or (decision.selected_channel == "PAYMENT_LINK" and not three_arm_enabled)
        )
        if (
            channel_override is None
            and not exceeds_cap
            and (decision.exceeds_codi_cap or disallowed_below_cap_channel)
        ):
            decision = DefaultFallbackPolicy(
                codi_cap_centavos=self._settings.codi_cap_centavos,
                mtu_advisory_centavos=self._settings.mtu_advisory_centavos,
                high_cap_fallback_rail=(
                    "PAYMENT_LINK" if self._settings.enable_payment_link_fallback else "SPEI_CLABE"
                ),
            ).select_channel(ctx)

        if channel_override == "PN":
            selected_channel = Channel.PN
            decision = ChannelDecision(
                selected_channel="PN",
                fallback_channel="QR",
                fallback_rail=None,
                exceeds_codi_cap=exceeds_cap,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason="channel_override_pn",
                ucb_scores=decision.ucb_scores,
            )
        elif channel_override == "QR":
            selected_channel = Channel.QR
            decision = ChannelDecision(
                selected_channel="QR",
                fallback_channel=None,
                fallback_rail=None,
                exceeds_codi_cap=exceeds_cap,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason="channel_override_qr",
                ucb_scores=decision.ucb_scores,
            )
        elif channel_override == "PAYMENT_LINK":
            selected_channel = Channel.PAYMENT_LINK
            decision = ChannelDecision(
                selected_channel="PAYMENT_LINK",
                fallback_channel=None,
                fallback_rail="PAYMENT_LINK" if exceeds_cap else None,
                exceeds_codi_cap=exceeds_cap,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason=(
                    "banxico_codi_cap_circular_2_2025_fallback"
                    if exceeds_cap
                    else "channel_override_payment_link"
                ),
                ucb_scores=decision.ucb_scores,
            )
        elif exceeds_cap:
            selected_channel = Channel.PAYMENT_LINK
            decision = ChannelDecision(
                selected_channel="PAYMENT_LINK",
                fallback_channel=None,
                fallback_rail="PAYMENT_LINK",
                exceeds_codi_cap=True,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason="banxico_codi_cap_circular_2_2025_fallback",
                ucb_scores=decision.ucb_scores,
            )
        elif decision.selected_channel == "SPEI_CLABE":
            if self._settings.enable_payment_link_fallback:
                selected_channel = Channel.PAYMENT_LINK
                decision = decision.model_copy(
                    update={
                        "selected_channel": "PAYMENT_LINK",
                        "fallback_rail": "PAYMENT_LINK" if exceeds_cap else None,
                        "exceeds_codi_cap": exceeds_cap,
                        "exceeds_mtu_advisory": exceeds_mtu,
                        "mtu_advisory_centavos": decision_mtu_centavos,
                        "advisory_fallback_rail": advisory_rail,
                    }
                )
            else:
                decision = decision.model_copy(
                    update={
                        "exceeds_codi_cap": exceeds_cap,
                        "exceeds_mtu_advisory": exceeds_mtu,
                        "mtu_advisory_centavos": decision_mtu_centavos,
                        "advisory_fallback_rail": advisory_rail,
                    }
                )
                return self._attach_threshold_fields(
                    {
                        "order_token": order.order_token,
                        "status": order.status.value,
                        "attempt": None,
                        "fallback_rail": "SPEI_CLABE",
                        "spei_fallback": self._build_spei_fallback(
                            order=order, amount_centavos=requested_amount
                        ),
                        "policy_decision": _serialize_policy_decision(decision),
                    },
                    order=order,
                    amount_centavos=requested_amount,
                )
        else:
            selected_channel = Channel(decision.selected_channel)
            if selected_channel == Channel.PN and normalized_phone is None:
                selected_channel = Channel.QR
                decision = decision.model_copy(
                    update={
                        "selected_channel": "QR",
                        "fallback_channel": None,
                        "reason": f"{decision.reason}->no_phone_qr_fallback",
                    }
                )
            decision = decision.model_copy(
                update={
                    "fallback_rail": None,
                    "exceeds_codi_cap": False,
                    "exceeds_mtu_advisory": exceeds_mtu,
                    "mtu_advisory_centavos": decision_mtu_centavos,
                    "advisory_fallback_rail": advisory_rail,
                }
            )

        return self._reserve_and_dispatch(
            order_token=order_token,
            requested_amount=requested_amount,
            channel=selected_channel,
            decision=decision,
            ctx=ctx,
            normalized_phone=normalized_phone,
            is_multiple_payments=is_multiple_payments,
            has_tip=has_tip,
        )

    def _reserve_and_dispatch(
        self,
        *,
        order_token: str,
        requested_amount: int,
        channel: Channel,
        decision: ChannelDecision,
        ctx: ChannelContext,
        normalized_phone: str | None,
        is_multiple_payments: bool | None = None,
        has_tip: bool = False,
    ) -> dict[str, Any]:
        assert self._pey_client is not None
        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)

        order = self._repo.get_order_by_token(order_token)
        if order is None:
            raise LookupError(f"Unknown order_token: {order_token}")
        if order.status not in {
            OrderStatus.PENDING_PAYMENT,
            OrderStatus.CODI_ISSUED,
            OrderStatus.PARTIALLY_PAID,
        }:
            raise StateConflictError(f"Order is not payable in status {order.status.value}")
        if requested_amount > order.remaining_amount_centavos:
            raise StateConflictError(
                "Requested CoDi amount exceeds current remaining_amount_centavos"
            )

        ttl_channel: Literal["QR", "PN", "PAYMENT_LINK", "SPEI_CLABE"] = (
            channel.value
            if channel.value in {"QR", "PN", "PAYMENT_LINK", "SPEI_CLABE"}
            else "QR"  # type: ignore[assignment]
        )
        expiration_seconds = compute_adaptive_hold_ttl_seconds(
            ttl_channel,
            ctx.device_surface,
            self._settings,
        )
        resolved_is_multiple = (
            (True if is_multiple_payments is None else bool(is_multiple_payments))
            if channel == Channel.PAYMENT_LINK
            else False
        )
        resolved_has_tip = bool(has_tip) if channel == Channel.PAYMENT_LINK else False
        attempt_id = f"att_{uuid.uuid4().hex[:16]}"
        draft_attempt = Attempt(
            attempt_id=attempt_id,
            shop_domain=order.shop_domain,
            shopify_order_id=order.shopify_order_id,
            channel=channel,
            requested_amount_centavos=requested_amount,
            status=AttemptStatus.RESERVED,
            is_multiple_payments=resolved_is_multiple,
            has_tip=resolved_has_tip,
            fallback_rail=decision.fallback_rail,
            expiration_seconds=expiration_seconds,
            expires_at_epoch=now_epoch + expiration_seconds,
            idempotency_key=f"{order.shopify_order_id}:{attempt_id}",
            created_at=now_iso,
            updated_at=now_iso,
        )
        updated_order, reserved = self._repo.reserve_attempt(
            order.shop_domain,
            order.shopify_order_id,
            draft_attempt,
            order.version,
            now_iso,
            previous_attempt_id=order.active_attempt_id,
        )
        in_flight = self._repo.transition_attempt_to_in_flight(
            order.shop_domain,
            order.shopify_order_id,
            reserved.attempt_id,
            reserved.version,
            now_iso,
        )

        policy_channel: Literal["QR", "PN", "PAYMENT_LINK"] = (
            channel.value if channel.value in {"QR", "PN", "PAYMENT_LINK"} else "QR"  # type: ignore[assignment]
        )
        try:
            initial_delay = self._policy.next_poll_delay_seconds(  # type: ignore[call-arg]
                0,
                0,
                policy_channel,
                requested_amount,
                expiration_seconds=expiration_seconds,
            )
        except TypeError:
            initial_delay = self._policy.next_poll_delay_seconds(
                0, 0, policy_channel, requested_amount
            )
        next_poll_at_epoch = now_epoch + (initial_delay if initial_delay is not None else 20)
        concept = f"Orden {order.order_name}"

        try:
            if channel == Channel.QR:
                qr_resp = self._pey_client.create_qr(
                    amount_centavos=requested_amount,
                    concept=concept,
                    expiration_seconds=expiration_seconds,
                    attempt_id=in_flight.attempt_id,
                    shopify_order_id=order.shopify_order_id,
                    shop_domain=order.shop_domain,
                )
                settled_or_awaiting = self._repo.transition_attempt_to_awaiting_payment(
                    order.shop_domain,
                    order.shopify_order_id,
                    in_flight.attempt_id,
                    in_flight.version,
                    now_iso,
                    next_poll_at_epoch=next_poll_at_epoch,
                    pey_qr_id=qr_resp.id,
                    pey_payable_id=qr_resp.id,
                    qr_string=qr_resp.qr_string,
                )
            elif channel == Channel.PAYMENT_LINK:
                link_resp = self._pey_client.create_payment_link(
                    amount_centavos=requested_amount,
                    concept=concept,
                    expiration_seconds=expiration_seconds,
                    attempt_id=in_flight.attempt_id,
                    shopify_order_id=order.shopify_order_id,
                    shop_domain=order.shop_domain,
                    is_multiple_payments=resolved_is_multiple,
                    has_tip=resolved_has_tip,
                )
                settled_or_awaiting = self._repo.transition_attempt_to_awaiting_payment(
                    order.shop_domain,
                    order.shopify_order_id,
                    in_flight.attempt_id,
                    in_flight.version,
                    now_iso,
                    next_poll_at_epoch=next_poll_at_epoch,
                    pey_payment_link_id=link_resp.id,
                    payment_link_url=link_resp.url,
                    pey_payable_id=link_resp.id,
                )
            else:
                assert normalized_phone is not None
                pn_resp = self._pey_client.create_pn(
                    amount_centavos=requested_amount,
                    phone_number=normalized_phone,
                    concept=concept,
                    expiration_seconds=expiration_seconds,
                    attempt_id=in_flight.attempt_id,
                    shopify_order_id=order.shopify_order_id,
                    shop_domain=order.shop_domain,
                )
                settled_or_awaiting = self._repo.transition_attempt_to_awaiting_payment(
                    order.shop_domain,
                    order.shopify_order_id,
                    in_flight.attempt_id,
                    in_flight.version,
                    now_iso,
                    next_poll_at_epoch=next_poll_at_epoch,
                    pey_codi_id=pn_resp.codi_id,
                    pey_transaction_id=pn_resp.transaction_id,
                    pey_payable_id=pn_resp.payable_id,
                )
        except PeyApiError as exc:
            safe_reason = redact_phone(str(exc))
            if not exc.retryable:
                self._repo.transition_attempt_to_failed_pre_send(
                    order.shop_domain,
                    order.shopify_order_id,
                    in_flight.attempt_id,
                    in_flight.version,
                    safe_reason,
                    now_iso,
                )
                if channel == Channel.PN:
                    self._policy.record_outcome(ctx, "PN", False, 0.0)
                    fallback_decision = ChannelDecision(
                        selected_channel="QR",
                        fallback_channel="QR",
                        fallback_rail=None,
                        exceeds_codi_cap=decision.exceeds_codi_cap,
                        exceeds_mtu_advisory=decision.exceeds_mtu_advisory,
                        mtu_advisory_centavos=decision.mtu_advisory_centavos,
                        advisory_fallback_rail=decision.advisory_fallback_rail,
                        reason=f"{decision.reason}->pn_failed_pre_send_qr_fallback",
                        ucb_scores=decision.ucb_scores,
                    )
                    return self._reserve_and_dispatch(
                        order_token=order_token,
                        requested_amount=requested_amount,
                        channel=Channel.QR,
                        decision=fallback_decision,
                        ctx=ctx,
                        normalized_phone=None,
                    )
                raise

            unknown_attempt = self._repo.transition_attempt_to_outcome_unknown(
                order.shop_domain,
                order.shopify_order_id,
                in_flight.attempt_id,
                in_flight.version,
                next_poll_at_epoch,
                safe_reason,
                now_iso,
            )
            unknown_attempt = self._schedule_attempt_poll(
                attempt=unknown_attempt,
                run_at_epoch=next_poll_at_epoch,
                now_iso=now_iso,
            )
            latest_order = self._repo.get_order(order.shop_domain, order.shopify_order_id) or updated_order
            resp_payload: dict[str, Any] = {
                "order_token": latest_order.order_token,
                "status": latest_order.status.value,
                "attempt": _serialize_attempt_public(unknown_attempt),
                "policy_decision": _serialize_policy_decision(decision),
                "outcome_unknown": True,
            }
            return self._attach_threshold_fields(
                resp_payload, order=latest_order, amount_centavos=requested_amount
            )

        settled_or_awaiting = self._schedule_attempt_poll(
            attempt=settled_or_awaiting,
            run_at_epoch=next_poll_at_epoch,
            now_iso=now_iso,
        )
        latest_order = self._repo.get_order(order.shop_domain, order.shopify_order_id) or updated_order
        resp_payload = {
            "order_token": latest_order.order_token,
            "status": latest_order.status.value,
            "attempt": _serialize_attempt_public(settled_or_awaiting),
            "policy_decision": _serialize_policy_decision(decision),
        }
        return self._attach_threshold_fields(
            resp_payload, order=latest_order, amount_centavos=requested_amount
        )
