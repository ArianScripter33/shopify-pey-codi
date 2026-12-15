"""Reconciliation service: Pey webhooks, Payment Links, bulk sweep, scheduler, and Shopify sync."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import (
    InvalidWebhookSignatureError,
    PeyApiError,
    ShopifyApiError,
    StateConflictError,
    ValidationError,
)
from shopify_codi.domain.models import (
    Attempt,
    AttemptStatus,
    LedgerStatus,
    MerchantSecrets,
    Order,
    OrderStatus,
    ShopifySyncStatus,
    WebhookProvider,
    redact_phone,
)
from shopify_codi.domain.policy_interface import ChannelContext, CodiPolicyProtocol
from shopify_codi.optimizer import CoalescedBatch, plan_coalesced_batches
from shopify_codi.pey.client import (
    PeyCoDiClient,
    PeyPaymentLink,
    PeyTransaction,
    verify_payment_link_against_attempt,
    verify_transaction_against_attempt,
)
from shopify_codi.pey.webhooks import parse_pey_webhook_event, verify_pey_standard_webhook
from shopify_codi.services.checkout_service import DefaultFallbackPolicy
from shopify_codi.services.receipt_notifier import (
    HttpWebhookReceiptNotifier,
    NoopReceiptNotifier,
    ReceiptNotifierProtocol,
    TransactionalReceiptEvent,
)
from shopify_codi.services.scheduler_client import (
    NoopSchedulerClient,
    ReconcileSchedulerProtocol,
)
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository

TenantClientResolver = Callable[
    [str], tuple[PeyCoDiClient, ShopifyAdminGraphQLClient, MerchantSecrets]
]


def _epoch_to_iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class ReconciliationService:
    """Handles Pey webhooks, Payment Links, bulk sweep, active polling, and Shopify GraphQL sync."""

    def __init__(
        self,
        *,
        repo: DynamoRepository,
        pey_client: PeyCoDiClient | None = None,
        shopify_client: ShopifyAdminGraphQLClient | None = None,
        settings: Settings,
        policy: CodiPolicyProtocol | None = None,
        scheduler_client: ReconcileSchedulerProtocol | None = None,
        receipt_notifier: ReceiptNotifierProtocol | None = None,
        tenant_client_resolver: TenantClientResolver | None = None,
        now_epoch_fn: Callable[[], int] | None = None,
    ) -> None:
        self._repo = repo
        self._pey_client = pey_client
        self._shopify_client = shopify_client
        self._settings = settings
        self._policy: CodiPolicyProtocol = policy or DefaultFallbackPolicy()
        self._scheduler_client: ReconcileSchedulerProtocol = (
            scheduler_client or NoopSchedulerClient()
        )
        self._receipt_notifier: ReceiptNotifierProtocol | None = receipt_notifier
        self._tenant_client_resolver = tenant_client_resolver
        self._now_epoch_fn = now_epoch_fn or (lambda: int(time.time()))

    def _resolve_tenant_context(
        self, shop_domain: str | None
    ) -> tuple[
        PeyCoDiClient,
        ShopifyAdminGraphQLClient,
        str | None,
        bool,
        str | None,
    ]:
        if self._tenant_client_resolver is not None and shop_domain:
            pey_c, shopify_c, secrets = self._tenant_client_resolver(shop_domain)
            raw_bank = secrets.pey_bank_account_id
            cleaned_bank = (
                raw_bank.strip()
                if raw_bank and raw_bank.strip() and raw_bank.strip().lower() != "default"
                else None
            )
            return (
                pey_c,
                shopify_c,
                cleaned_bank,
                bool(secrets.allow_test_account_null_id),
                secrets.receipt_webhook_url,
            )

        if self._pey_client is None or self._shopify_client is None:
            raise RuntimeError("pey_client and shopify_client are required for reconciliation")
        return (
            self._pey_client,
            self._shopify_client,
            self._settings.effective_bank_account_id,
            self._settings.allow_test_account_null_id,
            self._settings.receipt_webhook_url,
        )

    def _resolve_pey_only(self, shop_domain: str | None) -> tuple[PeyCoDiClient, str | None, bool]:
        if self._tenant_client_resolver is not None and shop_domain:
            pey_c, _, secrets = self._tenant_client_resolver(shop_domain)
            raw_bank = secrets.pey_bank_account_id
            cleaned_bank = (
                raw_bank.strip()
                if raw_bank and raw_bank.strip() and raw_bank.strip().lower() != "default"
                else None
            )
            return pey_c, cleaned_bank, bool(secrets.allow_test_account_null_id)
        if self._pey_client is None:
            raise RuntimeError("pey_client is required for Pey API queries")
        return (
            self._pey_client,
            self._settings.effective_bank_account_id,
            self._settings.allow_test_account_null_id,
        )

    def _resolve_shopify_only(
        self, shop_domain: str | None
    ) -> tuple[ShopifyAdminGraphQLClient, str | None]:
        if self._tenant_client_resolver is not None and shop_domain:
            _, shopify_c, secrets = self._tenant_client_resolver(shop_domain)
            return shopify_c, secrets.receipt_webhook_url
        if self._shopify_client is None:
            raise RuntimeError("shopify_client is required for Shopify GraphQL sync")
        return self._shopify_client, self._settings.receipt_webhook_url

    def _cancel_schedule_best_effort(self, schedule_name: str | None) -> None:
        if not schedule_name:
            return
        try:
            self._scheduler_client.cancel_schedule(schedule_name)
        except Exception:
            pass

    def _record_policy_settlement(self, order: Order, attempt: Attempt, now_epoch: int) -> None:
        issued_epoch = attempt.expires_at_epoch - attempt.expiration_seconds
        latency_s = max(0.0, float(now_epoch - issued_epoch))
        policy_channel = (
            attempt.channel.value
            if attempt.channel.value in {"QR", "PN", "PAYMENT_LINK"}
            else "QR"
        )
        ctx = ChannelContext(
            device_surface=order.device_surface,
            ticket_centavos=attempt.requested_amount_centavos,
            has_valid_phone=order.has_valid_phone,
            order_flow=order.order_flow,
            vertical=order.vertical,
            previous_pn_failures=0,
        )
        self._policy.record_outcome(ctx, policy_channel, True, latency_s)  # type: ignore[arg-type]

    def _maybe_cancel_expired_unpaid_order(
        self, attempt: Attempt, now_iso: str
    ) -> tuple[int, int]:
        """Expire unpaid PENDING/CODI_ISSUED order and invoke orderCancel(restock=True)."""
        if not self._settings.auto_cancel_expired_orders:
            return 0, 0
        order = self._repo.get_order(attempt.shop_domain, attempt.shopify_order_id)
        if order is None:
            return 0, 0
        if order.paid_amount_centavos != 0:
            return 0, 0
        if order.status not in {OrderStatus.PENDING_PAYMENT, OrderStatus.CODI_ISSUED}:
            return 0, 0
        if order.active_attempt_id != attempt.attempt_id:
            return 0, 0

        try:
            expired_order = self._repo.mark_order_expired_if_unpaid(
                order.shop_domain,
                order.shopify_order_id,
                order.version,
                now_iso,
            )
        except StateConflictError:
            return 0, 0

        restocked = 0
        if (
            expired_order.shopify_order_gid
            and expired_order.shopify_order_gid.startswith("gid://shopify/Order/")
        ):
            fresh = self._repo.get_order(
                expired_order.shop_domain, expired_order.shopify_order_id
            )
            if (
                fresh is None
                or fresh.status != OrderStatus.EXPIRED
                or fresh.paid_amount_centavos != 0
                or fresh.shopify_restock_status != "PENDING_RESTOCK"
            ):
                return 1, 0
            try:
                shopify_client, _ = self._resolve_shopify_only(expired_order.shop_domain)
                shopify_client.order_cancel(
                    expired_order.shop_domain,
                    expired_order.shopify_order_gid,
                    reason="DECLINED",
                    restock=True,
                )
                self._repo.complete_shopify_restock(
                    expired_order.shop_domain,
                    expired_order.shopify_order_id,
                    now_iso,
                    expected_version=expired_order.version,
                )
                restocked = 1
            except (ShopifyApiError, StateConflictError, Exception):
                try:
                    self._repo.fail_shopify_restock(
                        expired_order.shop_domain,
                        expired_order.shopify_order_id,
                        now_iso,
                        expected_version=expired_order.version,
                    )
                except StateConflictError:
                    pass
        return 1, restocked

    def _apply_payment_link_settlement(
        self,
        *,
        link: PeyPaymentLink,
        attempt: Attempt,
        source: str,
        now_epoch: int,
        now_iso: str,
        configured_bank_id: str | None,
        allow_null_bank: bool,
        webhook_bank_account_id: str | None = None,
        fallback_transaction: PeyTransaction | None = None,
    ) -> tuple[Order, Attempt, LedgerStatus, bool]:
        paid_txs = [tx for tx in link.transactions if tx.status.upper() == "PAID"]
        used_fallback_tx = False
        effective_link = link
        if not paid_txs and fallback_transaction is not None:
            paid_txs = [fallback_transaction]
            used_fallback_tx = True
            if not link.transactions:
                effective_link = link.model_copy(update={"transactions": [fallback_transaction]})

        link_outcome = verify_payment_link_against_attempt(
            effective_link,
            attempt,
            configured_bank_account_id=configured_bank_id,
            allow_test_account_null_id=allow_null_bank,
            max_tip_centavos=self._settings.max_tip_centavos,
            overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
            source=source,  # type: ignore[arg-type]
            webhook_bank_account_id=webhook_bank_account_id,
        )
        if not link_outcome.verified:
            raise PeyApiError(
                f"Pey payment link {link.id} status {link.status!r} is not PARTIAL/PAID",
                retryable=True,
            )

        if not paid_txs:
            raise PeyApiError(
                f"Pey payment link {link.id} status {link.status} has no PAID transactions",
                retryable=True,
            )

        latest_order = self._repo.get_order(attempt.shop_domain, attempt.shopify_order_id)
        if latest_order is None:
            raise StateConflictError("Order missing for payment link settlement")
        current_attempt = attempt
        final_ledger_status = LedgerStatus.APPLIED
        all_duplicates = True

        for tx in paid_txs:
            tx_outcome = verify_transaction_against_attempt(
                tx,
                current_attempt,
                configured_bank_account_id=configured_bank_id,
                allow_test_account_null_id=allow_null_bank,
                max_tip_centavos=self._settings.max_tip_centavos,
                overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
                from_payment_link=not used_fallback_tx,
                source=source,  # type: ignore[arg-type]
                webhook_bank_account_id=webhook_bank_account_id,
            )
            if not tx_outcome.verified:
                continue
            forced_reason = tx_outcome.review_reason or link_outcome.review_reason
            apply_result = self._repo.apply_verified_payment(
                shop_domain=current_attempt.shop_domain,
                shopify_order_id=current_attempt.shopify_order_id,
                attempt_id=current_attempt.attempt_id,
                transaction_id=tx_outcome.transaction_id,
                amount_centavos=tx_outcome.amount_centavos,
                tip_amount_centavos=tx_outcome.tip_amount_centavos,
                channel=tx_outcome.channel,
                payable_id=tx_outcome.payable_id,
                source=source,  # type: ignore[arg-type]
                now_epoch=now_epoch,
                now_iso=now_iso,
                overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
                forced_review_reason=forced_reason,
            )
            latest_order = apply_result.order
            current_attempt = apply_result.attempt
            final_ledger_status = apply_result.ledger.ledger_status
            if not apply_result.is_duplicate:
                all_duplicates = False

        if current_attempt.status in {AttemptStatus.PAID, AttemptStatus.EXPIRED}:
            self._cancel_schedule_best_effort(current_attempt.reconcile_schedule_name)

        if not all_duplicates and final_ledger_status == LedgerStatus.APPLIED:
            if current_attempt.status == AttemptStatus.PAID:
                self._record_policy_settlement(latest_order, current_attempt, now_epoch)

        return latest_order, current_attempt, final_ledger_status, all_duplicates

    def process_pey_webhook(
        self,
        *,
        raw_body: bytes,
        headers: Mapping[str, str],
        pey_webhook_secret: str,
        expected_shop_domain: str | None = None,
    ) -> dict[str, Any]:
        """Verify Pey Standard Webhook, cross-verify via Pey GET API, apply & sync."""
        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)
        norm_expected_shop = (
            expected_shop_domain.strip().lower() if expected_shop_domain else None
        )

        norm_headers = {
            str(k).strip().lower(): str(v)
            for k, v in headers.items()
            if k is not None and v is not None
        }
        payload = verify_pey_standard_webhook(
            raw_body,
            norm_headers,
            pey_webhook_secret,
            now_epoch=now_epoch,
        )
        delivery_id = (norm_headers.get("webhook-id") or str(payload.get("id") or "")).strip()
        event = parse_pey_webhook_event(payload, delivery_id)

        payload_sha256 = hashlib.sha256(raw_body).hexdigest()
        _, claimed = self._repo.claim_webhook_delivery(
            provider=WebhookProvider.PEY,
            delivery_id=event.delivery_id,
            payload_sha256=payload_sha256,
            event_type=event.event_type,
            now_epoch=now_epoch,
            now_iso=now_iso,
            lease_seconds=self._settings.webhook_lease_seconds,
            ttl_seconds=self._settings.webhook_inbox_ttl_seconds,
        )
        if not claimed:
            return {"status": "duplicate", "delivery_id": event.delivery_id}

        try:
            if event.event_type == "payment_link.status_updated":
                if event.link_status == "PENDING":
                    if norm_expected_shop is not None:
                        pending_attempt = self._repo.resolve_attempt_for_webhook(
                            payment_link_id=event.payment_link_id,
                            transaction_id=event.transaction_id,
                            payable_id=event.payable_id,
                            shop_domain=event.external_metadata.get("shop_domain"),
                            shopify_order_id=event.external_metadata.get("shopify_order_id"),
                            connector_attempt_ref=event.external_metadata.get(
                                "connector_attempt_ref"
                            ),
                        )
                        if (
                            pending_attempt is not None
                            and pending_attempt.shop_domain != norm_expected_shop
                        ):
                            raise InvalidWebhookSignatureError("Webhook tenant mismatch")
                    self._repo.complete_webhook_delivery(WebhookProvider.PEY, event.delivery_id)
                    return {
                        "status": "ignored_pending",
                        "delivery_id": event.delivery_id,
                        "payment_link_id": event.payment_link_id,
                    }

                attempt = self._repo.resolve_attempt_for_webhook(
                    payment_link_id=event.payment_link_id,
                    transaction_id=event.transaction_id,
                    payable_id=event.payable_id,
                    shop_domain=event.external_metadata.get("shop_domain"),
                    shopify_order_id=event.external_metadata.get("shopify_order_id"),
                    connector_attempt_ref=event.external_metadata.get("connector_attempt_ref"),
                )
                if attempt is None:
                    raise StateConflictError(
                        f"Unable to resolve Attempt for Pey payment_link {event.payment_link_id}"
                    )
                if norm_expected_shop is not None and attempt.shop_domain != norm_expected_shop:
                    raise InvalidWebhookSignatureError("Webhook tenant mismatch")

                if event.link_status in {"EXPIRED", "CANCELLED"}:
                    if attempt.status in {
                        AttemptStatus.RESERVED,
                        AttemptStatus.IN_FLIGHT,
                        AttemptStatus.AWAITING_PAYMENT,
                        AttemptStatus.OUTCOME_UNKNOWN,
                    }:
                        try:
                            attempt = self._repo.expire_attempt(
                                attempt.shop_domain,
                                attempt.shopify_order_id,
                                attempt.attempt_id,
                                attempt.version,
                                now_iso,
                            )
                        except StateConflictError:
                            pass
                    self._cancel_schedule_best_effort(attempt.reconcile_schedule_name)
                    cancelled_cnt, restocked_cnt = self._maybe_cancel_expired_unpaid_order(
                        attempt, now_iso
                    )
                    latest_order = self._repo.get_order(
                        attempt.shop_domain, attempt.shopify_order_id
                    )
                    self._repo.complete_webhook_delivery(WebhookProvider.PEY, event.delivery_id)
                    return {
                        "status": "processed",
                        "delivery_id": event.delivery_id,
                        "payment_link_id": event.payment_link_id,
                        "link_status": event.link_status,
                        "order_status": latest_order.status.value if latest_order else None,
                        "cancelled_expired_orders": cancelled_cnt,
                        "restocked_orders": restocked_cnt,
                        "shopify_marked_paid": (
                            latest_order.shopify_marked_paid if latest_order else False
                        ),
                    }

                pey_client, bank_id, allow_null = self._resolve_pey_only(attempt.shop_domain)
                assert event.payment_link_id is not None
                link = pey_client.get_payment_link(event.payment_link_id)
                if link is None:
                    raise PeyApiError(
                        f"Pey payment link {event.payment_link_id} not found during verification",
                        retryable=True,
                    )
                fallback_tx: PeyTransaction | None = None
                if not link.transactions and event.transaction_id:
                    fallback_tx = pey_client.get_transaction(event.transaction_id)

                latest_order, latest_attempt, ledger_status, is_dup = (
                    self._apply_payment_link_settlement(
                        link=link,
                        attempt=attempt,
                        source="webhook",
                        now_epoch=now_epoch,
                        now_iso=now_iso,
                        configured_bank_id=bank_id,
                        allow_null_bank=allow_null,
                        webhook_bank_account_id=event.bank_account_id,
                        fallback_transaction=fallback_tx,
                    )
                )
                synced_order = self.sync_shopify_order_if_needed(latest_order)
                self._repo.complete_webhook_delivery(WebhookProvider.PEY, event.delivery_id)
                return {
                    "status": "processed",
                    "delivery_id": event.delivery_id,
                    "payment_link_id": event.payment_link_id,
                    "link_status": event.link_status,
                    "transaction_id": latest_attempt.pey_transaction_id or event.transaction_id,
                    "is_duplicate": is_dup,
                    "ledger_status": ledger_status.value,
                    "order_status": synced_order.status.value,
                    "shopify_sync_status": synced_order.shopify_sync_status.value,
                    "shopify_marked_paid": synced_order.shopify_marked_paid,
                }

            # Standard CoDi QR / PN webhook path.
            assert event.transaction_id is not None
            pre_attempt = self._repo.resolve_attempt_for_webhook(
                transaction_id=event.transaction_id,
                payable_id=event.payable_id,
                shop_domain=event.external_metadata.get("shop_domain"),
                shopify_order_id=event.external_metadata.get("shopify_order_id"),
                connector_attempt_ref=event.external_metadata.get("connector_attempt_ref"),
            )
            if (
                pre_attempt is not None
                and norm_expected_shop is not None
                and pre_attempt.shop_domain != norm_expected_shop
            ):
                raise InvalidWebhookSignatureError("Webhook tenant mismatch")

            hint_shop = (
                pre_attempt.shop_domain
                if pre_attempt is not None
                else (norm_expected_shop or event.external_metadata.get("shop_domain"))
            )
            pey_client, bank_id, allow_null = self._resolve_pey_only(hint_shop)

            tx = pey_client.get_transaction(event.transaction_id)
            if tx is None:
                raise PeyApiError(
                    f"Pey transaction {event.transaction_id} not found during webhook verification",
                    retryable=True,
                )

            ext_meta = {**event.external_metadata, **tx.external_metadata}
            attempt = pre_attempt or self._repo.resolve_attempt_for_webhook(
                transaction_id=event.transaction_id,
                payable_id=event.payable_id,
                shop_domain=ext_meta.get("shop_domain"),
                shopify_order_id=ext_meta.get("shopify_order_id"),
                connector_attempt_ref=ext_meta.get("connector_attempt_ref"),
            )
            if attempt is None:
                raise StateConflictError(
                    f"Unable to resolve Attempt for Pey webhook transaction {event.transaction_id}"
                )
            if norm_expected_shop is not None and attempt.shop_domain != norm_expected_shop:
                raise InvalidWebhookSignatureError("Webhook tenant mismatch")

            if attempt.shop_domain != hint_shop:
                _, bank_id, allow_null = self._resolve_pey_only(attempt.shop_domain)

            outcome = verify_transaction_against_attempt(
                tx,
                attempt,
                configured_bank_account_id=bank_id,
                allow_test_account_null_id=allow_null,
                max_tip_centavos=self._settings.max_tip_centavos,
                overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
                source="webhook",
                webhook_bank_account_id=event.bank_account_id,
            )
            if not outcome.verified:
                raise PeyApiError(
                    f"Pey transaction {event.transaction_id} status {tx.status!r} is not PAID",
                    retryable=True,
                )

            apply_result = self._repo.apply_verified_payment(
                shop_domain=attempt.shop_domain,
                shopify_order_id=attempt.shopify_order_id,
                attempt_id=attempt.attempt_id,
                transaction_id=outcome.transaction_id,
                amount_centavos=outcome.amount_centavos,
                tip_amount_centavos=outcome.tip_amount_centavos,
                channel=outcome.channel,
                payable_id=outcome.payable_id,
                source="webhook",
                now_epoch=now_epoch,
                now_iso=now_iso,
                overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
                forced_review_reason=outcome.review_reason,
            )

            if apply_result.attempt.status in {AttemptStatus.PAID, AttemptStatus.EXPIRED}:
                self._cancel_schedule_best_effort(attempt.reconcile_schedule_name)

            if (
                not apply_result.is_duplicate
                and apply_result.ledger.ledger_status == LedgerStatus.APPLIED
            ):
                self._record_policy_settlement(apply_result.order, apply_result.attempt, now_epoch)

            synced_order = self.sync_shopify_order_if_needed(apply_result.order)
            self._repo.complete_webhook_delivery(WebhookProvider.PEY, event.delivery_id)
            return {
                "status": "processed",
                "delivery_id": event.delivery_id,
                "transaction_id": outcome.transaction_id,
                "is_duplicate": apply_result.is_duplicate,
                "ledger_status": apply_result.ledger.ledger_status.value,
                "order_status": synced_order.status.value,
                "shopify_sync_status": synced_order.shopify_sync_status.value,
                "shopify_marked_paid": synced_order.shopify_marked_paid,
            }
        except Exception as exc:
            self._repo.fail_webhook_delivery(
                WebhookProvider.PEY,
                event.delivery_id,
                redact_phone(str(exc)),
            )
            raise

    def _dispatch_receipt_best_effort(
        self,
        *,
        order: Order,
        order_gid: str,
        receipt_webhook_url: str | None,
        now_iso: str,
    ) -> Order:
        if order.receipt_notified:
            return order

        notifier: ReceiptNotifierProtocol | None = self._receipt_notifier
        ephemeral_notifier: HttpWebhookReceiptNotifier | None = None
        if notifier is None and receipt_webhook_url:
            try:
                ephemeral_notifier = HttpWebhookReceiptNotifier(webhook_url=receipt_webhook_url)
                notifier = ephemeral_notifier
            except ValidationError:
                notifier = None

        if notifier is None or isinstance(notifier, NoopReceiptNotifier):
            return order

        try:
            receipt = TransactionalReceiptEvent(
                shop_domain=order.shop_domain,
                shopify_order_id=order.shopify_order_id,
                shopify_order_gid=order.shopify_order_gid or order_gid,
                order_name=order.order_name,
                paid_amount_centavos=max(1, order.paid_amount_centavos),
                tip_amount_centavos=sum(p.tip_amount_centavos for p in order.payments),
                currency=order.currency,
                marked_paid_at=order.shopify_mark_paid_at or now_iso,
                payment_channels=sorted({p.channel.value for p in order.payments}),
                transaction_ids=[p.transaction_id for p in order.payments],
            )
            sent = notifier.send_payment_receipt(receipt)
            if sent:
                return self._repo.mark_receipt_notified(
                    order.shop_domain, order.shopify_order_id, now_iso
                )
        except Exception:
            return order
        finally:
            if ephemeral_notifier is not None:
                ephemeral_notifier.close()
        return order

    def sync_shopify_order_if_needed(self, order: Order) -> Order:
        """Complete DraftOrder (if any), invoke `orderMarkAsPaid`, and trigger receipt hook."""
        if order.status != OrderStatus.PAID or order.shopify_marked_paid:
            return order
        if order.shopify_sync_status not in {
            ShopifySyncStatus.PENDING_SYNC,
            ShopifySyncStatus.SYNC_FAILED,
            ShopifySyncStatus.SYNCING,
        }:
            return order

        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)

        try:
            claimed = self._repo.claim_shopify_sync(
                order.shop_domain,
                order.shopify_order_id,
                order.version,
                now_epoch,
                now_iso,
                lease_seconds=self._settings.shopify_sync_lease_seconds,
            )
        except StateConflictError:
            return self._repo.get_order(order.shop_domain, order.shopify_order_id) or order

        try:
            shopify_client, receipt_url = self._resolve_shopify_only(claimed.shop_domain)
            order_gid = claimed.shopify_order_gid
            if not order_gid or order_gid.startswith("gid://shopify/DraftOrder/"):
                if not claimed.shopify_draft_order_gid:
                    raise ShopifyApiError(
                        "Cannot sync Shopify order without shopify_order_gid or shopify_draft_order_gid",
                        retryable=False,
                    )
                fresh = self._repo.get_order(claimed.shop_domain, claimed.shopify_order_id)
                if (
                    fresh is None
                    or fresh.status != OrderStatus.PAID
                    or fresh.shopify_marked_paid
                    or fresh.version != claimed.version
                    or fresh.shopify_sync_status != ShopifySyncStatus.SYNCING
                ):
                    return fresh or claimed
                order_gid = shopify_client.draft_order_complete(
                    claimed.shop_domain,
                    claimed.shopify_draft_order_gid,
                )
                claimed = self._repo.set_shopify_order_gid(
                    claimed.shop_domain,
                    claimed.shopify_order_id,
                    order_gid,
                    claimed.version,
                    now_iso,
                )

            fresh = self._repo.get_order(claimed.shop_domain, claimed.shopify_order_id)
            if (
                fresh is None
                or fresh.status != OrderStatus.PAID
                or fresh.shopify_marked_paid
                or fresh.version != claimed.version
                or fresh.shopify_sync_status != ShopifySyncStatus.SYNCING
            ):
                return fresh or claimed

            shopify_client.order_mark_as_paid(claimed.shop_domain, order_gid)
            synced = self._repo.complete_shopify_sync(
                claimed.shop_domain,
                claimed.shopify_order_id,
                order_gid,
                now_iso,
                expected_version=claimed.version,
            )
            return self._dispatch_receipt_best_effort(
                order=synced,
                order_gid=order_gid,
                receipt_webhook_url=receipt_url,
                now_iso=now_iso,
            )
        except StateConflictError:
            return self._repo.get_order(claimed.shop_domain, claimed.shopify_order_id) or claimed
        except Exception:
            backoff_seconds = min(300, 15 * (2 ** min(4, claimed.shopify_sync_attempts)))
            next_retry_epoch = now_epoch + backoff_seconds
            try:
                return self._repo.fail_shopify_sync(
                    claimed.shop_domain,
                    claimed.shopify_order_id,
                    next_retry_epoch,
                    now_iso,
                    expected_version=claimed.version,
                )
            except StateConflictError:
                return (
                    self._repo.get_order(claimed.shop_domain, claimed.shopify_order_id) or claimed
                )

    def _apply_verified_tx_poll(
        self,
        *,
        tx: PeyTransaction,
        attempt: Attempt,
        bank_id: str | None,
        allow_null: bool,
        now_epoch: int,
        now_iso: str,
    ) -> bool:
        outcome = verify_transaction_against_attempt(
            tx,
            attempt,
            configured_bank_account_id=bank_id,
            allow_test_account_null_id=allow_null,
            max_tip_centavos=self._settings.max_tip_centavos,
            overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
            source="poll",
        )
        if not outcome.verified:
            return False
        apply_result = self._repo.apply_verified_payment(
            shop_domain=attempt.shop_domain,
            shopify_order_id=attempt.shopify_order_id,
            attempt_id=attempt.attempt_id,
            transaction_id=outcome.transaction_id,
            amount_centavos=outcome.amount_centavos,
            tip_amount_centavos=outcome.tip_amount_centavos,
            channel=outcome.channel,
            payable_id=outcome.payable_id,
            source="poll",
            now_epoch=now_epoch,
            now_iso=now_iso,
            overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
            forced_review_reason=outcome.review_reason,
        )
        self._cancel_schedule_best_effort(attempt.reconcile_schedule_name)
        if (
            not apply_result.is_duplicate
            and apply_result.ledger.ledger_status == LedgerStatus.APPLIED
        ):
            self._record_policy_settlement(
                apply_result.order, apply_result.attempt, now_epoch
            )
        self.sync_shopify_order_if_needed(apply_result.order)
        return True

    def _expire_or_reschedule_attempt(
        self,
        *,
        attempt: Attempt,
        now_epoch: int,
        now_iso: str,
    ) -> tuple[int, int, int, int]:
        """Expire a past-due attempt or schedule its next hazard-aware poll."""
        if attempt.expires_at_epoch <= now_epoch:
            try:
                expired_att = self._repo.expire_attempt(
                    attempt.shop_domain,
                    attempt.shopify_order_id,
                    attempt.attempt_id,
                    attempt.version,
                    now_iso,
                )
                self._cancel_schedule_best_effort(expired_att.reconcile_schedule_name)
                c_inc, r_inc = self._maybe_cancel_expired_unpaid_order(expired_att, now_iso)
                return 1, 0, c_inc, r_inc
            except StateConflictError:
                return 0, 0, 0, 0

        issued_epoch = attempt.expires_at_epoch - attempt.expiration_seconds
        elapsed_seconds = max(0, now_epoch - issued_epoch)
        new_poll_count = attempt.poll_count + 1
        policy_channel = (
            attempt.channel.value
            if attempt.channel.value in {"QR", "PN", "PAYMENT_LINK"}
            else "QR"
        )
        try:
            next_delay = self._policy.next_poll_delay_seconds(  # type: ignore[call-arg]
                elapsed_seconds,
                new_poll_count,
                policy_channel,  # type: ignore[arg-type]
                attempt.requested_amount_centavos,
                expiration_seconds=attempt.expiration_seconds,
            )
        except TypeError:
            next_delay = self._policy.next_poll_delay_seconds(
                elapsed_seconds,
                new_poll_count,
                policy_channel,  # type: ignore[arg-type]
                attempt.requested_amount_centavos,
            )
        if next_delay is None:
            next_poll_at = attempt.expires_at_epoch
        else:
            next_poll_at = min(attempt.expires_at_epoch, now_epoch + max(1, next_delay))

        sched_name: str | None = None
        if not isinstance(self._scheduler_client, NoopSchedulerClient):
            sched_name = self._scheduler_client.schedule_attempt_reconcile(
                attempt_id=attempt.attempt_id,
                shop_domain=attempt.shop_domain,
                shopify_order_id=attempt.shopify_order_id,
                run_at_epoch=next_poll_at,
                poll_count=new_poll_count,
            )

        try:
            self._repo.update_attempt_poll_schedule(
                attempt.shop_domain,
                attempt.shopify_order_id,
                attempt.attempt_id,
                attempt.version,
                next_poll_at,
                new_poll_count,
                now_iso,
                reconcile_schedule_name=sched_name,
            )
            return 0, 1, 0, 0
        except StateConflictError:
            return 0, 0, 0, 0

    def reconcile_open_attempts_and_syncs(
        self,
        *,
        limit: int = 50,
        target_attempt: Mapping[str, Any] | None = None,
        coalesce_window_seconds: int | None = None,
    ) -> dict[str, int]:
        """Sweep due GSI2 open attempts (with optional bulk coalescing) and pending Shopify sync outbox."""
        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)
        window_seconds = (
            0 if coalesce_window_seconds is None else max(0, int(coalesce_window_seconds))
        )

        if target_attempt is not None:
            t_shop = str(target_attempt.get("shop_domain") or "").strip().lower()
            t_order = str(target_attempt.get("shopify_order_id") or "").strip()
            t_att = str(target_attempt.get("attempt_id") or "").strip()
            if t_shop and t_order and t_att:
                loaded = self._repo.get_attempt(t_shop, t_order, t_att)
                due_attempts = [loaded] if loaded is not None else []
            else:
                due_attempts = self._repo.query_open_reconciliation_attempts(now_epoch, limit=limit)
        else:
            due_attempts = self._repo.query_open_reconciliation_attempts(
                now_epoch + window_seconds, limit=limit
            )

        resolved_by_shop: dict[str, tuple[PeyCoDiClient, str | None, bool]] = {}
        unsupported_bulk_keys: set[tuple[str, str | None]] = set()

        def _get_pey_context(shop_domain: str) -> tuple[PeyCoDiClient, str | None, bool]:
            if shop_domain not in resolved_by_shop:
                resolved_by_shop[shop_domain] = self._resolve_pey_only(shop_domain)
            return resolved_by_shop[shop_domain]

        def _safe_bank_resolver(shop_domain: str) -> str | None:
            try:
                return _get_pey_context(shop_domain)[1]
            except StateConflictError:
                return None

        polled_attempts = 0
        reconciled_paid = 0
        expired_attempts = 0
        rescheduled_attempts = 0
        cancelled_expired_orders = 0
        restocked_orders = 0
        coalesced_batches = 0
        coalesced_attempts = 0
        bulk_api_calls = 0
        individual_api_calls = 0
        fallback_individual_calls_in_batches = 0

        if target_attempt is not None:
            bulk_batches: list[CoalescedBatch] = []
            individual_attempts = [
                a
                for a in due_attempts
                if a.status in {AttemptStatus.AWAITING_PAYMENT, AttemptStatus.OUTCOME_UNKNOWN}
            ]
        elif self._settings.enable_bulk_coalescing:
            plan = plan_coalesced_batches(
                due_attempts,
                bank_account_resolver=_safe_bank_resolver,
                now_epoch=now_epoch,
                window_seconds=window_seconds,
                min_batch_size=self._settings.coalesce_min_batch_size,
            )
            bulk_batches = plan.bulk_batches
            individual_attempts = plan.individual_attempts
        else:
            bulk_batches = []
            individual_attempts = [
                a
                for a in due_attempts
                if a.status in {AttemptStatus.AWAITING_PAYMENT, AttemptStatus.OUTCOME_UNKNOWN}
                and (a.next_poll_at_epoch if a.next_poll_at_epoch is not None else now_epoch)
                <= now_epoch
            ]

        for batch in bulk_batches:
            coalesced_batches += 1
            try:
                pey_client, bank_id, allow_null = _get_pey_context(batch.shop_domain)
            except StateConflictError:
                continue

            batch_key = (batch.shop_domain, batch.bank_account_id)
            endpoint_supported = True
            truncated = False
            bulk_error = False
            collected_txs: list[PeyTransaction] = []

            if batch_key in unsupported_bulk_keys:
                endpoint_supported = False
            else:
                pages_fetched = 0
                next_token: str | None = None
                seen_tokens: set[str] = set()
                try:
                    for _ in range(self._settings.coalesce_max_pages):
                        if next_token is not None:
                            seen_tokens.add(next_token)
                        if bank_id:
                            page = pey_client.list_transactions_by_bank_account(
                                bank_id, next_token=next_token, limit=80
                            )
                        else:
                            page = pey_client.list_transactions_by_api_key(
                                next_token=next_token, limit=80
                            )
                        pages_fetched += 1
                        if not page.endpoint_supported:
                            endpoint_supported = False
                            unsupported_bulk_keys.add(batch_key)
                            break
                        collected_txs.extend(page.transactions)
                        if page.next_token is None:
                            break
                        if page.next_token in seen_tokens:
                            truncated = True
                            break
                        if pages_fetched == self._settings.coalesce_max_pages:
                            truncated = True
                            break
                        next_token = page.next_token
                except PeyApiError:
                    bulk_error = True
                bulk_api_calls += pages_fetched

            tx_by_id: dict[str, PeyTransaction] = {}
            tx_by_payable_id: dict[str, PeyTransaction] = {}
            tx_by_attempt_ref: dict[str, PeyTransaction] = {}
            for tx in collected_txs:
                if tx.status.upper() != "PAID":
                    continue
                if bank_id is None:
                    raw_tx_shop = tx.external_metadata.get("shop_domain")
                    if (
                        raw_tx_shop is not None
                        and str(raw_tx_shop).strip().lower() != batch.shop_domain
                    ):
                        continue
                tx_by_id[tx.id] = tx
                if tx.payable_id:
                    tx_by_payable_id.setdefault(tx.payable_id, tx)
                raw_att_ref = tx.external_metadata.get("connector_attempt_ref")
                if raw_att_ref is not None and str(raw_att_ref).strip():
                    tx_by_attempt_ref[str(raw_att_ref).strip()] = tx

            for attempt in batch.attempts:
                polled_attempts += 1
                coalesced_attempts += 1

                matched_tx: PeyTransaction | None = None
                if attempt.pey_transaction_id:
                    matched_tx = tx_by_id.get(attempt.pey_transaction_id)
                if matched_tx is None and attempt.pey_qr_id:
                    matched_tx = tx_by_payable_id.get(attempt.pey_qr_id)
                if matched_tx is None and attempt.pey_codi_id:
                    matched_tx = tx_by_payable_id.get(attempt.pey_codi_id)
                if matched_tx is None and attempt.pey_payable_id:
                    matched_tx = tx_by_payable_id.get(attempt.pey_payable_id)
                if matched_tx is None:
                    matched_tx = tx_by_attempt_ref.get(attempt.attempt_id)

                if matched_tx is not None:
                    try:
                        if self._apply_verified_tx_poll(
                            tx=matched_tx,
                            attempt=attempt,
                            bank_id=bank_id,
                            allow_null=allow_null,
                            now_epoch=now_epoch,
                            now_iso=now_iso,
                        ):
                            reconciled_paid += 1
                            continue
                    except PeyApiError:
                        pass
                    except StateConflictError:
                        continue
                elif not endpoint_supported or truncated or bulk_error:
                    tx_fb: PeyTransaction | None = None
                    try:
                        if attempt.pey_transaction_id:
                            individual_api_calls += 1
                            fallback_individual_calls_in_batches += 1
                            tx_fb = pey_client.get_transaction(attempt.pey_transaction_id)
                        elif attempt.pey_qr_id:
                            individual_api_calls += 1
                            fallback_individual_calls_in_batches += 1
                            tx_fb = pey_client.get_qr_transaction(attempt.pey_qr_id)
                    except PeyApiError:
                        tx_fb = None

                    if tx_fb is not None and tx_fb.status.upper() == "PAID":
                        try:
                            if self._apply_verified_tx_poll(
                                tx=tx_fb,
                                attempt=attempt,
                                bank_id=bank_id,
                                allow_null=allow_null,
                                now_epoch=now_epoch,
                                now_iso=now_iso,
                            ):
                                reconciled_paid += 1
                                continue
                        except PeyApiError:
                            pass
                        except StateConflictError:
                            continue

                exp_inc, res_inc, c_inc, r_inc = self._expire_or_reschedule_attempt(
                    attempt=attempt,
                    now_epoch=now_epoch,
                    now_iso=now_iso,
                )
                expired_attempts += exp_inc
                rescheduled_attempts += res_inc
                cancelled_expired_orders += c_inc
                restocked_orders += r_inc

        for attempt in individual_attempts:
            try:
                pey_client, bank_id, allow_null = _get_pey_context(attempt.shop_domain)
            except StateConflictError:
                continue

            if attempt.pey_payment_link_id:
                link: PeyPaymentLink | None = None
                try:
                    polled_attempts += 1
                    individual_api_calls += 1
                    link = pey_client.get_payment_link(attempt.pey_payment_link_id)
                except PeyApiError:
                    link = None

                if link is not None and link.status.upper() in {"PARTIAL", "PAID"}:
                    try:
                        latest_order, latest_attempt, _, is_dup = (
                            self._apply_payment_link_settlement(
                                link=link,
                                attempt=attempt,
                                source="poll",
                                now_epoch=now_epoch,
                                now_iso=now_iso,
                                configured_bank_id=bank_id,
                                allow_null_bank=allow_null,
                            )
                        )
                        self.sync_shopify_order_if_needed(latest_order)
                        if not is_dup:
                            reconciled_paid += 1
                        if latest_attempt.status == AttemptStatus.PAID:
                            continue
                        attempt = latest_attempt
                    except PeyApiError:
                        pass
                    except StateConflictError:
                        continue
                elif link is not None and link.status.upper() in {"EXPIRED", "CANCELLED"}:
                    try:
                        expired_att = self._repo.expire_attempt(
                            attempt.shop_domain,
                            attempt.shopify_order_id,
                            attempt.attempt_id,
                            attempt.version,
                            now_iso,
                        )
                        expired_attempts += 1
                        self._cancel_schedule_best_effort(expired_att.reconcile_schedule_name)
                        c_inc, r_inc = self._maybe_cancel_expired_unpaid_order(expired_att, now_iso)
                        cancelled_expired_orders += c_inc
                        restocked_orders += r_inc
                    except StateConflictError:
                        pass
                    continue
            else:
                tx_ind: PeyTransaction | None = None
                try:
                    if attempt.pey_transaction_id:
                        polled_attempts += 1
                        individual_api_calls += 1
                        tx_ind = pey_client.get_transaction(attempt.pey_transaction_id)
                    elif attempt.pey_qr_id:
                        polled_attempts += 1
                        individual_api_calls += 1
                        tx_ind = pey_client.get_qr_transaction(attempt.pey_qr_id)
                except PeyApiError:
                    tx_ind = None

                if tx_ind is not None and tx_ind.status.upper() == "PAID":
                    try:
                        if self._apply_verified_tx_poll(
                            tx=tx_ind,
                            attempt=attempt,
                            bank_id=bank_id,
                            allow_null=allow_null,
                            now_epoch=now_epoch,
                            now_iso=now_iso,
                        ):
                            reconciled_paid += 1
                            continue
                    except PeyApiError:
                        pass
                    except StateConflictError:
                        continue

            exp_inc, res_inc, c_inc, r_inc = self._expire_or_reschedule_attempt(
                attempt=attempt,
                now_epoch=now_epoch,
                now_iso=now_iso,
            )
            expired_attempts += exp_inc
            rescheduled_attempts += res_inc
            cancelled_expired_orders += c_inc
            restocked_orders += r_inc

        pending_syncs = self._repo.query_pending_shopify_syncs(now_epoch, limit=limit)
        synced_orders = 0
        failed_syncs = 0
        for order in pending_syncs:
            updated = self.sync_shopify_order_if_needed(order)
            if updated.shopify_sync_status == ShopifySyncStatus.SYNCED:
                synced_orders += 1
            elif updated.shopify_sync_status == ShopifySyncStatus.SYNC_FAILED:
                failed_syncs += 1

        api_calls_saved = max(
            0, coalesced_attempts - bulk_api_calls - fallback_individual_calls_in_batches
        )
        return {
            "polled_attempts": polled_attempts,
            "reconciled_paid": reconciled_paid,
            "expired_attempts": expired_attempts,
            "rescheduled_attempts": rescheduled_attempts,
            "synced_orders": synced_orders,
            "failed_syncs": failed_syncs,
            "cancelled_expired_orders": cancelled_expired_orders,
            "restocked_orders": restocked_orders,
            "coalesced_batches": coalesced_batches,
            "coalesced_attempts": coalesced_attempts,
            "bulk_api_calls": bulk_api_calls,
            "individual_api_calls": individual_api_calls,
            "api_calls_saved": api_calls_saved,
        }

    def sweep_bulk_transactions(
        self,
        *,
        bank_account_id: str | None = None,
        shop_domain: str | None = None,
        max_pages: int = 10,
        page_size: int = 80,
    ) -> dict[str, int]:
        """Paginate Pey bulk transaction endpoint (<= 80/page) and reconcile missing payments."""
        if isinstance(page_size, bool) or not isinstance(page_size, int) or not (1 <= page_size <= 80):
            raise ValidationError("page_size must be an integer between 1 and 80")
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1:
            raise ValidationError("max_pages must be >= 1")

        now_epoch = int(self._now_epoch_fn())
        now_iso = _epoch_to_iso(now_epoch)
        target_shop = shop_domain.strip().lower() if shop_domain else None

        pey_client, resolved_bank, resolved_allow_null = self._resolve_pey_only(target_shop)
        effective_bank = bank_account_id or resolved_bank

        pages_fetched = 0
        scanned = 0
        applied = 0
        skipped_duplicates = 0
        unmatched = 0
        errors = 0
        synced_orders = 0

        next_token: str | None = None
        seen_tokens: set[str] = set()
        for _ in range(max_pages):
            if next_token is not None:
                seen_tokens.add(next_token)
            if effective_bank:
                page = pey_client.list_transactions_by_bank_account(
                    effective_bank, next_token=next_token, limit=page_size
                )
            else:
                page = pey_client.list_transactions_by_api_key(
                    next_token=next_token, limit=page_size
                )
            pages_fetched += 1

            for tx in page.transactions:
                scanned += 1
                if tx.status.upper() != "PAID":
                    continue
                if self._repo.get_pey_transaction(tx.id) is not None:
                    skipped_duplicates += 1
                    continue

                try:
                    payment_link_id = tx.external_metadata.get("payment_link_id") or (
                        tx.payable_id
                        if tx.payable_type.upper() in {"PAYMENT_LINK", "API_PAYMENT_LINK"}
                        else None
                    )
                    attempt = self._repo.resolve_attempt_for_webhook(
                        transaction_id=tx.id,
                        payable_id=tx.payable_id,
                        payment_link_id=payment_link_id,
                        shop_domain=tx.external_metadata.get("shop_domain") or target_shop,
                        shopify_order_id=tx.external_metadata.get("shopify_order_id"),
                        connector_attempt_ref=tx.external_metadata.get("connector_attempt_ref"),
                    )
                    if attempt is None:
                        unmatched += 1
                        continue
                    if target_shop is not None and attempt.shop_domain != target_shop:
                        errors += 1
                        continue

                    if self._tenant_client_resolver is not None:
                        _, att_bank, att_allow_null = self._resolve_pey_only(attempt.shop_domain)
                        effective_att_bank = att_bank
                        effective_allow_null = att_allow_null
                    else:
                        effective_att_bank = resolved_bank
                        effective_allow_null = resolved_allow_null

                    outcome = verify_transaction_against_attempt(
                        tx,
                        attempt,
                        configured_bank_account_id=effective_att_bank,
                        allow_test_account_null_id=effective_allow_null,
                        max_tip_centavos=self._settings.max_tip_centavos,
                        overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
                        source="poll",
                    )
                    if not outcome.verified:
                        continue

                    apply_result = self._repo.apply_verified_payment(
                        shop_domain=attempt.shop_domain,
                        shopify_order_id=attempt.shopify_order_id,
                        attempt_id=attempt.attempt_id,
                        transaction_id=outcome.transaction_id,
                        amount_centavos=outcome.amount_centavos,
                        tip_amount_centavos=outcome.tip_amount_centavos,
                        channel=outcome.channel,
                        payable_id=outcome.payable_id,
                        source="poll",
                        now_epoch=now_epoch,
                        now_iso=now_iso,
                        overpayment_tolerance_centavos=self._settings.overpayment_tolerance_centavos,
                        forced_review_reason=outcome.review_reason,
                    )
                    if apply_result.is_duplicate:
                        skipped_duplicates += 1
                        continue

                    applied += 1
                    if apply_result.attempt.status in {AttemptStatus.PAID, AttemptStatus.EXPIRED}:
                        self._cancel_schedule_best_effort(attempt.reconcile_schedule_name)
                    if apply_result.ledger.ledger_status == LedgerStatus.APPLIED:
                        self._record_policy_settlement(
                            apply_result.order, apply_result.attempt, now_epoch
                        )
                    synced = self.sync_shopify_order_if_needed(apply_result.order)
                    if synced.shopify_sync_status == ShopifySyncStatus.SYNCED:
                        synced_orders += 1
                except (PeyApiError, StateConflictError):
                    errors += 1
                    continue

            if not page.next_token or page.next_token in seen_tokens:
                break
            next_token = page.next_token

        return {
            "pages": pages_fetched,
            "scanned": scanned,
            "applied": applied,
            "skipped_duplicates": skipped_duplicates,
            "unmatched": unmatched,
            "errors": errors,
            "synced_orders": synced_orders,
        }
