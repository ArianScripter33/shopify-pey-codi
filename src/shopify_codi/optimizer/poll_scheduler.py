"""Piecewise hazard-density polling scheduler, bulk-sweep coalescer, and adaptive hold TTL."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal

from shopify_codi.config import Settings
from shopify_codi.domain.models import Attempt, AttemptStatus, Channel


@dataclass(frozen=True)
class CoalescedBatch:
    """Group of due/window-eligible QR/PN attempts sharing `(shop_domain, bank_account_id)`."""

    shop_domain: str
    bank_account_id: str | None
    attempts: list[Attempt]


@dataclass(frozen=True)
class CoalescedPollPlan:
    """Partition of open reconciliation attempts into bulk sweeps and individual polls."""

    bulk_batches: list[CoalescedBatch]
    individual_attempts: list[Attempt]


def plan_coalesced_batches(
    attempts: Sequence[Attempt],
    *,
    bank_account_resolver: Callable[[str], str | None],
    now_epoch: int,
    window_seconds: int = 15,
    min_batch_size: int = 2,
) -> CoalescedPollPlan:
    """Group open QR/PN attempts for bulk polling without ever polling non-due attempts early."""
    if min_batch_size < 1:
        raise ValueError("min_batch_size must be >= 1")
    effective_window = max(0, int(window_seconds))

    grouped: dict[tuple[str, str | None], list[Attempt]] = {}
    bank_cache: dict[str, str | None] = {}
    individual_attempts: list[Attempt] = []

    for attempt in attempts:
        if attempt.status not in {
            AttemptStatus.AWAITING_PAYMENT,
            AttemptStatus.OUTCOME_UNKNOWN,
        }:
            continue
        due_epoch = (
            attempt.next_poll_at_epoch
            if attempt.next_poll_at_epoch is not None
            else now_epoch
        )
        if attempt.channel == Channel.PAYMENT_LINK:
            if due_epoch <= now_epoch:
                individual_attempts.append(attempt)
            continue

        if attempt.channel in {Channel.QR, Channel.PN}:
            if due_epoch <= now_epoch + effective_window:
                if attempt.shop_domain not in bank_cache:
                    bank_cache[attempt.shop_domain] = bank_account_resolver(attempt.shop_domain)
                bank_account_id = bank_cache[attempt.shop_domain]
                grouped.setdefault((attempt.shop_domain, bank_account_id), []).append(attempt)
            continue

        if due_epoch <= now_epoch:
            individual_attempts.append(attempt)

    bulk_batches: list[CoalescedBatch] = []
    for (shop_domain, bank_account_id), group in grouped.items():
        has_due_attempt = any(
            (a.next_poll_at_epoch if a.next_poll_at_epoch is not None else now_epoch)
            <= now_epoch
            for a in group
        )
        if len(group) >= min_batch_size and has_due_attempt:
            bulk_batches.append(
                CoalescedBatch(
                    shop_domain=shop_domain,
                    bank_account_id=bank_account_id,
                    attempts=group,
                )
            )
        else:
            for a in group:
                due_epoch = (
                    a.next_poll_at_epoch if a.next_poll_at_epoch is not None else now_epoch
                )
                if due_epoch <= now_epoch:
                    individual_attempts.append(a)

    return CoalescedPollPlan(
        bulk_batches=bulk_batches,
        individual_attempts=individual_attempts,
    )


def compute_adaptive_hold_ttl_seconds(
    channel: Literal["QR", "PN", "PAYMENT_LINK", "SPEI_CLABE"],
    device_surface: str,
    settings: Settings,
) -> int:
    """Compute surface-aware inventory-hold TTL honoring Pey's >= 360 s PN floor."""
    if channel == "PN":
        return max(360, settings.default_pn_expiration_seconds)
    if not settings.adaptive_hold_ttl_enabled:
        return settings.default_qr_expiration_seconds
    if channel == "PAYMENT_LINK":
        return settings.payment_link_expiration_seconds

    cleaned = (device_surface or "").strip().lower()
    if cleaned == "mobile_inapp_webview" or "webview" in cleaned or "inapp" in cleaned:
        return settings.webview_qr_expiration_seconds
    if cleaned == "mobile_browser":
        return settings.mobile_browser_qr_expiration_seconds
    return settings.desktop_qr_expiration_seconds


class HazardAwarePollScheduler:
    """Schedules active `GET /transaction/{id}` polls aligned with CoDi settlement hazard."""

    def __init__(
        self,
        *,
        qr_grace_seconds: int = 22,
        pn_grace_seconds: int = 18,
        active_peak_seconds: int = 90,
        active_interval_seconds: int = 15,
        mid_tail_end_seconds: int = 300,
        mid_tail_initial_seconds: int = 30,
        mid_tail_max_seconds: int = 60,
        late_tail_interval_seconds: int = 120,
        default_qr_expiration_seconds: int = 900,
        default_pn_expiration_seconds: int = 360,
        high_ticket_threshold_centavos: int = 200_000,
        high_ticket_fast_poll: bool = True,
        high_ticket_active_interval_seconds: int = 10,
        high_ticket_late_tail_interval_seconds: int = 60,
        coalesce_window_seconds: int = 15,
        coalesce_min_batch_size: int = 2,
    ) -> None:
        if qr_grace_seconds <= 0 or pn_grace_seconds <= 0:
            raise ValueError("Grace delays must be positive")
        if (
            active_interval_seconds <= 0
            or late_tail_interval_seconds <= 0
            or high_ticket_active_interval_seconds <= 0
            or high_ticket_late_tail_interval_seconds <= 0
        ):
            raise ValueError("Polling intervals must be positive")
        if high_ticket_threshold_centavos <= 0:
            raise ValueError("high_ticket_threshold_centavos must be positive")
        if coalesce_window_seconds < 0:
            raise ValueError("coalesce_window_seconds must be non-negative")
        if coalesce_min_batch_size < 2:
            raise ValueError("coalesce_min_batch_size must be >= 2")

        self.qr_grace_seconds = qr_grace_seconds
        self.pn_grace_seconds = pn_grace_seconds
        self.active_peak_seconds = active_peak_seconds
        self.active_interval_seconds = active_interval_seconds
        self.mid_tail_end_seconds = mid_tail_end_seconds
        self.mid_tail_initial_seconds = mid_tail_initial_seconds
        self.mid_tail_max_seconds = mid_tail_max_seconds
        self.late_tail_interval_seconds = late_tail_interval_seconds
        self.default_qr_expiration_seconds = default_qr_expiration_seconds
        self.default_pn_expiration_seconds = default_pn_expiration_seconds
        self.high_ticket_threshold_centavos = high_ticket_threshold_centavos
        self.high_ticket_fast_poll = bool(high_ticket_fast_poll)
        self.high_ticket_active_interval_seconds = high_ticket_active_interval_seconds
        self.high_ticket_late_tail_interval_seconds = high_ticket_late_tail_interval_seconds
        self.coalesce_window_seconds = coalesce_window_seconds
        self.coalesce_min_batch_size = coalesce_min_batch_size

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
        *,
        expiration_seconds: int | None = None,
    ) -> int | None:
        """Compute next poll delay in seconds, or `None` if the CoDi attempt is expired."""
        exp = (
            expiration_seconds
            if expiration_seconds is not None
            else (
                self.default_pn_expiration_seconds
                if channel == "PN"
                else self.default_qr_expiration_seconds
            )
        )
        if elapsed_seconds >= exp:
            return None

        if poll_count == 0:
            return self.pn_grace_seconds if channel == "PN" else self.qr_grace_seconds

        is_high_ticket = (
            self.high_ticket_fast_poll and ticket_centavos >= self.high_ticket_threshold_centavos
        )

        if elapsed_seconds <= self.active_peak_seconds:
            return (
                self.high_ticket_active_interval_seconds
                if is_high_ticket
                else self.active_interval_seconds
            )

        if elapsed_seconds <= self.mid_tail_end_seconds:
            if elapsed_seconds <= self.active_peak_seconds + self.mid_tail_initial_seconds:
                return self.mid_tail_initial_seconds
            return self.mid_tail_max_seconds

        return (
            self.high_ticket_late_tail_interval_seconds
            if is_high_ticket
            else self.late_tail_interval_seconds
        )
