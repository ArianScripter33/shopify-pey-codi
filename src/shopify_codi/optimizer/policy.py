"""Adaptive and baseline CoDi channel/polling policies implementing `CodiPolicyProtocol`."""

from __future__ import annotations

from typing import Any, Literal

from shopify_codi.config import Settings
from shopify_codi.domain.policy_interface import ChannelContext, ChannelDecision
from shopify_codi.optimizer.channel_bandit import (
    ContextualChannelBandit,
    FallbackRail,
)
from shopify_codi.optimizer.poll_scheduler import HazardAwarePollScheduler


class AlwaysQRPolicy:
    """Baseline 0: Always selects QR and polls at a fixed 60-second cadence."""

    name = "AlwaysQR+Fixed60s"

    def __init__(
        self,
        *,
        poll_interval_seconds: int = 60,
        default_qr_expiration_seconds: int = 900,
    ) -> None:
        self.poll_interval_seconds = poll_interval_seconds
        self.default_qr_expiration_seconds = default_qr_expiration_seconds

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision:
        del ctx
        return ChannelDecision(
            selected_channel="QR",
            fallback_channel=None,
            reason="baseline_always_qr",
            ucb_scores={"QR": 1.0, "PN": 0.0},
        )

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
    ) -> int | None:
        del poll_count, channel, ticket_centavos
        if elapsed_seconds >= self.default_qr_expiration_seconds:
            return None
        return self.poll_interval_seconds

    def record_outcome(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None:
        del ctx, channel, completed, latency_seconds


class StaticMobilePNPolicy:
    """Baseline 1: Static PN on mobile surfaces when phone is valid, fixed 30-second polling."""

    name = "StaticMobilePN+Fixed30s"

    def __init__(
        self,
        *,
        poll_interval_seconds: int = 30,
        default_qr_expiration_seconds: int = 900,
        default_pn_expiration_seconds: int = 360,
    ) -> None:
        self.poll_interval_seconds = poll_interval_seconds
        self.default_qr_expiration_seconds = default_qr_expiration_seconds
        self.default_pn_expiration_seconds = default_pn_expiration_seconds

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision:
        if not ctx.has_valid_phone or ctx.previous_pn_failures > 0:
            return ChannelDecision(
                selected_channel="QR",
                fallback_channel=None,
                reason="baseline_static_qr_no_phone_or_prior_failure",
                ucb_scores={"QR": 1.0, "PN": 0.0},
            )
        if ctx.device_surface in {"mobile_inapp_webview", "mobile_browser"}:
            return ChannelDecision(
                selected_channel="PN",
                fallback_channel="QR",
                reason="baseline_static_mobile_pn",
                ucb_scores={"QR": 0.0, "PN": 1.0},
            )
        return ChannelDecision(
            selected_channel="QR",
            fallback_channel=None,
            reason="baseline_static_desktop_qr",
            ucb_scores={"QR": 1.0, "PN": 0.0},
        )

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
    ) -> int | None:
        del poll_count, ticket_centavos
        exp = (
            self.default_pn_expiration_seconds
            if channel == "PN"
            else self.default_qr_expiration_seconds
        )
        if elapsed_seconds >= exp:
            return None
        return self.poll_interval_seconds

    def record_outcome(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None:
        del ctx, channel, completed, latency_seconds


class AdaptiveCodiPolicy:
    """Adaptive CoDi policy combining ContextualChannelBandit + HazardAwarePollScheduler."""

    name = "AdaptiveCodiPolicy"

    def __init__(
        self,
        *,
        bandit: ContextualChannelBandit | None = None,
        scheduler: HazardAwarePollScheduler | None = None,
    ) -> None:
        self.bandit = bandit or ContextualChannelBandit()
        self.scheduler = scheduler or HazardAwarePollScheduler()

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        bandit_kwargs: dict[str, Any] | None = None,
        scheduler: HazardAwarePollScheduler | None = None,
    ) -> AdaptiveCodiPolicy:
        """Build an `AdaptiveCodiPolicy` bound to runtime Banxico/CNBV/V3 thresholds."""
        kwargs: dict[str, Any] = dict(bandit_kwargs or {})
        fallback_rail: FallbackRail = (
            "PAYMENT_LINK" if settings.enable_payment_link_fallback else "SPEI_CLABE"
        )
        kwargs["codi_cap_centavos"] = settings.codi_cap_centavos
        kwargs["mtu_advisory_centavos"] = settings.mtu_advisory_centavos
        kwargs["high_cap_fallback_rail"] = fallback_rail
        kwargs["enable_payment_link_arm"] = bool(
            kwargs.get("enable_payment_link_arm", False) or settings.enable_3arm_routing
        )
        kwargs["gross_margin"] = settings.bandit_gross_margin
        kwargs["reference_psp_fee_mxn"] = settings.bandit_reference_psp_fee_mxn
        kwargs["d_star_tighten_threshold"] = settings.bandit_d_star_tighten_threshold

        resolved_scheduler = scheduler or HazardAwarePollScheduler(
            default_qr_expiration_seconds=settings.default_qr_expiration_seconds,
            default_pn_expiration_seconds=settings.default_pn_expiration_seconds,
            coalesce_window_seconds=settings.coalesce_window_seconds,
            coalesce_min_batch_size=settings.coalesce_min_batch_size,
        )
        return cls(
            bandit=ContextualChannelBandit(**kwargs),
            scheduler=resolved_scheduler,
        )

    def with_settings(self, settings: Settings) -> AdaptiveCodiPolicy:
        """Return a policy bound to `settings` sharing live posteriors, breaker windows, and freeze state."""
        src = self.bandit
        fallback_rail: FallbackRail = (
            "PAYMENT_LINK" if settings.enable_payment_link_fallback else "SPEI_CLABE"
        )
        effective_3arm = bool(src.enable_payment_link_arm or settings.enable_3arm_routing)
        if (
            src.codi_cap_centavos == settings.codi_cap_centavos
            and src.mtu_advisory_centavos == settings.mtu_advisory_centavos
            and src.high_cap_fallback_rail == fallback_rail
            and src.enable_payment_link_arm == effective_3arm
            and src.gross_margin == settings.bandit_gross_margin
            and src.reference_psp_fee_mxn == settings.bandit_reference_psp_fee_mxn
            and src.d_star_tighten_threshold == settings.bandit_d_star_tighten_threshold
        ):
            return self

        new_bandit = ContextualChannelBandit(
            kappa=src.kappa,
            lambda_latency=src.lambda_latency,
            t_max_seconds=src.t_max_seconds,
            gamma=src.gamma,
            alpha_prior=src.alpha_prior,
            beta_prior=src.beta_prior,
            default_latency_seconds=src.default_latency_seconds,
            min_exploration_pulls=src.min_exploration_pulls,
            include_order_flow=src.include_order_flow,
            observation_mode=src.observation_mode,
            pn_circuit_breaker_threshold=src.pn_circuit_breaker_threshold,
            pn_circuit_breaker_window=src.pn_circuit_breaker_window,
            pn_circuit_breaker_min_samples=src.pn_circuit_breaker_min_samples,
            codi_cap_centavos=settings.codi_cap_centavos,
            mtu_advisory_centavos=settings.mtu_advisory_centavos,
            high_cap_fallback_rail=fallback_rail,
            enable_payment_link_arm=effective_3arm,
            payment_link_fee_penalty=src.payment_link_fee_penalty,
            risk_aware_exploration=src.risk_aware_exploration,
            gross_margin=settings.bandit_gross_margin,
            reference_psp_fee_mxn=settings.bandit_reference_psp_fee_mxn,
            codi_var_cost_mxn=src.codi_var_cost_mxn,
            d_star_tighten_threshold=settings.bandit_d_star_tighten_threshold,
            high_ticket_threshold_centavos=src.high_ticket_threshold_centavos,
            high_ticket_pn_circuit_breaker_threshold=src.high_ticket_pn_circuit_breaker_threshold,
            high_ticket_pn_circuit_breaker_window=src.high_ticket_pn_circuit_breaker_window,
            high_ticket_pn_circuit_breaker_min_samples=src.high_ticket_pn_circuit_breaker_min_samples,
        )
        new_bandit._freeze_owner = src._freeze_owner or src
        new_bandit._buckets = src._buckets
        new_bandit._pn_outcomes = src._pn_outcomes
        new_bandit._high_ticket_pn_outcomes = src._high_ticket_pn_outcomes
        return AdaptiveCodiPolicy(bandit=new_bandit, scheduler=self.scheduler)

    def freeze(self) -> None:
        """Freeze bandit updates before holdout evaluation."""
        self.bandit.freeze()

    def unfreeze(self) -> None:
        """Re-enable online posterior updates."""
        self.bandit.unfreeze()

    @property
    def is_frozen(self) -> bool:
        return self.bandit.is_frozen

    @property
    def observation_mode(self) -> bool:
        return self.bandit.observation_mode

    @property
    def is_pn_circuit_open(self) -> bool:
        return self.bandit.is_pn_circuit_open

    @property
    def is_high_ticket_pn_circuit_open(self) -> bool:
        return self.bandit.is_high_ticket_pn_circuit_open

    def reset_circuit_breaker(self) -> None:
        self.bandit.reset_circuit_breaker()

    def record_pn_attempt_result(self, failed: bool, *, is_high_risk: bool = False) -> None:
        self.bandit.record_pn_attempt_result(failed, is_high_risk=is_high_risk)

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision:
        return self.bandit.select_channel(ctx)

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
        *,
        expiration_seconds: int | None = None,
    ) -> int | None:
        return self.scheduler.next_poll_delay_seconds(
            elapsed_seconds=elapsed_seconds,
            poll_count=poll_count,
            channel=channel,
            ticket_centavos=ticket_centavos,
            expiration_seconds=expiration_seconds,
        )

    def record_outcome(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None:
        self.bandit.update(
            ctx=ctx,
            channel=channel,
            completed=completed,
            latency_seconds=latency_seconds,
        )
