"""Discounted Beta-Bernoulli UCB contextual bandit for CoDi channel selection (QR vs. PN vs. Payment Link)."""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from typing import Literal

from shopify_codi.domain.policy_interface import (
    BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
    CNBV_MTU_ADVISORY_CENTAVOS,
    ChannelContext,
    ChannelDecision,
)

ChannelArm = Literal["QR", "PN", "PAYMENT_LINK"]
FallbackRail = Literal["PAYMENT_LINK", "SPEI_CLABE"]
ContextBucket = tuple[str, ...]

_ALLOWED_DEVICE_CLASSES = frozenset({"mobile_inapp_webview", "mobile_browser", "desktop_browser"})
_TIE_ORDER: dict[ChannelArm, int] = {"QR": 2, "PN": 1, "PAYMENT_LINK": 0}


def bucket_device_class(device_surface: str) -> str:
    """Normalize raw device_surface into a canonical device class bucket."""
    cleaned = (device_surface or "").strip().lower()
    if cleaned in _ALLOWED_DEVICE_CLASSES:
        return cleaned
    if "webview" in cleaned or "inapp" in cleaned:
        return "mobile_inapp_webview"
    if "desktop" in cleaned:
        return "desktop_browser"
    return "mobile_browser"


def bucket_ticket_tier(
    ticket_centavos: int,
    *,
    mtu_advisory_centavos: int = CNBV_MTU_ADVISORY_CENTAVOS,
    codi_cap_centavos: int = BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
) -> str:
    """Map integer centavos into discrete MXN ticket tiers."""
    if ticket_centavos < 50_000:
        return "low_150_499"
    if ticket_centavos < 200_000:
        return "mid_500_1999"
    if ticket_centavos <= codi_cap_centavos:
        if 0 < mtu_advisory_centavos < codi_cap_centavos:
            if ticket_centavos <= mtu_advisory_centavos:
                return "high_2000_12800"
            return "mtu_advisory_12801_52000"
        return "high_2000_52000"
    return "high_cap_gt_52000"


@dataclass
class BanditArmStats:
    """Discounted Beta-Bernoulli and latency statistics for a single (bucket, arm)."""

    success_count: float = 0.0
    failure_count: float = 0.0
    latency_weighted_sum: float = 0.0
    latency_weight_total: float = 0.0

    @property
    def total_pulls(self) -> float:
        return self.success_count + self.failure_count

    def mean_latency(self, default_latency_seconds: float) -> float:
        if self.latency_weight_total <= 0.0:
            return default_latency_seconds
        return self.latency_weighted_sum / self.latency_weight_total


class ContextualChannelBandit:
    """Discounted Beta-Bernoulli UCB bandit over discrete checkout context buckets."""

    def __init__(
        self,
        *,
        kappa: float = 0.55,
        lambda_latency: float = 0.18,
        t_max_seconds: float = 120.0,
        gamma: float = 0.98,
        alpha_prior: float = 1.0,
        beta_prior: float = 1.0,
        default_latency_seconds: float = 20.0,
        min_exploration_pulls: int = 2,
        include_order_flow: bool = False,
        observation_mode: bool = False,
        pn_circuit_breaker_threshold: float = 0.25,
        pn_circuit_breaker_window: int = 50,
        pn_circuit_breaker_min_samples: int = 25,
        codi_cap_centavos: int = BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
        mtu_advisory_centavos: int = CNBV_MTU_ADVISORY_CENTAVOS,
        high_cap_fallback_rail: FallbackRail = "PAYMENT_LINK",
        enable_payment_link_arm: bool = False,
        payment_link_fee_penalty: float = 0.0,
        risk_aware_exploration: bool = True,
        gross_margin: float = 0.40,
        reference_psp_fee_mxn: float = 8.12,
        codi_var_cost_mxn: float = 1.44,
        d_star_tighten_threshold: float = 0.02,
        high_ticket_threshold_centavos: int = 200_000,
        high_ticket_pn_circuit_breaker_threshold: float = 0.12,
        high_ticket_pn_circuit_breaker_window: int = 25,
        high_ticket_pn_circuit_breaker_min_samples: int = 10,
    ) -> None:
        if kappa < 0:
            raise ValueError("kappa must be non-negative")
        if lambda_latency < 0:
            raise ValueError("lambda_latency must be non-negative")
        if t_max_seconds <= 0:
            raise ValueError("t_max_seconds must be positive")
        if not (0.0 < gamma <= 1.0):
            raise ValueError("gamma must be in (0, 1]")
        if alpha_prior <= 0 or beta_prior <= 0:
            raise ValueError("Beta priors must be strictly positive")
        if not (0.0 <= pn_circuit_breaker_threshold <= 1.0):
            raise ValueError("pn_circuit_breaker_threshold must be in [0, 1]")
        if pn_circuit_breaker_window < 1:
            raise ValueError("pn_circuit_breaker_window must be >= 1")
        if pn_circuit_breaker_min_samples < 1:
            raise ValueError("pn_circuit_breaker_min_samples must be >= 1")
        if codi_cap_centavos <= 0:
            raise ValueError("codi_cap_centavos must be positive")
        if mtu_advisory_centavos < 0:
            raise ValueError("mtu_advisory_centavos must be non-negative")
        if high_cap_fallback_rail not in {"PAYMENT_LINK", "SPEI_CLABE"}:
            raise ValueError("high_cap_fallback_rail must be 'PAYMENT_LINK' or 'SPEI_CLABE'")
        if payment_link_fee_penalty < 0.0:
            raise ValueError("payment_link_fee_penalty must be non-negative")
        if not (0.0 < gross_margin <= 1.0):
            raise ValueError("gross_margin must be in (0, 1]")
        if reference_psp_fee_mxn < 0.0:
            raise ValueError("reference_psp_fee_mxn must be non-negative")
        if codi_var_cost_mxn < 0.0:
            raise ValueError("codi_var_cost_mxn must be non-negative")
        if d_star_tighten_threshold <= 0.0:
            raise ValueError("d_star_tighten_threshold must be positive")
        if high_ticket_threshold_centavos <= 0:
            raise ValueError("high_ticket_threshold_centavos must be positive")
        if not (0.0 <= high_ticket_pn_circuit_breaker_threshold <= 1.0):
            raise ValueError("high_ticket_pn_circuit_breaker_threshold must be in [0, 1]")
        if high_ticket_pn_circuit_breaker_window < 1:
            raise ValueError("high_ticket_pn_circuit_breaker_window must be >= 1")
        if high_ticket_pn_circuit_breaker_min_samples < 1:
            raise ValueError("high_ticket_pn_circuit_breaker_min_samples must be >= 1")

        self.kappa = kappa
        self.lambda_latency = lambda_latency
        self.t_max_seconds = t_max_seconds
        self.gamma = gamma
        self.alpha_prior = alpha_prior
        self.beta_prior = beta_prior
        self.default_latency_seconds = default_latency_seconds
        self.min_exploration_pulls = max(0, min_exploration_pulls)
        self.include_order_flow = include_order_flow
        self.observation_mode = observation_mode
        self.pn_circuit_breaker_threshold = pn_circuit_breaker_threshold
        self.pn_circuit_breaker_window = pn_circuit_breaker_window
        self.pn_circuit_breaker_min_samples = pn_circuit_breaker_min_samples
        self.codi_cap_centavos = codi_cap_centavos
        self.mtu_advisory_centavos = mtu_advisory_centavos
        self.high_cap_fallback_rail: FallbackRail = high_cap_fallback_rail
        self.enable_payment_link_arm = bool(enable_payment_link_arm)
        self.payment_link_fee_penalty = float(payment_link_fee_penalty)
        self.risk_aware_exploration = bool(risk_aware_exploration)
        self.gross_margin = float(gross_margin)
        self.reference_psp_fee_mxn = float(reference_psp_fee_mxn)
        self.codi_var_cost_mxn = float(codi_var_cost_mxn)
        self.d_star_tighten_threshold = float(d_star_tighten_threshold)
        self.high_ticket_threshold_centavos = int(high_ticket_threshold_centavos)
        self.high_ticket_pn_circuit_breaker_threshold = float(
            high_ticket_pn_circuit_breaker_threshold
        )
        self.high_ticket_pn_circuit_breaker_window = int(high_ticket_pn_circuit_breaker_window)
        self.high_ticket_pn_circuit_breaker_min_samples = int(
            high_ticket_pn_circuit_breaker_min_samples
        )
        self._active_arms: tuple[ChannelArm, ...] = (
            ("QR", "PN", "PAYMENT_LINK") if self.enable_payment_link_arm else ("QR", "PN")
        )

        self._frozen_flag = False
        self._freeze_owner: ContextualChannelBandit | None = None
        self._buckets: dict[ContextBucket, dict[ChannelArm, BanditArmStats]] = {}
        self._pn_outcomes: deque[bool] = deque(maxlen=pn_circuit_breaker_window)
        self._high_ticket_pn_outcomes: deque[bool] = deque(
            maxlen=high_ticket_pn_circuit_breaker_window
        )

    @property
    def _frozen(self) -> bool:
        if self._freeze_owner is not None:
            return self._freeze_owner._frozen
        return self._frozen_flag

    @_frozen.setter
    def _frozen(self, value: bool) -> None:
        if self._freeze_owner is not None:
            self._freeze_owner._frozen = bool(value)
        else:
            self._frozen_flag = bool(value)

    @property
    def is_frozen(self) -> bool:
        return self._frozen

    @property
    def is_pn_circuit_open(self) -> bool:
        if len(self._pn_outcomes) < self.pn_circuit_breaker_min_samples:
            return False
        failure_rate = sum(self._pn_outcomes) / len(self._pn_outcomes)
        return failure_rate > self.pn_circuit_breaker_threshold

    @property
    def is_high_ticket_pn_circuit_open(self) -> bool:
        if len(self._high_ticket_pn_outcomes) < self.high_ticket_pn_circuit_breaker_min_samples:
            return False
        failure_rate = sum(self._high_ticket_pn_outcomes) / len(self._high_ticket_pn_outcomes)
        return failure_rate > self.high_ticket_pn_circuit_breaker_threshold

    def record_pn_attempt_result(self, failed: bool, *, is_high_risk: bool = False) -> None:
        """Record a PN outcome into the global (and optionally high-ticket) circuit-breaker window."""
        outcome = bool(failed)
        self._pn_outcomes.append(outcome)
        if is_high_risk:
            self._high_ticket_pn_outcomes.append(outcome)

    def reset_circuit_breaker(self) -> None:
        """Clear both global and high-ticket rolling PN circuit-breaker windows."""
        self._pn_outcomes.clear()
        self._high_ticket_pn_outcomes.clear()

    def freeze(self) -> None:
        """Freeze bandit posterior updates (used after discovery calibration)."""
        self._frozen = True

    def unfreeze(self) -> None:
        """Re-enable online posterior updates."""
        self._frozen = False

    def compute_context_d_star(self, ctx: ChannelContext) -> float:
        """Compute break-even relative conversion drop d* for the given ticket context."""
        ticket_mxn = ctx.ticket_centavos / 100.0
        denom = (ticket_mxn * self.gross_margin) - self.codi_var_cost_mxn
        if denom <= 1e-6:
            return 0.0
        return max(0.0, (self.reference_psp_fee_mxn - self.codi_var_cost_mxn) / denom)

    def is_high_risk_ticket(self, ctx: ChannelContext) -> bool:
        """Return True when ticket exceeds high-ticket threshold or d* falls below tighten threshold."""
        return (ctx.ticket_centavos >= self.high_ticket_threshold_centavos) or (
            self.compute_context_d_star(ctx) < self.d_star_tighten_threshold
        )

    def effective_kappa(self, ctx: ChannelContext) -> float:
        """Scale exploration bonus down proportionally on tight-d* / high-ticket contexts."""
        if not self.risk_aware_exploration:
            return self.kappa
        d_star = self.compute_context_d_star(ctx)
        if (
            d_star >= self.d_star_tighten_threshold
            and ctx.ticket_centavos < self.high_ticket_threshold_centavos
        ):
            return self.kappa
        scale = max(0.25, min(1.0, d_star / self.d_star_tighten_threshold))
        return round(self.kappa * scale, 6)

    def _parent_total_pulls(self, ctx: ChannelContext) -> float:
        dev_cls = bucket_device_class(ctx.device_surface)
        has_phone_str = "phone_yes" if ctx.has_valid_phone else "phone_no"
        total = 0.0
        for b_key, b_arms in self._buckets.items():
            if len(b_key) >= 3 and b_key[0] == dev_cls and b_key[2] == has_phone_str:
                for ch in self._active_arms:
                    st = b_arms.get(ch)
                    if st is not None:
                        total += st.total_pulls
        return total

    def effective_min_exploration_pulls(self, ctx: ChannelContext) -> int:
        """Reduce forced exploration pulls on high-risk or ultra-tight-d* tickets."""
        if not self.risk_aware_exploration or not self.is_high_risk_ticket(ctx):
            return self.min_exploration_pulls
        d_star = self.compute_context_d_star(ctx)
        if d_star < 0.005:
            if self._frozen or self._parent_total_pulls(ctx) >= 2.0:
                return 0
            return min(self.min_exploration_pulls, 1)
        return min(self.min_exploration_pulls, 1)

    def context_key(self, ctx: ChannelContext) -> ContextBucket:
        """Build discrete bucket key `(device_class, ticket_tier, has_phone[, order_flow])`."""
        device_class = bucket_device_class(ctx.device_surface)
        ticket_tier = bucket_ticket_tier(
            ctx.ticket_centavos,
            mtu_advisory_centavos=self.mtu_advisory_centavos,
            codi_cap_centavos=self.codi_cap_centavos,
        )
        has_phone_str = "phone_yes" if ctx.has_valid_phone else "phone_no"
        if self.include_order_flow:
            order_flow = (ctx.order_flow or "post_checkout_pending").strip().lower()
            return (device_class, ticket_tier, has_phone_str, order_flow)
        return (device_class, ticket_tier, has_phone_str)

    def _get_arms(self, key: ContextBucket) -> dict[ChannelArm, BanditArmStats]:
        arms = self._buckets.get(key)
        if arms is None:
            arms = {}
            self._buckets[key] = arms
        for arm in self._active_arms:
            arms.setdefault(arm, BanditArmStats())
        return arms

    def _peek_arms(self, key: ContextBucket) -> dict[ChannelArm, BanditArmStats]:
        arms = self._buckets.get(key)
        if arms is None:
            return {arm: BanditArmStats() for arm in self._active_arms}
        return {arm: (arms.get(arm) or BanditArmStats()) for arm in self._active_arms}

    def _parent_eb_aggregates(
        self, ctx: ChannelContext
    ) -> tuple[
        dict[ChannelArm, float],
        dict[ChannelArm, float],
        dict[ChannelArm, float],
        dict[ChannelArm, float],
    ]:
        dev_cls = bucket_device_class(ctx.device_surface)
        has_phone_str = "phone_yes" if ctx.has_valid_phone else "phone_no"
        parent_succ: dict[ChannelArm, float] = {ch: 0.0 for ch in self._active_arms}
        parent_fail: dict[ChannelArm, float] = {ch: 0.0 for ch in self._active_arms}
        parent_lat_sum: dict[ChannelArm, float] = {ch: 0.0 for ch in self._active_arms}
        parent_lat_w: dict[ChannelArm, float] = {ch: 0.0 for ch in self._active_arms}
        for b_key, b_arms in self._buckets.items():
            if len(b_key) >= 3 and b_key[0] == dev_cls and b_key[2] == has_phone_str:
                for ch in self._active_arms:
                    st = b_arms.get(ch) or BanditArmStats()
                    parent_succ[ch] += st.success_count
                    parent_fail[ch] += st.failure_count
                    parent_lat_sum[ch] += st.latency_weighted_sum
                    parent_lat_w[ch] += st.latency_weight_total
        return parent_succ, parent_fail, parent_lat_sum, parent_lat_w

    def score_arms(self, ctx: ChannelContext) -> dict[str, float]:
        """Compute discounted Beta-Bernoulli UCB scores (and EB-pooled exploitation when frozen)."""
        key = self.context_key(ctx)
        arms = self._peek_arms(key)
        bucket_pulls = sum(arms[ch].total_pulls for ch in self._active_arms)
        log_term = math.log(max(0.0, bucket_pulls) + 2.0)
        eff_kappa = self.effective_kappa(ctx)

        if not self._frozen:
            scores: dict[str, float] = {}
            use_cold_eb = bucket_pulls == 0.0 and self.risk_aware_exploration
            if use_cold_eb:
                parent_succ, parent_fail, parent_lat_sum, parent_lat_w = self._parent_eb_aggregates(
                    ctx
                )
                eb_prior_strength = 4.0
            else:
                parent_succ = {}
                parent_fail = {}
                parent_lat_sum = {}
                parent_lat_w = {}
                eb_prior_strength = 0.0

            for channel in self._active_arms:
                stats = arms[channel]
                eb_alpha = 0.0
                eb_beta = 0.0
                if use_cold_eb:
                    parent_total = parent_succ[channel] + parent_fail[channel]
                    if parent_total > 0.0:
                        parent_rate = (self.alpha_prior + parent_succ[channel]) / (
                            self.alpha_prior + self.beta_prior + parent_total
                        )
                        eb_alpha = eb_prior_strength * parent_rate
                        eb_beta = eb_prior_strength * (1.0 - parent_rate)

                alpha = self.alpha_prior + eb_alpha + stats.success_count
                beta = self.beta_prior + eb_beta + stats.failure_count
                n_arm = alpha + beta
                mean_reward = alpha / n_arm
                exploration_bonus = eff_kappa * math.sqrt(log_term / n_arm)

                if use_cold_eb and parent_lat_w[channel] > 0.0:
                    parent_lat = parent_lat_sum[channel] / parent_lat_w[channel]
                    total_lat_weight = eb_prior_strength + stats.latency_weight_total
                    mean_lat = (
                        eb_prior_strength * parent_lat + stats.latency_weighted_sum
                    ) / total_lat_weight
                else:
                    mean_lat = stats.mean_latency(self.default_latency_seconds)

                latency_penalty = self.lambda_latency * min(
                    1.0, max(0.0, mean_lat) / self.t_max_seconds
                )
                fee_penalty = self.payment_link_fee_penalty if channel == "PAYMENT_LINK" else 0.0
                scores[channel] = round(
                    mean_reward + exploration_bonus - latency_penalty - fee_penalty,
                    6,
                )
            return scores

        parent_succ, parent_fail, parent_lat_sum, parent_lat_w = self._parent_eb_aggregates(ctx)
        eb_prior_strength = 6.0
        scores = {}
        for channel in self._active_arms:
            stats = arms[channel]
            parent_total = parent_succ[channel] + parent_fail[channel]
            if parent_total > 0.0:
                parent_rate = (self.alpha_prior + parent_succ[channel]) / (
                    self.alpha_prior + self.beta_prior + parent_total
                )
                eb_alpha = eb_prior_strength * parent_rate
                eb_beta = eb_prior_strength * (1.0 - parent_rate)
            else:
                eb_alpha = 0.0
                eb_beta = 0.0

            alpha = self.alpha_prior + eb_alpha + stats.success_count
            beta = self.beta_prior + eb_beta + stats.failure_count
            n_arm = alpha + beta
            mean_reward = alpha / n_arm
            parent_lat = (
                (parent_lat_sum[channel] / parent_lat_w[channel])
                if parent_lat_w[channel] > 0.0
                else self.default_latency_seconds
            )
            eb_lat_weight = eb_prior_strength if parent_lat_w[channel] > 0.0 else 0.0
            total_lat_weight = eb_lat_weight + stats.latency_weight_total
            mean_lat = (
                (eb_lat_weight * parent_lat + stats.latency_weighted_sum) / total_lat_weight
                if total_lat_weight > 0.0
                else self.default_latency_seconds
            )
            latency_penalty = self.lambda_latency * min(
                1.0, max(0.0, mean_lat) / self.t_max_seconds
            )
            fee_penalty = self.payment_link_fee_penalty if channel == "PAYMENT_LINK" else 0.0
            scores[channel] = round(mean_reward - latency_penalty - fee_penalty, 6)
        return scores

    def _compute_counterfactual_channel(
        self, ctx: ChannelContext, scores: dict[str, float]
    ) -> ChannelArm:
        breaker_open = self.is_pn_circuit_open or (
            self.is_high_risk_ticket(ctx) and self.is_high_ticket_pn_circuit_open
        )
        pn_eligible = ctx.has_valid_phone and ctx.previous_pn_failures == 0 and not breaker_open
        eligible_shadow_arms: list[ChannelArm] = [
            ch for ch in self._active_arms if ch != "PN" or pn_eligible
        ]
        eff_min_pulls = self.effective_min_exploration_pulls(ctx)
        if not self._frozen and eff_min_pulls > 0:
            arms = self._peek_arms(self.context_key(ctx))
            explore_order: tuple[ChannelArm, ...] = ("PN", "QR", "PAYMENT_LINK")
            under_explored = [
                ch
                for ch in explore_order
                if ch in eligible_shadow_arms and arms[ch].total_pulls < eff_min_pulls
            ]
            if under_explored:
                return min(under_explored, key=lambda ch: arms[ch].total_pulls)
        return max(eligible_shadow_arms, key=lambda ch: (scores[ch], _TIE_ORDER[ch]))

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision:
        """Select optimal channel with Banxico cap, CNBV MTU advisory, circuit-breaker, observation-mode, and 3-arm UCB."""
        exceeds_mtu = (
            self.mtu_advisory_centavos > 0
            and ctx.ticket_centavos > self.mtu_advisory_centavos
        )
        decision_mtu_centavos = (
            self.mtu_advisory_centavos if self.mtu_advisory_centavos > 0 else None
        )
        advisory_rail: FallbackRail | None = (
            self.high_cap_fallback_rail if exceeds_mtu else None
        )

        d_star = self.compute_context_d_star(ctx)
        d_star_out = round(d_star, 6)
        eff_kappa = self.effective_kappa(ctx)
        high_risk = self.is_high_risk_ticket(ctx)
        breaker_open = self.is_pn_circuit_open or (
            high_risk and self.is_high_ticket_pn_circuit_open
        )

        # 1. Banxico Circular 2/2025 Hard Cap.
        if ctx.ticket_centavos > self.codi_cap_centavos:
            cap_scores: dict[str, float] = {ch: 0.0 for ch in self._active_arms}
            cap_scores[self.high_cap_fallback_rail] = 1.0
            return ChannelDecision(
                selected_channel=self.high_cap_fallback_rail,
                fallback_channel=None,
                fallback_rail=self.high_cap_fallback_rail,
                exceeds_codi_cap=True,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                observation_mode=self.observation_mode,
                circuit_breaker_open=breaker_open,
                reason="banxico_codi_cap_circular_2_2025_fallback",
                ucb_scores=cap_scores,
                d_star=d_star_out,
                effective_kappa=eff_kappa,
            )

        # 2. Score arms & exploration budget.
        scores = self.score_arms(ctx)
        eff_min_pulls = self.effective_min_exploration_pulls(ctx)

        # 3. Observation Mode.
        if self.observation_mode:
            shadow = self._compute_counterfactual_channel(ctx, scores)
            return ChannelDecision(
                selected_channel="QR",
                fallback_channel=None,
                fallback_rail=None,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                observation_mode=True,
                circuit_breaker_open=breaker_open,
                shadow_channel=shadow,
                reason="observation_mode_deterministic_qr",
                ucb_scores=scores,
                d_star=d_star_out,
                effective_kappa=eff_kappa,
            )

        # 4. Circuit Breaker Open (excludes PN).
        if breaker_open:
            breaker_reason = (
                "pn_circuit_breaker_open"
                if self.is_pn_circuit_open
                else "pn_high_ticket_circuit_breaker_open"
            )
            if self.enable_payment_link_arm and scores["PAYMENT_LINK"] > scores["QR"]:
                selected_cb: ChannelArm = "PAYMENT_LINK"
            else:
                selected_cb = "QR"
            return ChannelDecision(
                selected_channel=selected_cb,
                fallback_channel=None,
                fallback_rail=None,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                observation_mode=False,
                circuit_breaker_open=True,
                reason=breaker_reason,
                ucb_scores=scores,
                d_star=d_star_out,
                effective_kappa=eff_kappa,
            )

        # 5. No Valid Phone or Prior PN Failure (excludes PN).
        if not ctx.has_valid_phone or ctx.previous_pn_failures > 0:
            base_reason = (
                "deterministic_qr_no_valid_phone"
                if not ctx.has_valid_phone
                else "automatic_qr_fallback_prior_pn_failure"
            )
            if not self.enable_payment_link_arm:
                return ChannelDecision(
                    selected_channel="QR",
                    fallback_channel=None,
                    exceeds_codi_cap=False,
                    exceeds_mtu_advisory=exceeds_mtu,
                    mtu_advisory_centavos=decision_mtu_centavos,
                    advisory_fallback_rail=advisory_rail,
                    reason=base_reason,
                    ucb_scores={"QR": 1.0, "PN": 0.0},
                    d_star=d_star_out,
                    effective_kappa=eff_kappa,
                )

            non_pn_arms: tuple[ChannelArm, ...] = ("QR", "PAYMENT_LINK")
            if not self._frozen and eff_min_pulls > 0:
                arms = self._peek_arms(self.context_key(ctx))
                under_non_pn = [ch for ch in non_pn_arms if arms[ch].total_pulls < eff_min_pulls]
                if under_non_pn:
                    explore_ch = min(under_non_pn, key=lambda ch: arms[ch].total_pulls)
                    explore_reason = (
                        "ucb_explore_qr_min_pulls"
                        if explore_ch == "QR"
                        else "ucb_explore_payment_link_min_pulls"
                    )
                    return ChannelDecision(
                        selected_channel=explore_ch,
                        fallback_channel=None,
                        exceeds_codi_cap=False,
                        exceeds_mtu_advisory=exceeds_mtu,
                        mtu_advisory_centavos=decision_mtu_centavos,
                        advisory_fallback_rail=advisory_rail,
                        reason=explore_reason,
                        ucb_scores=scores,
                        d_star=d_star_out,
                        effective_kappa=eff_kappa,
                    )

            best_non_pn = max(non_pn_arms, key=lambda ch: (scores[ch], _TIE_ORDER[ch]))
            return ChannelDecision(
                selected_channel=best_non_pn,
                fallback_channel=None,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason=(
                    "ucb_selected_payment_link"
                    if best_non_pn == "PAYMENT_LINK"
                    else base_reason
                ),
                ucb_scores=scores,
                d_star=d_star_out,
                effective_kappa=eff_kappa,
            )

        # 6. All Active Arms Eligible.
        if not self._frozen and eff_min_pulls > 0:
            arms = self._peek_arms(self.context_key(ctx))
            explore_order: tuple[ChannelArm, ...] = ("PN", "QR", "PAYMENT_LINK")
            under_explored = [
                ch
                for ch in explore_order
                if ch in self._active_arms and arms[ch].total_pulls < eff_min_pulls
            ]
            if under_explored:
                explore_arm = min(under_explored, key=lambda ch: arms[ch].total_pulls)
                if explore_arm == "PN":
                    return ChannelDecision(
                        selected_channel="PN",
                        fallback_channel="QR",
                        exceeds_codi_cap=False,
                        exceeds_mtu_advisory=exceeds_mtu,
                        mtu_advisory_centavos=decision_mtu_centavos,
                        advisory_fallback_rail=advisory_rail,
                        reason="ucb_explore_pn_min_pulls",
                        ucb_scores=scores,
                        d_star=d_star_out,
                        effective_kappa=eff_kappa,
                    )
                if explore_arm == "PAYMENT_LINK":
                    return ChannelDecision(
                        selected_channel="PAYMENT_LINK",
                        fallback_channel=None,
                        exceeds_codi_cap=False,
                        exceeds_mtu_advisory=exceeds_mtu,
                        mtu_advisory_centavos=decision_mtu_centavos,
                        advisory_fallback_rail=advisory_rail,
                        reason="ucb_explore_payment_link_min_pulls",
                        ucb_scores=scores,
                        d_star=d_star_out,
                        effective_kappa=eff_kappa,
                    )
                return ChannelDecision(
                    selected_channel="QR",
                    fallback_channel=None,
                    exceeds_codi_cap=False,
                    exceeds_mtu_advisory=exceeds_mtu,
                    mtu_advisory_centavos=decision_mtu_centavos,
                    advisory_fallback_rail=advisory_rail,
                    reason="ucb_explore_qr_min_pulls",
                    ucb_scores=scores,
                    d_star=d_star_out,
                    effective_kappa=eff_kappa,
                )

        best = max(self._active_arms, key=lambda ch: (scores[ch], _TIE_ORDER[ch]))
        if best == "PN":
            return ChannelDecision(
                selected_channel="PN",
                fallback_channel="QR",
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason="ucb_selected_pn_with_qr_fallback",
                ucb_scores=scores,
                d_star=d_star_out,
                effective_kappa=eff_kappa,
            )
        if best == "PAYMENT_LINK":
            return ChannelDecision(
                selected_channel="PAYMENT_LINK",
                fallback_channel=None,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=exceeds_mtu,
                mtu_advisory_centavos=decision_mtu_centavos,
                advisory_fallback_rail=advisory_rail,
                reason="ucb_selected_payment_link",
                ucb_scores=scores,
                d_star=d_star_out,
                effective_kappa=eff_kappa,
            )
        return ChannelDecision(
            selected_channel="QR",
            fallback_channel=None,
            exceeds_codi_cap=False,
            exceeds_mtu_advisory=exceeds_mtu,
            mtu_advisory_centavos=decision_mtu_centavos,
            advisory_fallback_rail=advisory_rail,
            reason="ucb_selected_qr",
            ucb_scores=scores,
            d_star=d_star_out,
            effective_kappa=eff_kappa,
        )

    def update(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None:
        """Update discounted Beta-Bernoulli posterior, latency estimate, and PN circuit breaker unless frozen."""
        if self._frozen:
            return

        if channel == "PN":
            self.record_pn_attempt_result(
                failed=not completed,
                is_high_risk=self.is_high_risk_ticket(ctx),
            )

        if channel not in self._active_arms:
            return

        key = self.context_key(ctx)
        arms = self._get_arms(key)
        stats = arms[channel]

        stats.success_count = (self.gamma * stats.success_count) + (1.0 if completed else 0.0)
        stats.failure_count = (self.gamma * stats.failure_count) + (0.0 if completed else 1.0)
        if completed:
            clamped_lat = max(0.0, float(latency_seconds))
            stats.latency_weighted_sum = (self.gamma * stats.latency_weighted_sum) + clamped_lat
            stats.latency_weight_total = (self.gamma * stats.latency_weight_total) + 1.0

    def snapshot(self) -> dict[str, dict[str, dict[str, float]]]:
        """Return a serializable copy of learned bucket posteriors."""
        out: dict[str, dict[str, dict[str, float]]] = {}
        for key, arms in sorted(self._buckets.items()):
            bucket_name = "|".join(key)
            out[bucket_name] = {
                ch: {
                    "alpha": round(self.alpha_prior + st.success_count, 4),
                    "beta": round(self.beta_prior + st.failure_count, 4),
                    "mean_rate": round(
                        (self.alpha_prior + st.success_count)
                        / (
                            self.alpha_prior
                            + st.success_count
                            + self.beta_prior
                            + st.failure_count
                        ),
                        4,
                    ),
                    "mean_latency_s": round(st.mean_latency(self.default_latency_seconds), 2),
                    "pulls": round(st.total_pulls, 2),
                }
                for ch, st in arms.items()
            }
        return out
