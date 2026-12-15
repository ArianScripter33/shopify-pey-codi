"""Adaptive CoDi channel selection and hazard-aware polling optimizer."""

from shopify_codi.optimizer.channel_bandit import (
    BanditArmStats,
    ChannelArm,
    ContextualChannelBandit,
    FallbackRail,
)
from shopify_codi.optimizer.policy import (
    AdaptiveCodiPolicy,
    AlwaysQRPolicy,
    StaticMobilePNPolicy,
)
from shopify_codi.optimizer.poll_scheduler import (
    CoalescedBatch,
    CoalescedPollPlan,
    HazardAwarePollScheduler,
    compute_adaptive_hold_ttl_seconds,
    plan_coalesced_batches,
)

__all__ = [
    "AdaptiveCodiPolicy",
    "AlwaysQRPolicy",
    "BanditArmStats",
    "ChannelArm",
    "CoalescedBatch",
    "CoalescedPollPlan",
    "ContextualChannelBandit",
    "FallbackRail",
    "HazardAwarePollScheduler",
    "StaticMobilePNPolicy",
    "compute_adaptive_hold_ttl_seconds",
    "plan_coalesced_batches",
]
