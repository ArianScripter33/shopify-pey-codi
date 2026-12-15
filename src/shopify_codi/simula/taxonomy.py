"""Simula (arXiv:2603.29791) Stage 1 global hierarchical taxonomy for Shopify CoDi scenarios."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

SplitName = Literal["discovery", "holdout"]
DeviceSurface = Literal["mobile_inapp_webview", "mobile_browser", "desktop_browser"]
OrderFlow = Literal["post_checkout_pending", "draft_order_invoice"]
TicketTier = Literal[
    "low_150_499",
    "mid_500_1999",
    "high_2000_12800",
    "mtu_advisory_12801_52000",
    "high_cap_gt_52000",
]
EdgeStressMode = Literal[
    "happy_path",
    "dropped_webhook",
    "duplicate_webhook",
    "out_of_order_webhook_before_issue_ack",
    "partial_single_payment",
    "split_multi_payment_exact",
    "overpayment_same_qr",
    "issuance_timeout_outcome_unknown",
    "pn_failed_pre_send",
    "bank_app_dropoff",
    "late_payment_after_expiry",
    "invalid_hmac_attack",
]

DISCOVERY_VERTICALS: tuple[str, ...] = (
    "reposteria_encargos",
    "belleza_citas",
    "ropa_social",
    "floreria_local",
)

HOLDOUT_VERTICALS: tuple[str, ...] = (
    "electronica_refacciones",
    "servicios_profesionales",
)

DEVICE_SURFACES: tuple[DeviceSurface, ...] = (
    "mobile_inapp_webview",
    "mobile_browser",
    "desktop_browser",
)

ORDER_FLOWS: tuple[OrderFlow, ...] = (
    "post_checkout_pending",
    "draft_order_invoice",
)

TICKET_TIERS: tuple[TicketTier, ...] = (
    "low_150_499",
    "mid_500_1999",
    "high_2000_12800",
)

INVENTORY_HOLD_DROPOFF_SHARE: float = 0.45
INVENTORY_HOLD_SURFACE_WEIGHTS: dict[DeviceSurface, float] = {
    "mobile_inapp_webview": 0.50,
    "mobile_browser": 0.35,
    "desktop_browser": 0.15,
}

EDGE_STRESS_MODES: tuple[EdgeStressMode, ...] = (
    "happy_path",
    "dropped_webhook",
    "duplicate_webhook",
    "out_of_order_webhook_before_issue_ack",
    "partial_single_payment",
    "split_multi_payment_exact",
    "overpayment_same_qr",
    "issuance_timeout_outcome_unknown",
    "pn_failed_pre_send",
    "bank_app_dropoff",
    "late_payment_after_expiry",
    "invalid_hmac_attack",
)


class PaymentTranche(BaseModel):
    """Single CoDi payment tranche within a scenario."""

    tranche_index: int = Field(ge=0)
    requested_centavos: int = Field(gt=0)
    settled_centavos: int = Field(gt=0)
    settlement_delay_seconds: int = Field(gt=0)
    webhook_delivery_delay_seconds: int | None = Field(default=None, ge=0)
    duplicate_webhook_count: int = Field(default=0, ge=0)
    out_of_order_before_issue_ack: bool = False
    late_after_expiry: bool = False


class ChannelBehaviorProfile(BaseModel):
    """Counterfactual buyer/bank behavior for a given CoDi channel (`QR` or `PN`)."""

    will_complete: bool
    settlement_delay_seconds: int = Field(gt=0)
    pre_send_error: bool = False
    issuance_timeout: bool = False
    dropoff_reason: str | None = None


class ScenarioTimelineEvent(BaseModel):
    """Monotonic audit timeline event synthesized during Stage 2 complexification."""

    timestamp_offset_s: int = Field(ge=0)
    event_type: str = Field(min_length=1)
    channel_scope: Literal["ALL", "QR", "PN"] = "ALL"
    detail: dict[str, Any] = Field(default_factory=dict)


class GroundTruthExpectation(BaseModel):
    """Expected end-state assertions when the scenario executes completely."""

    expected_status: str = Field(min_length=1)
    expected_paid_centavos: int = Field(ge=0)
    expected_shopify_marked_paid: bool
    expected_review_count: int = Field(ge=0)
    expected_restocked: bool = False


class SimulaScenario(BaseModel):
    """Validated synthetic Shopify + Pey CoDi end-to-end scenario."""

    scenario_id: str = Field(min_length=1)
    split: SplitName
    vertical: str = Field(min_length=1)
    shop_domain: str = Field(min_length=1)
    shopify_order_id: str = Field(min_length=1)
    order_name: str = Field(min_length=1)
    order_token: str = Field(min_length=1)
    device_surface: DeviceSurface
    order_flow: OrderFlow
    ticket_tier: TicketTier
    expected_amount_centavos: int = Field(gt=0)
    has_phone: bool
    synthetic_phone_10d: str | None = None
    edge_stress_mode: EdgeStressMode
    tranches: list[PaymentTranche] = Field(default_factory=list)
    qr_behavior: ChannelBehaviorProfile
    pn_behavior: ChannelBehaviorProfile
    timeline_events: list[ScenarioTimelineEvent] = Field(default_factory=list)
    ground_truth: GroundTruthExpectation
    tamper_hmac: bool = False


class CriticRejections(BaseModel):
    """Counts of Stage 3 Double-Critic rejections by rule."""

    total_candidates: int = 0
    accepted: int = 0
    structural_rejected: int = 0
    semantic_rejected: int = 0
    by_rule: dict[str, int] = Field(default_factory=dict)


class GeneratedDataset(BaseModel):
    """Disjoint `discovery` and `holdout` scenario splits with Double-Critic telemetry."""

    seed: int
    discovery: list[SimulaScenario]
    holdout: list[SimulaScenario]
    discovery_rejections: CriticRejections
    holdout_rejections: CriticRejections
