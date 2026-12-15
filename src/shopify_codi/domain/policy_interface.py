"""Shared channel-selection and polling policy protocol decoupling services from optimizer."""

from __future__ import annotations

from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field

BANXICO_CODI_REGULATORY_CAP_CENTAVOS = 5_200_000
BANXICO_CODI_BASE_CAP_CENTAVOS = BANXICO_CODI_REGULATORY_CAP_CENTAVOS
CNBV_MTU_ADVISORY_CENTAVOS = 1_280_000


class ChannelContext(BaseModel):
    """Sanitized runtime context passed to the CoDi channel/polling policy."""

    device_surface: str = Field(min_length=1)
    ticket_centavos: int = Field(gt=0)
    has_valid_phone: bool
    order_flow: str = Field(min_length=1)
    vertical: str = Field(default="general", min_length=1)
    previous_pn_failures: int = Field(default=0, ge=0)


class ChannelDecision(BaseModel):
    """Channel selection output with optional fallback, cap guard, and safety flags."""

    selected_channel: Literal["QR", "PN", "PAYMENT_LINK", "SPEI_CLABE"]
    fallback_channel: Literal["QR"] | None = None
    fallback_rail: Literal["PAYMENT_LINK", "SPEI_CLABE"] | None = None
    exceeds_codi_cap: bool = False
    exceeds_mtu_advisory: bool = False
    mtu_advisory_centavos: int | None = None
    advisory_fallback_rail: Literal["PAYMENT_LINK", "SPEI_CLABE"] | None = None
    observation_mode: bool = False
    circuit_breaker_open: bool = False
    shadow_channel: str | None = None
    reason: str = Field(min_length=1)
    ucb_scores: dict[str, float] = Field(default_factory=dict)
    d_star: float | None = None
    effective_kappa: float | None = None


@runtime_checkable
class CodiPolicyProtocol(Protocol):
    """Protocol implemented by adaptive and baseline CoDi channel/polling policies."""

    def select_channel(self, ctx: ChannelContext) -> ChannelDecision: ...

    def next_poll_delay_seconds(
        self,
        elapsed_seconds: int,
        poll_count: int,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        ticket_centavos: int,
    ) -> int | None: ...

    def record_outcome(
        self,
        ctx: ChannelContext,
        channel: Literal["QR", "PN", "PAYMENT_LINK"],
        completed: bool,
        latency_seconds: float,
    ) -> None: ...
