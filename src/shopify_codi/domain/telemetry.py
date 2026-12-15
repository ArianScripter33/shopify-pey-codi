"""Privacy-safe 8-block pilot telemetry schema and aggregation helpers (DR Section 4)."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from shopify_codi.domain.exceptions import ValidationError
from shopify_codi.domain.models import utc_now_iso

_FORBIDDEN_PHONE_KEYS = {
    "phone",
    "phone_number",
    "phonenumber",
    "telefono",
    "tel",
    "mobile",
    "celular",
    "customer_phone",
    "buyer_phone",
}
_ALLOWED_PHONE_FLAG_KEYS = {"phone_valid_mx10"}
_TEN_PLUS_DIGITS_RE = re.compile(r"\b\d{10,15}\b")
_FORMATTED_PHONE_RE = re.compile(r"(?<!\d)(?:\+?52\s*1?\s*)?(?:\(?\d{2,3}\)?[\s\-.]*){2,4}\d{2,4}(?!\d)")


def _contains_phone_digits(text: str) -> bool:
    if _TEN_PLUS_DIGITS_RE.search(text):
        return True
    for match in _FORMATTED_PHONE_RE.finditer(text):
        digits_only = re.sub(r"\D", "", match.group(0))
        if len(digits_only) in {10, 12, 13}:
            return True
    return False


def _guard_telemetry_no_phone(value: Any, *, field_path: str = "root") -> Any:
    if isinstance(value, dict):
        for raw_key, raw_val in value.items():
            key_lower = str(raw_key).strip().lower()
            if key_lower in _ALLOWED_PHONE_FLAG_KEYS:
                if not isinstance(raw_val, bool):
                    raise ValidationError(
                        f"Eligibility flag {raw_key!r} must be a boolean, not a raw phone value"
                    )
                continue
            if (
                key_lower in _FORBIDDEN_PHONE_KEYS
                or "phone" in key_lower
                or "telefono" in key_lower
                or "msisdn" in key_lower
            ):
                raise ValidationError(
                    f"Raw phone key {raw_key!r} is strictly forbidden in pilot telemetry"
                )
            _guard_telemetry_no_phone(raw_val, field_path=f"{field_path}.{raw_key}")
    elif isinstance(value, (list, tuple)):
        for idx, item in enumerate(value):
            _guard_telemetry_no_phone(item, field_path=f"{field_path}[{idx}]")
    elif isinstance(value, str):
        if _contains_phone_digits(value):
            raise ValidationError(
                f"Potential 10-digit phone number detected in telemetry field {field_path!r}"
            )
    return value


class SurfaceClassification(BaseModel):
    """Block 1: Checkout surface & OS classification."""

    model_config = ConfigDict(extra="forbid")

    surface_class: Literal["mobile_inapp_webview", "mobile_browser", "desktop_browser"]
    os_family: Literal["ios", "android", "desktop", "unknown"] = "unknown"


class OrderEligibility(BaseModel):
    """Block 2: Order eligibility, Banxico Circular 2/2025 cap, and CNBV MTU advisory."""

    model_config = ConfigDict(extra="forbid")

    phone_valid_mx10: bool
    amount_mxn: float = Field(gt=0)
    exceeds_codi_cap: bool
    exceeds_mtu_advisory: bool = False

    @model_validator(mode="before")
    @classmethod
    def _accept_legacy_cap_key(cls, data: Any) -> Any:
        if isinstance(data, dict) and "exceeds_8000_cap" in data and "exceeds_codi_cap" not in data:
            copied = dict(data)
            copied["exceeds_codi_cap"] = copied.pop("exceeds_8000_cap")
            return copied
        return data


class PeyIssuanceTelemetry(BaseModel):
    """Block 3: Pey channel issuance outcome and latency."""

    model_config = ConfigDict(extra="forbid")

    channel_selected: str = Field(min_length=1)
    pey_http_status: int | None = Field(default=None, ge=100, le=599)
    pey_error_code: str | None = None
    issue_latency_ms: int = Field(ge=0)


class SettlementTimingTelemetry(BaseModel):
    """Block 4: Settlement latency relative to CoDi issuance."""

    model_config = ConfigDict(extra="forbid")

    t_paid_minus_t_issued_sec: float | None = Field(default=None, ge=0)


class WebhookReliabilityTelemetry(BaseModel):
    """Block 5: Pey webhook delivery vs. polling recovery reliability."""

    model_config = ConfigDict(extra="forbid")

    webhook_arrived: bool
    webhook_delay_sec: float | None = Field(default=None, ge=0)
    recovered_by_poll: bool


class TerminalOutcomeTelemetry(BaseModel):
    """Block 6: Terminal reconciliation state."""

    model_config = ConfigDict(extra="forbid")

    terminal_state: Literal[
        "PAID_EXACT",
        "EXPIRED_UNPAID",
        "PARTIAL",
        "SPLIT",
        "OVERPAYMENT",
        "LATE_PAYMENT_AFTER_EXPIRY",
        "BANK_ACCOUNT_MISMATCH",
        "REFUND_REQUESTED",
        "REJECTED_401",
    ]


class ThankYouDropoffTelemetry(BaseModel):
    """Block 7: Thank You / Order Status external session click-through."""

    model_config = ConfigDict(extra="forbid")

    clicked_external_session: bool | None = None


class ControlConversionTelemetry(BaseModel):
    """Block 8: A/B conversion delta and break-even d* reference."""

    model_config = ConfigDict(extra="forbid")

    ab_conversion_delta: float | None = None
    break_even_d_star: float | None = None


class PilotTelemetryEvent(BaseModel):
    """Privacy-safe 8-block pilot telemetry schema derived from DR Section 4 (Pages 44-45)."""

    model_config = ConfigDict(extra="forbid")

    surface: SurfaceClassification
    eligibility: OrderEligibility
    issuance: PeyIssuanceTelemetry
    settlement_timing: SettlementTimingTelemetry
    webhook_reliability: WebhookReliabilityTelemetry
    terminal_outcome: TerminalOutcomeTelemetry
    thank_you_dropoff: ThankYouDropoffTelemetry = Field(default_factory=ThankYouDropoffTelemetry)
    control_conversion: ControlConversionTelemetry = Field(
        default_factory=ControlConversionTelemetry
    )
    shop_domain: str | None = None
    recorded_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="before")
    @classmethod
    def _reject_raw_phone_in_input(cls, data: Any) -> Any:
        return _guard_telemetry_no_phone(data)

    @model_validator(mode="after")
    def _reject_raw_phone_in_fields(self) -> PilotTelemetryEvent:
        _guard_telemetry_no_phone(self.model_dump(mode="json"))
        return self


def _percentile(sorted_values: list[float], q: float) -> float | None:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return round(float(sorted_values[0]), 4)
    pos = (q / 100.0) * (len(sorted_values) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = pos - lo
    interp = sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo])
    return round(float(interp), 4)


def aggregate_pilot_telemetry(events: list[PilotTelemetryEvent]) -> dict[str, Any]:
    """Aggregate 8-block pilot telemetry events into channel percentiles and reliability KPIs."""
    total = len(events)
    if total == 0:
        return {
            "total_events": 0,
            "settlement_latency_by_channel": {},
            "webhook_arrived_count": 0,
            "poll_recovery_count": 0,
            "settled_count": 0,
            "webhook_reliability_rate": 0.0,
            "cap_exceedance_count": 0,
            "cap_exceedance_rate": 0.0,
            "mtu_advisory_count": 0,
            "mtu_advisory_rate": 0.0,
            "terminal_state_counts": {},
            "surface_counts": {},
            "channel_counts": {},
        }

    latencies_by_channel: dict[str, list[float]] = defaultdict(list)
    terminal_counts: Counter[str] = Counter()
    surface_counts: Counter[str] = Counter()
    channel_counts: Counter[str] = Counter()
    webhook_arrived_count = 0
    poll_recovery_count = 0
    settled_count = 0
    cap_exceedance_count = 0
    mtu_advisory_count = 0

    for ev in events:
        channel = ev.issuance.channel_selected
        channel_counts[channel] += 1
        surface_counts[ev.surface.surface_class] += 1
        terminal_counts[ev.terminal_outcome.terminal_state] += 1
        if ev.eligibility.exceeds_codi_cap:
            cap_exceedance_count += 1
        if ev.eligibility.exceeds_mtu_advisory:
            mtu_advisory_count += 1
        if ev.settlement_timing.t_paid_minus_t_issued_sec is not None:
            latencies_by_channel[channel].append(
                float(ev.settlement_timing.t_paid_minus_t_issued_sec)
            )
        if ev.webhook_reliability.webhook_arrived:
            webhook_arrived_count += 1
        if ev.webhook_reliability.recovered_by_poll:
            poll_recovery_count += 1
        if ev.webhook_reliability.webhook_arrived or ev.webhook_reliability.recovered_by_poll:
            settled_count += 1

    latency_summary: dict[str, dict[str, float | int | None]] = {}
    for channel in sorted(channel_counts):
        vals = sorted(latencies_by_channel.get(channel, []))
        latency_summary[channel] = {
            "count": len(vals),
            "p50_sec": _percentile(vals, 50),
            "p75_sec": _percentile(vals, 75),
            "p90_sec": _percentile(vals, 90),
            "p95_sec": _percentile(vals, 95),
        }

    return {
        "total_events": total,
        "settlement_latency_by_channel": latency_summary,
        "webhook_arrived_count": webhook_arrived_count,
        "poll_recovery_count": poll_recovery_count,
        "settled_count": settled_count,
        "webhook_reliability_rate": (
            round(webhook_arrived_count / settled_count, 4) if settled_count > 0 else 0.0
        ),
        "cap_exceedance_count": cap_exceedance_count,
        "cap_exceedance_rate": round(cap_exceedance_count / total, 4),
        "mtu_advisory_count": mtu_advisory_count,
        "mtu_advisory_rate": round(mtu_advisory_count / total, 4),
        "terminal_state_counts": dict(sorted(terminal_counts.items())),
        "surface_counts": dict(sorted(surface_counts.items())),
        "channel_counts": dict(sorted(channel_counts.items())),
    }
