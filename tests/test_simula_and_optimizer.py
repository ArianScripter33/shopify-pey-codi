"""Offline tests for ContextualChannelBandit, HazardAwarePollScheduler, Simula, and benchmark."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import pytest

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import ValidationError
from shopify_codi.domain.models import AttemptStatus, Channel
from shopify_codi.domain.policy_interface import (
    BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
    CNBV_MTU_ADVISORY_CENTAVOS,
    ChannelContext,
)
from shopify_codi.domain.telemetry import (
    ControlConversionTelemetry,
    OrderEligibility,
    PeyIssuanceTelemetry,
    PilotTelemetryEvent,
    SettlementTimingTelemetry,
    SurfaceClassification,
    TerminalOutcomeTelemetry,
    ThankYouDropoffTelemetry,
    WebhookReliabilityTelemetry,
    aggregate_pilot_telemetry,
)
from shopify_codi.optimizer.channel_bandit import (
    ContextualChannelBandit,
    bucket_ticket_tier,
)
from shopify_codi.optimizer.policy import AdaptiveCodiPolicy
from shopify_codi.optimizer.poll_scheduler import (
    HazardAwarePollScheduler,
    plan_coalesced_batches,
)
from shopify_codi.simula.benchmark import (
    compute_break_even_conversion_drop,
    evaluate_high_cap_guard,
    evaluate_inventory_hold_optimization,
    evaluate_mtu_advisory_guard,
    run_benchmark,
)
from shopify_codi.simula.generator import (
    SemanticRealismCritic,
    StructuralCritic,
    export_dataset_jsonl,
    generate_inventory_hold_scenarios,
    generate_simula_dataset,
)
from shopify_codi.simula.sensitivity import (
    compute_d_star_sensitivity_surface,
    compute_tco_sensitivity_surface,
    run_burst_concurrency_sweep,
    run_pn_failure_stress_sweep,
)
from shopify_codi.simula.sensitivity import main as sensitivity_main
from shopify_codi.simula.taxonomy import (
    DISCOVERY_VERTICALS,
    EDGE_STRESS_MODES,
    HOLDOUT_VERTICALS,
    ScenarioTimelineEvent,
)
from tests.conftest import make_attempt


def test_contextual_channel_bandit_guards_updates_and_freeze() -> None:
    bandit = ContextualChannelBandit(min_exploration_pulls=1)

    no_phone_ctx = ChannelContext(
        device_surface="mobile_inapp_webview",
        ticket_centavos=35000,
        has_valid_phone=False,
        order_flow="post_checkout_pending",
        vertical="belleza_citas",
        previous_pn_failures=0,
    )
    decision_no_phone = bandit.select_channel(no_phone_ctx)
    assert decision_no_phone.selected_channel == "QR"
    assert decision_no_phone.fallback_channel is None

    prior_fail_ctx = ChannelContext(
        device_surface="mobile_inapp_webview",
        ticket_centavos=35000,
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="belleza_citas",
        previous_pn_failures=1,
    )
    decision_prior_fail = bandit.select_channel(prior_fail_ctx)
    assert decision_prior_fail.selected_channel == "QR"
    assert decision_prior_fail.fallback_channel is None

    valid_ctx = ChannelContext(
        device_surface="mobile_inapp_webview",
        ticket_centavos=35000,
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="belleza_citas",
        previous_pn_failures=0,
    )
    policy = AdaptiveCodiPolicy(bandit=bandit)
    assert policy.is_frozen is False

    # Unfrozen updates modify posteriors.
    bandit.update(valid_ctx, "PN", completed=True, latency_seconds=8.0)
    bandit.update(valid_ctx, "QR", completed=False, latency_seconds=900.0)
    snap_before = bandit.snapshot()
    assert len(snap_before) == 1

    # Frozen policy/bandit MUST NOT modify posteriors on further outcomes.
    policy.freeze()
    assert policy.is_frozen is True
    policy.record_outcome(valid_ctx, "PN", completed=False, latency_seconds=360.0)
    policy.record_outcome(valid_ctx, "QR", completed=True, latency_seconds=5.0)
    assert bandit.snapshot() == snap_before


def test_hazard_aware_poll_scheduler_intervals_and_expiration() -> None:
    scheduler = HazardAwarePollScheduler()

    # Initial webhook grace delay at poll_count == 0.
    assert scheduler.next_poll_delay_seconds(0, 0, "QR", 35000) == 22
    assert scheduler.next_poll_delay_seconds(0, 0, "PN", 35000) == 18

    # Active settlement peak (<= 90 s).
    assert scheduler.next_poll_delay_seconds(22, 1, "QR", 35000) == 15
    assert scheduler.next_poll_delay_seconds(90, 4, "PN", 35000) == 15

    # Mid-tail geometric backoff (30 s -> 60 s).
    assert scheduler.next_poll_delay_seconds(105, 5, "QR", 35000) == 30
    assert scheduler.next_poll_delay_seconds(150, 6, "QR", 35000) == 60
    assert scheduler.next_poll_delay_seconds(300, 8, "PN", 35000) == 60

    # Late tail (> 300 s up to expiration).
    assert scheduler.next_poll_delay_seconds(301, 9, "QR", 35000) == 120
    assert scheduler.next_poll_delay_seconds(320, 9, "PN", 35000) == 120

    # At or past expiration -> None.
    assert scheduler.next_poll_delay_seconds(360, 10, "PN", 35000) is None
    assert scheduler.next_poll_delay_seconds(900, 15, "QR", 35000) is None
    assert scheduler.next_poll_delay_seconds(950, 16, "QR", 35000) is None


def test_simula_dataset_determinism_disjoint_splits_stress_modes_and_critics() -> None:
    ds_a = generate_simula_dataset(seed=20261214, discovery_n=24, holdout_n=18)
    ds_b = generate_simula_dataset(seed=20261214, discovery_n=24, holdout_n=18)
    assert ds_a.model_dump() == ds_b.model_dump()

    disc_verticals = {s.vertical for s in ds_a.discovery}
    hold_verticals = {s.vertical for s in ds_a.holdout}
    assert disc_verticals.issubset(set(DISCOVERY_VERTICALS))
    assert hold_verticals.issubset(set(HOLDOUT_VERTICALS))
    assert disc_verticals.isdisjoint(hold_verticals)

    disc_ids = {s.shopify_order_id for s in ds_a.discovery}
    hold_ids = {s.shopify_order_id for s in ds_a.holdout}
    assert disc_ids.isdisjoint(hold_ids)

    # All 12 EDGE_STRESS_MODES covered in both splits when target_n >= 12.
    assert {s.edge_stress_mode for s in ds_a.discovery} == set(EDGE_STRESS_MODES)
    assert {s.edge_stress_mode for s in ds_a.holdout} == set(EDGE_STRESS_MODES)

    # Every accepted scenario passes both critics cleanly.
    for sc in ds_a.discovery + ds_a.holdout:
        assert StructuralCritic.validate(sc) == []
        assert SemanticRealismCritic.validate(sc) == []

    # Intentional traps are caught and logged by the critics.
    sample = ds_a.discovery[0]
    non_monotonic_trap = sample.model_copy(
        update={
            "timeline_events": [
                ScenarioTimelineEvent(timestamp_offset_s=10, event_type="a"),
                ScenarioTimelineEvent(timestamp_offset_s=5, event_type="b"),
            ]
        }
    )
    assert "structural:non_monotonic_timeline_timestamp" in StructuralCritic.validate(
        non_monotonic_trap
    )

    leakage_trap = sample.model_copy(
        update={"split": "holdout", "vertical": DISCOVERY_VERTICALS[0]}
    )
    assert "semantic:vertical_split_leakage" in SemanticRealismCritic.validate(leakage_trap)

    pn_no_phone_trap = sample.model_copy(
        update={
            "has_phone": False,
            "synthetic_phone_10d": None,
            "edge_stress_mode": "pn_failed_pre_send",
        }
    )
    assert "semantic:pn_failed_pre_send_without_phone" in SemanticRealismCritic.validate(
        pn_no_phone_trap
    )


def test_export_dataset_jsonl_writes_sha256_manifest_and_redacts_phones(tmp_path: Path) -> None:
    dataset = generate_simula_dataset(seed=20261214, discovery_n=14, holdout_n=12)
    manifest_path = export_dataset_jsonl(dataset, tmp_path)

    assert manifest_path == tmp_path / "manifest.json"
    disc_path = tmp_path / "discovery.jsonl"
    hold_path = tmp_path / "holdout.jsonl"
    assert disc_path.is_file()
    assert hold_path.is_file()

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["discovery_count"] == 14
    assert manifest["holdout_count"] == 12

    for fname, file_path in (("discovery.jsonl", disc_path), ("holdout.jsonl", hold_path)):
        expected_sha = hashlib.sha256(file_path.read_bytes()).hexdigest()
        assert manifest["files"][fname]["sha256"] == expected_sha
        lines = [json.loads(line) for line in file_path.read_text(encoding="utf-8").splitlines()]
        for row in lines:
            assert row["synthetic_phone_10d"] is None


def test_run_benchmark_reproducible_end_to_end_via_moto_and_meets_safety_latency_poll_targets() -> (
    None
):
    report = run_benchmark(seed=20261214, discovery_n=40, holdout_n=24)

    holdout_by_name = {row["policy_name"]: row for row in report["holdout_comparison"]}
    static_pn = holdout_by_name["StaticMobilePN+Fixed30s"]
    adaptive = holdout_by_name["AdaptiveCodiPolicy"]

    assert adaptive["double_credit_count"] == 0
    assert adaptive["false_mark_paid_count"] == 0
    assert adaptive["invariant_pass_rate"] == 1.0
    assert adaptive["avg_active_polls_per_order"] < static_pn["avg_active_polls_per_order"]
    assert adaptive["dropped_webhook_p95_latency_s"] <= 25.0
    assert adaptive["checkout_completion_rate"] >= static_pn["checkout_completion_rate"]

    targets = report["spec_targets_met"]
    assert targets["zero_double_credits"] is True
    assert targets["zero_false_mark_paid"] is True
    assert targets["invariant_pass_100pct"] is True
    assert targets["avg_polls_strictly_lt_static_30s"] is True
    assert targets["dropped_webhook_p95_le_25s"] is True
    assert targets["completion_ge_static_mobile_pn"] is True
    assert targets["banxico_cap_enforced"] is True
    assert targets["mtu_advisory_non_blocking_verified"] is True
    assert targets["circuit_breaker_verified"] is True
    assert targets["pilot_telemetry_valid"] is True
    assert targets["inventory_hold_roi_verified"] is True
    assert len(targets) == 12
    assert report["inventory_hold_optimization"]["inventory_hold_roi_verified"] is True
    assert report["mtu_advisory_guard"]["mxn_10k_valid_codi"] is True
    assert len(report["break_even_elasticity"]["matrix"]) > 0
    assert report["pilot_telemetry_summary"]["total_events"] == 24


def test_bandit_observation_mode_rolling_circuit_breaker_and_banxico_cap_guard() -> None:
    mobile_ctx = ChannelContext(
        device_surface="mobile_inapp_webview",
        ticket_centavos=45_000,
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="ropa_social",
        previous_pn_failures=0,
    )

    # 1. observation_mode=True routes deterministically to QR while populating shadow_channel.
    obs_bandit = ContextualChannelBandit(observation_mode=True, min_exploration_pulls=2)
    obs_dec = obs_bandit.select_channel(mobile_ctx)
    assert obs_dec.selected_channel == "QR"
    assert obs_dec.observation_mode is True
    assert obs_dec.reason == "observation_mode_deterministic_qr"
    assert obs_dec.shadow_channel == "PN"

    # Passive updates still learn posteriors in observation_mode.
    obs_bandit.update(mobile_ctx, "PN", completed=True, latency_seconds=9.0)
    assert len(obs_bandit.snapshot()) == 1

    # 2. Rolling 50-attempt 25% circuit breaker trips when failure rate > 25% after min_samples.
    cb_bandit = ContextualChannelBandit(
        pn_circuit_breaker_threshold=0.25,
        pn_circuit_breaker_window=50,
        pn_circuit_breaker_min_samples=25,
    )
    # 7 failures out of 25 = 28% (> 25%) -> trips open.
    for idx in range(25):
        cb_bandit.update(mobile_ctx, "PN", completed=(idx >= 7), latency_seconds=10.0)
    assert cb_bandit.is_pn_circuit_open is True
    tripped_dec = cb_bandit.select_channel(mobile_ctx)
    assert tripped_dec.selected_channel == "QR"
    assert tripped_dec.circuit_breaker_open is True
    assert tripped_dec.reason == "pn_circuit_breaker_open"

    # Sliding window recovery: 50 consecutive successes flush failures out of the 50-item deque.
    for _ in range(50):
        cb_bandit.update(mobile_ctx, "PN", completed=True, latency_seconds=8.0)
    assert cb_bandit.is_pn_circuit_open is False

    # Explicit reset also clears circuit breaker.
    for _ in range(25):
        cb_bandit.record_pn_attempt_result(failed=True)
    assert cb_bandit.is_pn_circuit_open is True
    cb_bandit.reset_circuit_breaker()
    assert cb_bandit.is_pn_circuit_open is False

    # 3. Banxico Circular 2/2025 MXN 52,000 cap guard (> 5,200,000 centavos) & CNBV MTU guard.
    cap_bandit = ContextualChannelBandit(high_cap_fallback_rail="SPEI_CLABE")
    assert cap_bandit.codi_cap_centavos == BANXICO_CODI_REGULATORY_CAP_CENTAVOS == 5_200_000
    assert cap_bandit.mtu_advisory_centavos == CNBV_MTU_ADVISORY_CENTAVOS == 1_280_000

    mxn_10k_ctx = mobile_ctx.model_copy(update={"ticket_centavos": 1_000_000})
    dec_10k = cap_bandit.select_channel(mxn_10k_ctx)
    assert dec_10k.selected_channel in {"QR", "PN"}
    assert dec_10k.exceeds_codi_cap is False
    assert dec_10k.exceeds_mtu_advisory is False
    assert dec_10k.fallback_rail is None
    assert dec_10k.advisory_fallback_rail is None

    high_ctx = mobile_ctx.model_copy(update={"ticket_centavos": 5_500_000})
    cap_dec = cap_bandit.select_channel(high_ctx)
    assert cap_dec.exceeds_codi_cap is True
    assert cap_dec.exceeds_mtu_advisory is True
    assert cap_dec.selected_channel == "SPEI_CLABE"
    assert cap_dec.fallback_rail == "SPEI_CLABE"
    assert cap_dec.advisory_fallback_rail == "SPEI_CLABE"
    assert cap_dec.reason == "banxico_codi_cap_circular_2_2025_fallback"

    guard_eval = evaluate_high_cap_guard(seed=20261214, count=12)
    assert guard_eval["banxico_cap_enforced"] is True
    assert guard_eval["min_ticket_mxn"] > 52_000.0

    mtu_eval = evaluate_mtu_advisory_guard(seed=20261214, count=12)
    assert mtu_eval["mtu_advisory_non_blocking_verified"] is True
    assert mtu_eval["mxn_10k_valid_codi"] is True
    assert mtu_eval["hard_cap_false_positive_count"] == 0


def test_ticket_tier_bucketing_mtu_advisory_band_and_adaptive_policy_settings() -> None:
    assert bucket_ticket_tier(35_000) == "low_150_499"
    assert bucket_ticket_tier(150_000) == "mid_500_1999"
    assert bucket_ticket_tier(1_000_000) == "high_2000_12800"
    assert bucket_ticket_tier(1_280_000) == "high_2000_12800"
    assert bucket_ticket_tier(1_280_001) == "mtu_advisory_12801_52000"
    assert bucket_ticket_tier(5_200_000) == "mtu_advisory_12801_52000"
    assert bucket_ticket_tier(5_200_001) == "high_cap_gt_52000"

    assert bucket_ticket_tier(1_500_000, mtu_advisory_centavos=0) == "high_2000_52000"
    assert (
        bucket_ticket_tier(900_000, mtu_advisory_centavos=1_280_000, codi_cap_centavos=1_000_000)
        == "high_2000_52000"
    )
    assert (
        bucket_ticket_tier(1_000_001, mtu_advisory_centavos=1_280_000, codi_cap_centavos=1_000_000)
        == "high_cap_gt_52000"
    )

    # Non-blocking MTU band (MXN 15,000) still issues CoDi QR/PN while setting advisory fields.
    mtu_bandit = ContextualChannelBandit(min_exploration_pulls=1)
    mtu_ctx = ChannelContext(
        device_surface="desktop_browser",
        ticket_centavos=1_500_000,
        has_valid_phone=False,
        order_flow="post_checkout_pending",
        vertical="general",
        previous_pn_failures=0,
    )
    mtu_dec = mtu_bandit.select_channel(mtu_ctx)
    assert mtu_dec.selected_channel == "QR"
    assert mtu_dec.fallback_rail is None
    assert mtu_dec.exceeds_codi_cap is False
    assert mtu_dec.exceeds_mtu_advisory is True
    assert mtu_dec.mtu_advisory_centavos == 1_280_000
    assert mtu_dec.advisory_fallback_rail == "PAYMENT_LINK"

    # Disabling MTU advisory (mtu_advisory_centavos=0) clears advisory flags.
    disabled_bandit = ContextualChannelBandit(mtu_advisory_centavos=0)
    disabled_dec = disabled_bandit.select_channel(mtu_ctx)
    assert disabled_dec.exceeds_mtu_advisory is False
    assert disabled_dec.mtu_advisory_centavos is None
    assert disabled_dec.advisory_fallback_rail is None

    # Independent thresholds: codi_cap_centavos < mtu_advisory_centavos is accepted without error.
    inverted_bandit = ContextualChannelBandit(
        codi_cap_centavos=900_000,
        mtu_advisory_centavos=1_280_000,
    )
    inv_dec = inverted_bandit.select_channel(mtu_ctx.model_copy(update={"ticket_centavos": 1_000_000}))
    assert inv_dec.exceeds_codi_cap is True
    assert inv_dec.exceeds_mtu_advisory is False
    assert inv_dec.selected_channel == "PAYMENT_LINK"

    # AdaptiveCodiPolicy.from_settings and .with_settings preserve learned posteriors and breaker state.
    base_settings = Settings(codi_cap_centavos=5_200_000, mtu_advisory_centavos=1_280_000)
    policy = AdaptiveCodiPolicy.from_settings(base_settings, bandit_kwargs={"min_exploration_pulls": 1})
    learn_ctx = mtu_ctx.model_copy(update={"device_surface": "mobile_browser", "has_valid_phone": True})
    policy.record_outcome(learn_ctx, "QR", completed=True, latency_seconds=10.0)
    for _ in range(25):
        policy.record_pn_attempt_result(failed=True)
    assert policy.is_pn_circuit_open is True
    snap_before = policy.bandit.snapshot()

    custom_settings = base_settings.model_copy(
        update={
            "codi_cap_centavos": 3_000_000,
            "mtu_advisory_centavos": 2_000_000,
            "enable_payment_link_fallback": False,
        }
    )
    rebound = policy.with_settings(custom_settings)
    assert rebound.bandit.codi_cap_centavos == 3_000_000
    assert rebound.bandit.mtu_advisory_centavos == 2_000_000
    assert rebound.bandit.high_cap_fallback_rail == "SPEI_CLABE"
    assert rebound.bandit.snapshot() == snap_before
    assert rebound.is_pn_circuit_open is True

    # Live mutable state sharing between rebound and original policy (Gate 2 regression lock):
    # 1. reset_circuit_breaker on rebound clears original policy's breaker state.
    rebound.reset_circuit_breaker()
    assert policy.is_pn_circuit_open is False
    assert rebound.is_pn_circuit_open is False

    # 2. record_outcome & record_pn_attempt_result on rebound propagate live to original policy.
    pn_ctx = learn_ctx.model_copy(update={"ticket_centavos": 2_500_000})
    rebound.record_outcome(pn_ctx, "PN", completed=False, latency_seconds=0.0)
    assert policy.bandit.snapshot() == rebound.bandit.snapshot()
    assert any(arms["PN"]["pulls"] == 1.0 for arms in policy.bandit.snapshot().values())

    for _ in range(25):
        rebound.record_pn_attempt_result(failed=True)
    assert rebound.is_pn_circuit_open is True
    assert policy.is_pn_circuit_open is True

    # 3. freeze() / unfreeze() propagate bidirectionally across policy and rebound.
    policy.freeze()
    assert policy.is_frozen is True
    assert rebound.is_frozen is True
    snap_while_frozen = policy.bandit.snapshot()
    rebound.record_outcome(pn_ctx, "PN", completed=True, latency_seconds=5.0)
    assert policy.bandit.snapshot() == snap_while_frozen

    rebound.unfreeze()
    assert rebound.is_frozen is False
    assert policy.is_frozen is False


def test_break_even_conversion_drop_d_star_and_8_block_pilot_telemetry() -> None:
    # Known exact DR values: ticket=886, M=0.40, PSP=34.01 (3.5% * 886 + 3), CoDi var=1.44
    d_star = compute_break_even_conversion_drop(
        ticket_mxn=886.0,
        gross_margin=0.40,
        psp_fee_mxn=34.01,
        codi_var_cost_mxn=1.44,
    )
    expected = (34.01 - 1.44) / (886.0 * 0.40 - 1.44)
    assert abs(d_star - expected) < 1e-9

    # Guard against non-positive denominator (including IEEE-754 boundary 3.6 * 0.4 - 1.44),
    # non-positive ticket/margin, bool, and NaN.
    with pytest.raises(ValueError):
        compute_break_even_conversion_drop(3.6, 0.4, 15.0, 1.44)
    with pytest.raises(ValueError):
        compute_break_even_conversion_drop(ticket_mxn=3.0, gross_margin=0.40, psp_fee_mxn=5.0)
    with pytest.raises(ValueError):
        compute_break_even_conversion_drop(ticket_mxn=0.0, gross_margin=0.40, psp_fee_mxn=5.0)
    with pytest.raises(ValueError):
        compute_break_even_conversion_drop(ticket_mxn=500.0, gross_margin=0.0, psp_fee_mxn=5.0)
    with pytest.raises(ValueError):
        compute_break_even_conversion_drop(
            ticket_mxn=float("nan"), gross_margin=0.40, psp_fee_mxn=5.0
        )

    # Empty aggregation includes mtu_advisory_count/rate.
    empty_agg = aggregate_pilot_telemetry([])
    assert empty_agg["mtu_advisory_count"] == 0
    assert empty_agg["mtu_advisory_rate"] == 0.0

    # Valid 8-block PilotTelemetryEvent aggregation (with legacy exceeds_8000_cap shim & V3 fields).
    events = [
        PilotTelemetryEvent(
            surface=SurfaceClassification(surface_class="mobile_inapp_webview", os_family="ios"),
            eligibility=OrderEligibility(
                phone_valid_mx10=True,
                amount_mxn=450.0,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=False,
            ),
            issuance=PeyIssuanceTelemetry(
                channel_selected="QR", pey_http_status=201, issue_latency_ms=110
            ),
            settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=14.0),
            webhook_reliability=WebhookReliabilityTelemetry(
                webhook_arrived=True, webhook_delay_sec=2.1, recovered_by_poll=False
            ),
            terminal_outcome=TerminalOutcomeTelemetry(terminal_state="PAID_EXACT"),
            thank_you_dropoff=ThankYouDropoffTelemetry(clicked_external_session=False),
            control_conversion=ControlConversionTelemetry(
                ab_conversion_delta=0.02, break_even_d_star=d_star
            ),
        ),
        PilotTelemetryEvent(
            surface=SurfaceClassification(surface_class="desktop_browser", os_family="desktop"),
            eligibility=OrderEligibility(
                phone_valid_mx10=False,
                amount_mxn=15000.0,
                exceeds_codi_cap=False,
                exceeds_mtu_advisory=True,
            ),
            issuance=PeyIssuanceTelemetry(
                channel_selected="QR", pey_http_status=201, issue_latency_ms=125
            ),
            settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=20.0),
            webhook_reliability=WebhookReliabilityTelemetry(
                webhook_arrived=True, webhook_delay_sec=1.2, recovered_by_poll=False
            ),
            terminal_outcome=TerminalOutcomeTelemetry(terminal_state="PAID_EXACT"),
        ),
        PilotTelemetryEvent(
            surface=SurfaceClassification(surface_class="desktop_browser", os_family="desktop"),
            eligibility=OrderEligibility.model_validate(
                {
                    "phone_valid_mx10": False,
                    "amount_mxn": 55000.0,
                    "exceeds_8000_cap": True,
                    "exceeds_mtu_advisory": True,
                }
            ),
            issuance=PeyIssuanceTelemetry(
                channel_selected="PAYMENT_LINK", pey_http_status=201, issue_latency_ms=140
            ),
            settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=28.0),
            webhook_reliability=WebhookReliabilityTelemetry(
                webhook_arrived=False, webhook_delay_sec=None, recovered_by_poll=True
            ),
            terminal_outcome=TerminalOutcomeTelemetry(terminal_state="PAID_EXACT"),
        ),
    ]
    agg = aggregate_pilot_telemetry(events)
    assert agg["total_events"] == 3
    assert agg["settled_count"] == 3
    assert agg["webhook_reliability_rate"] == round(2 / 3, 4)
    assert agg["cap_exceedance_count"] == 1
    assert agg["mtu_advisory_count"] == 2
    assert agg["mtu_advisory_rate"] == round(2 / 3, 4)
    assert agg["settlement_latency_by_channel"]["QR"]["p50_sec"] == 17.0
    assert agg["settlement_latency_by_channel"]["PAYMENT_LINK"]["p95_sec"] == 28.0

    # Reject raw phone keys and 10-digit phone numbers in PilotTelemetryEvent.
    with pytest.raises(ValidationError):
        PilotTelemetryEvent.model_validate(
            {
                "surface": {"surface_class": "mobile_browser", "os_family": "android"},
                "eligibility": {"phone_valid_mx10": True, "amount_mxn": 350.0, "exceeds_8000_cap": False},
                "issuance": {
                    "channel_selected": "PN",
                    "pey_http_status": 422,
                    "pey_error_code": "5512345678",
                    "issue_latency_ms": 95,
                },
                "settlement_timing": {"t_paid_minus_t_issued_sec": None},
                "webhook_reliability": {"webhook_arrived": False, "recovered_by_poll": False},
                "terminal_outcome": {"terminal_state": "EXPIRED_UNPAID"},
            }
        )


def test_contextual_channel_bandit_v3_d_star_high_ticket_breaker_3arm_eb_and_tiebreak() -> None:
    bandit = ContextualChannelBandit(
        kappa=0.55,
        min_exploration_pulls=2,
        enable_payment_link_arm=True,
    )

    # 1. compute_context_d_star clamps denom <= 1e-6 to 0.0 and computes exact positive d*.
    zero_denom_ctx = ChannelContext(
        device_surface="mobile_browser",
        ticket_centavos=360,  # 3.60 * 0.40 - 1.44 == 0
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="general",
    )
    neg_denom_ctx = zero_denom_ctx.model_copy(update={"ticket_centavos": 300})
    assert bandit.compute_context_d_star(zero_denom_ctx) == 0.0
    assert bandit.compute_context_d_star(neg_denom_ctx) == 0.0

    low_ctx = zero_denom_ctx.model_copy(update={"ticket_centavos": 35_000})
    expected_low_d_star = (8.12 - 1.44) / (350.0 * 0.40 - 1.44)
    assert abs(bandit.compute_context_d_star(low_ctx) - expected_low_d_star) < 1e-9
    assert bandit.effective_kappa(low_ctx) == 0.55

    high_ctx = zero_denom_ctx.model_copy(update={"ticket_centavos": 1_000_000})
    assert bandit.compute_context_d_star(high_ctx) < 0.005
    assert bandit.effective_kappa(high_ctx) == round(0.55 * 0.25, 6)

    # 2. effective_min_exploration_pulls gates 0 on _parent_total_pulls >= 2 or _frozen.
    assert bandit.effective_min_exploration_pulls(low_ctx) == 2
    assert bandit.effective_min_exploration_pulls(high_ctx) == 1  # cold discovery < 2 parent pulls
    bandit.update(low_ctx, "QR", completed=True, latency_seconds=12.0)
    bandit.update(low_ctx, "QR", completed=True, latency_seconds=12.0)
    bandit.update(low_ctx, "QR", completed=True, latency_seconds=12.0)  # gamma=0.98 -> 2.94 >= 2.0
    assert bandit.effective_min_exploration_pulls(high_ctx) == 0

    cold_frozen_bandit = ContextualChannelBandit(
        min_exploration_pulls=2,
        enable_payment_link_arm=True,
    )
    cold_frozen_bandit.freeze()
    assert cold_frozen_bandit.effective_min_exploration_pulls(high_ctx) == 0
    # Deterministic _TIE_ORDER (QR > PN > PAYMENT_LINK) when frozen with equal priors.
    assert cold_frozen_bandit.select_channel(low_ctx).selected_channel == "QR"

    # 3. Cold-bucket EB pooling transfers parent rates instead of blind ties.
    eb_bandit = ContextualChannelBandit(min_exploration_pulls=0, enable_payment_link_arm=True)
    parent_ctx = ChannelContext(
        device_surface="mobile_browser",
        ticket_centavos=35_000,
        has_valid_phone=False,
        order_flow="post_checkout_pending",
        vertical="general",
    )
    for _ in range(6):
        eb_bandit.update(parent_ctx, "PAYMENT_LINK", completed=True, latency_seconds=10.0)
        eb_bandit.update(parent_ctx, "QR", completed=False, latency_seconds=300.0)
    eb_bandit.freeze()
    cold_high_ctx = parent_ctx.model_copy(update={"ticket_centavos": 500_000})
    eb_dec = eb_bandit.select_channel(cold_high_ctx)
    assert eb_dec.selected_channel == "PAYMENT_LINK"
    assert eb_dec.ucb_scores["PAYMENT_LINK"] > eb_dec.ucb_scores["QR"]

    # 4. Two-tier rolling PN circuit breaker: high-ticket trips earlier (>12% / 25, min 10) than global (>25% / 50, min 25).
    cb_bandit = ContextualChannelBandit(
        enable_payment_link_arm=True,
        min_exploration_pulls=0,
    )
    for idx in range(10):
        cb_bandit.update(high_ctx, "PN", completed=(idx >= 2), latency_seconds=10.0)
    assert cb_bandit.is_high_ticket_pn_circuit_open is True
    assert cb_bandit.is_pn_circuit_open is False

    ht_cb_dec = cb_bandit.select_channel(high_ctx)
    assert ht_cb_dec.circuit_breaker_open is True
    assert ht_cb_dec.reason == "pn_high_ticket_circuit_breaker_open"
    assert ht_cb_dec.selected_channel in {"QR", "PAYMENT_LINK"}
    # Low-ticket context is NOT blocked by high-ticket-only breaker.
    assert cb_bandit.select_channel(low_ctx).circuit_breaker_open is False

    cb_bandit.reset_circuit_breaker()
    assert cb_bandit.is_high_ticket_pn_circuit_open is False
    assert cb_bandit.is_pn_circuit_open is False

    # 5. 2-arm -> 3-arm with_settings live sharing without KeyError("PAYMENT_LINK").
    policy_2arm = AdaptiveCodiPolicy.from_settings(
        Settings(enable_3arm_routing=False),
        bandit_kwargs={"min_exploration_pulls": 1},
    )
    policy_2arm.record_outcome(low_ctx, "QR", completed=True, latency_seconds=15.0)
    policy_3arm = policy_2arm.with_settings(Settings(enable_3arm_routing=True))
    assert policy_3arm.bandit.enable_payment_link_arm is True
    dec_3arm = policy_3arm.select_channel(low_ctx)
    assert dec_3arm.selected_channel in {"QR", "PN", "PAYMENT_LINK"}
    policy_3arm.record_outcome(low_ctx, "PAYMENT_LINK", completed=True, latency_seconds=12.0)
    assert "PAYMENT_LINK" in policy_3arm.bandit.snapshot()[next(iter(policy_3arm.bandit.snapshot()))]


def test_hazard_aware_poll_scheduler_high_ticket_and_plan_coalesced_batches() -> None:
    scheduler = HazardAwarePollScheduler()

    # Sub-200_000 ticket preserves exact 22/18/15/30/60/120 cadence.
    assert scheduler.next_poll_delay_seconds(22, 1, "QR", 199_999) == 15
    assert scheduler.next_poll_delay_seconds(301, 9, "QR", 199_999) == 120

    # High-ticket (>= 200_000) preserves sub-grace (22s/18s) and tightens active/late intervals (10s/60s).
    assert scheduler.next_poll_delay_seconds(0, 0, "QR", 200_000) == 22
    assert scheduler.next_poll_delay_seconds(0, 0, "PN", 200_000) == 18
    assert scheduler.next_poll_delay_seconds(22, 1, "QR", 250_000) == 10
    assert scheduler.next_poll_delay_seconds(105, 5, "QR", 250_000) == 30
    assert scheduler.next_poll_delay_seconds(150, 6, "QR", 250_000) == 60
    assert scheduler.next_poll_delay_seconds(301, 9, "QR", 250_000) == 60

    # Pure plan_coalesced_batches strict early-poll invariant.
    now_epoch = 1_700_000_000
    att_due_qr = make_attempt(
        attempt_id="a1",
        shop_domain="shop1.myshopify.com",
        channel=Channel.QR,
        status=AttemptStatus.AWAITING_PAYMENT,
    ).model_copy(update={"next_poll_at_epoch": now_epoch - 1})
    att_win_pn = make_attempt(
        attempt_id="a2",
        shop_domain="shop1.myshopify.com",
        channel=Channel.PN,
        status=AttemptStatus.OUTCOME_UNKNOWN,
    ).model_copy(update={"next_poll_at_epoch": now_epoch + 10})
    att_pl_due = make_attempt(
        attempt_id="a3",
        shop_domain="shop1.myshopify.com",
        channel=Channel.PAYMENT_LINK,
        status=AttemptStatus.AWAITING_PAYMENT,
    ).model_copy(update={"next_poll_at_epoch": now_epoch})
    att_pl_future = make_attempt(
        attempt_id="a4",
        shop_domain="shop1.myshopify.com",
        channel=Channel.PAYMENT_LINK,
        status=AttemptStatus.AWAITING_PAYMENT,
    ).model_copy(update={"next_poll_at_epoch": now_epoch + 5})
    att_zero_due_1 = make_attempt(
        attempt_id="a5",
        shop_domain="shop2.myshopify.com",
        channel=Channel.QR,
        status=AttemptStatus.AWAITING_PAYMENT,
    ).model_copy(update={"next_poll_at_epoch": now_epoch + 3})
    att_zero_due_2 = make_attempt(
        attempt_id="a6",
        shop_domain="shop2.myshopify.com",
        channel=Channel.PN,
        status=AttemptStatus.AWAITING_PAYMENT,
    ).model_copy(update={"next_poll_at_epoch": now_epoch + 7})
    att_singleton_future = make_attempt(
        attempt_id="a7",
        shop_domain="shop3.myshopify.com",
        channel=Channel.QR,
        status=AttemptStatus.AWAITING_PAYMENT,
    ).model_copy(update={"next_poll_at_epoch": now_epoch + 2})

    plan = plan_coalesced_batches(
        [
            att_due_qr,
            att_win_pn,
            att_pl_due,
            att_pl_future,
            att_zero_due_1,
            att_zero_due_2,
            att_singleton_future,
        ],
        bank_account_resolver=lambda s: f"bank_{s}",
        now_epoch=now_epoch,
        window_seconds=15,
        min_batch_size=2,
    )
    assert len(plan.bulk_batches) == 1
    assert plan.bulk_batches[0].shop_domain == "shop1.myshopify.com"
    assert [a.attempt_id for a in plan.bulk_batches[0].attempts] == ["a1", "a2"]
    assert [a.attempt_id for a in plan.individual_attempts] == ["a3"]


def test_inventory_hold_scenarios_determinism_and_roi() -> None:
    sc_a = generate_inventory_hold_scenarios(seed=20261214, count=60)
    sc_b = generate_inventory_hold_scenarios(seed=20261214, count=60)
    assert [s.model_dump() for s in sc_a] == [s.model_dump() for s in sc_b]
    assert len(sc_a) == 60

    iho = evaluate_inventory_hold_optimization(seed=20261214, count=60)
    assert iho["sku_minutes_unlocked_pct"] >= 35.0
    assert iho["premature_cancellation_rate"] <= 0.05
    assert iho["restocked_orders_count"] > 0
    assert iho["inventory_hold_roi_verified"] is True


def test_sensitivity_tco_d_star_and_cli_zero_dollar(capsys: pytest.CaptureFixture[str]) -> None:
    tco = compute_tco_sensitivity_surface()
    cells = {(c["orders_per_store_month"], c["store_count"]): c for c in tco["comparison_cells"]}

    c_100_50 = cells[(100, 50)]
    assert isinstance(c_100_50["v1_aws_mxn"], Decimal)
    assert isinstance(c_100_50["v2_aws_per_store_mxn"], Decimal)
    assert isinstance(c_100_50["v3_vs_v2_tco_savings_per_store_mxn"], Decimal)
    assert c_100_50["v1_aws_mxn"] == Decimal("34.02")
    assert c_100_50["v2_aws_per_store_mxn"] == Decimal("0.63")
    assert c_100_50["v3_vs_v2_tco_savings_per_store_mxn"] > Decimal("0")

    c_1000_50 = cells[(1_000, 50)]
    assert c_1000_50["v2_aws_per_store_mxn"] == Decimal("1.25")

    d_star_surf = compute_d_star_sensitivity_surface()
    assert len(d_star_surf["comparators"]) == 7

    edge_surf = compute_d_star_sensitivity_surface(
        tickets_mxn=(3, 1_000, 25_000, 60_000),
        gross_margins=(Decimal("0.40"),),
        comparators=(
            ("cheap_psp", "Cheap PSP (MXN 1.00)", lambda _t: Decimal("1.00")),
            ("conekta_spei_promo", "Conekta SPEI Promo", lambda _t: Decimal("8.12")),
        ),
    )
    by_key = {
        (row["ticket_mxn"], row["comparator_id"]): row
        for row in edge_surf["rows"]
    }
    assert by_key[(Decimal("3.00"), "conekta_spei_promo")]["d_star"] is None
    assert by_key[(Decimal("3.00"), "conekta_spei_promo")]["d_star_pct"] is None
    assert by_key[(Decimal("3.00"), "conekta_spei_promo")]["regulatory_tier"] == "within_mtu"

    cheap_row = by_key[(Decimal("1000.00"), "cheap_psp")]
    assert cheap_row["d_star"] < Decimal("0")
    assert cheap_row["codi_fee_disadvantage"] is True

    assert by_key[(Decimal("25000.00"), "conekta_spei_promo")]["regulatory_tier"] == "mtu_advisory"
    assert by_key[(Decimal("60000.00"), "conekta_spei_promo")]["regulatory_tier"] == "above_codi_cap"

    for surface in ("d_star", "tco"):
        exit_code = sensitivity_main(["--seed", "20261214", "--format", "json", "--surface", surface])
        assert exit_code == 0
        out = capsys.readouterr().out
        assert "$" not in out
        parsed = json.loads(out)
        assert surface in parsed


def test_sensitivity_burst_and_pn_stress_lightweight_subsets() -> None:
    burst = run_burst_concurrency_sweep(
        seed=20261214,
        dropped_webhook_rates=(0.12,),
        burst_sizes=(1, 10),
    )
    by_size = {c["burst_size"]: c for c in burst["cells"]}
    assert by_size[1]["api_calls_saved"] == 0
    assert by_size[1]["zero_double_credits"] is True
    assert by_size[10]["api_calls_saved"] > 0
    assert by_size[10]["zero_double_credits"] is True

    zero_drop_burst = run_burst_concurrency_sweep(
        seed=20261214,
        dropped_webhook_rates=(0.0,),
        burst_sizes=(5,),
    )
    zero_cell = zero_drop_burst["cells"][0]
    assert zero_cell["dropped_webhook_count"] == 0
    assert zero_cell["v2_p50_latency_s"] is None
    assert zero_cell["v2_p95_latency_s"] is None
    assert zero_cell["v3_p50_latency_s"] is None
    assert zero_cell["v3_p95_latency_s"] is None

    pn_stress = run_pn_failure_stress_sweep(
        seed=20261214,
        pn_failure_rates=(0.05, 0.60),
        orders_per_level=100,
    )
    rows_by_key = {(r["pn_failure_rate"], r["policy"]): r for r in pn_stress["rows"]}
    adap_low = rows_by_key[(Decimal("0.05"), "AdaptiveCodiPolicyV3")]
    adap_high = rows_by_key[(Decimal("0.60"), "AdaptiveCodiPolicyV3")]
    assert isinstance(adap_high["net_gross_profit_mxn"], Decimal)
    assert isinstance(adap_high["profit_preserved_vs_static_pn_mxn"], Decimal)
    assert isinstance(adap_high["profit_preserved_vs_always_qr_mxn"], Decimal)
    assert adap_low["breaker_tripped"] is False
    assert adap_high["breaker_tripped"] is True
