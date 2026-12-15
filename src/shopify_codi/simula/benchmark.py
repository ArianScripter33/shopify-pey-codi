"""CLI benchmark comparing AlwaysQR, StaticMobilePN, and AdaptiveCodiPolicy on Simula splits."""

from __future__ import annotations

import argparse
import json
import math
from dataclasses import asdict
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from shopify_codi.domain.policy_interface import ChannelContext
from shopify_codi.domain.telemetry import aggregate_pilot_telemetry
from shopify_codi.optimizer.channel_bandit import ContextualChannelBandit
from shopify_codi.optimizer.policy import (
    AdaptiveCodiPolicy,
    AlwaysQRPolicy,
    StaticMobilePNPolicy,
)
from shopify_codi.optimizer.poll_scheduler import HazardAwarePollScheduler
from shopify_codi.simula.generator import (
    export_dataset_jsonl,
    generate_high_cap_scenarios,
    generate_inventory_hold_scenarios,
    generate_mtu_advisory_scenarios,
    generate_simula_dataset,
)
from shopify_codi.simula.simulator import PolicyBenchmarkMetrics, run_policy_suite
from shopify_codi.simula.taxonomy import DISCOVERY_VERTICALS, HOLDOUT_VERTICALS

CODI_VAR_COST_MXN = 1.44
_REFERENCE_TICKETS_MXN: tuple[tuple[str, float], ...] = (
    ("low_350", 350.0),
    ("banxico_mean_886", 886.0),
    ("high_2500", 2500.0),
)
_REFERENCE_MARGINS: tuple[float, ...] = (0.30, 0.40, 0.50)
_PSP_COMPARATORS: tuple[tuple[str, str, Any], ...] = (
    (
        "shopify_payments_basic",
        "Shopify Payments Basic (3.5% + MXN 3.00)",
        lambda t: 0.035 * t + 3.00,
    ),
    (
        "conekta_spei_promo_direct",
        "Conekta SPEI Promo Direct (MXN 8.12)",
        lambda _t: 8.12,
    ),
    (
        "conekta_spei_promo_plus_2pct_basic",
        "Conekta SPEI Promo + 2% Basic",
        lambda t: 8.12 + 0.02 * t,
    ),
    (
        "openpay_spei",
        "Openpay SPEI (MXN 9.28)",
        lambda _t: 9.28,
    ),
)


def compute_break_even_conversion_drop(
    ticket_mxn: float,
    gross_margin: float,
    psp_fee_mxn: float,
    codi_var_cost_mxn: float = CODI_VAR_COST_MXN,
) -> float:
    """Compute DR Section 3 break-even relative conversion drop threshold d*."""
    if any(
        isinstance(v, bool)
        for v in (ticket_mxn, gross_margin, psp_fee_mxn, codi_var_cost_mxn)
    ):
        raise ValueError("Inputs to compute_break_even_conversion_drop must not be booleans")
    if not all(
        math.isfinite(v)
        for v in (ticket_mxn, gross_margin, psp_fee_mxn, codi_var_cost_mxn)
    ):
        raise ValueError("All inputs to compute_break_even_conversion_drop must be finite")
    try:
        ticket_dec = Decimal(str(ticket_mxn))
        margin_dec = Decimal(str(gross_margin))
        psp_dec = Decimal(str(psp_fee_mxn))
        cost_dec = Decimal(str(codi_var_cost_mxn))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("Invalid numeric input for compute_break_even_conversion_drop") from exc

    denominator_dec = (ticket_dec * margin_dec) - cost_dec
    if ticket_dec <= 0 or margin_dec <= 0 or denominator_dec <= Decimal("1e-9"):
        raise ValueError(
            "ticket_mxn > 0, gross_margin > 0, and "
            "(ticket_mxn * gross_margin - codi_var_cost_mxn) > 1e-9 are required"
        )
    result = (psp_dec - cost_dec) / denominator_dec
    return float(result)


def compute_break_even_matrix(holdout_mean_ticket_mxn: float) -> dict[str, Any]:
    """Compute d* break-even elasticity matrix across tickets, margins, and PSP comparators."""
    tickets: list[tuple[str, float]] = list(_REFERENCE_TICKETS_MXN)
    tickets.append(("holdout_mean", round(holdout_mean_ticket_mxn, 2)))

    rows: list[dict[str, Any]] = []
    for ticket_label, ticket_mxn in tickets:
        for margin in _REFERENCE_MARGINS:
            for comp_id, comp_label, fee_fn in _PSP_COMPARATORS:
                psp_fee_mxn = round(float(fee_fn(ticket_mxn)), 4)
                d_star = compute_break_even_conversion_drop(
                    ticket_mxn=ticket_mxn,
                    gross_margin=margin,
                    psp_fee_mxn=psp_fee_mxn,
                    codi_var_cost_mxn=CODI_VAR_COST_MXN,
                )
                rows.append(
                    {
                        "ticket_label": ticket_label,
                        "ticket_mxn": round(ticket_mxn, 2),
                        "gross_margin": margin,
                        "comparator_id": comp_id,
                        "comparator_label": comp_label,
                        "psp_fee_mxn": round(psp_fee_mxn, 2),
                        "net_fee_savings_mxn": round(psp_fee_mxn - CODI_VAR_COST_MXN, 2),
                        "d_star": round(d_star, 6),
                        "d_star_pct": round(d_star * 100.0, 2),
                    }
                )

    return {
        "codi_var_cost_mxn": CODI_VAR_COST_MXN,
        "margins": list(_REFERENCE_MARGINS),
        "reference_tickets_mxn": [round(t, 2) for _, t in tickets],
        "comparators": [{"id": cid, "label": clabel} for cid, clabel, _ in _PSP_COMPARATORS],
        "matrix": rows,
    }


def evaluate_high_cap_guard(
    *,
    seed: int = 20261214,
    count: int = 12,
    adaptive_policy: AdaptiveCodiPolicy | None = None,
) -> dict[str, Any]:
    """Compare cap-aware AdaptiveCodiPolicy against unguarded baselines on orders > MXN 52,000."""
    scenarios = generate_high_cap_scenarios(seed=seed, count=count)
    adap = adaptive_policy or AdaptiveCodiPolicy()
    policies = (
        AlwaysQRPolicy(),
        StaticMobilePNPolicy(),
        adap,
    )

    policy_summary: dict[str, dict[str, Any]] = {}
    for pol in policies:
        unguarded_codi_attempts = 0
        cap_flagged_count = 0
        fallback_routed_count = 0
        for sc in scenarios:
            ctx = ChannelContext(
                device_surface=sc.device_surface,
                ticket_centavos=sc.expected_amount_centavos,
                has_valid_phone=sc.has_phone,
                order_flow=sc.order_flow,
                vertical=sc.vertical,
                previous_pn_failures=0,
            )
            decision = pol.select_channel(ctx)
            if decision.selected_channel in {"QR", "PN"}:
                unguarded_codi_attempts += 1
            if decision.exceeds_codi_cap:
                cap_flagged_count += 1
            if decision.exceeds_codi_cap and decision.selected_channel in {
                "PAYMENT_LINK",
                "SPEI_CLABE",
            }:
                fallback_routed_count += 1

        policy_summary[pol.name] = {
            "total_scenarios": len(scenarios),
            "unguarded_codi_attempts": unguarded_codi_attempts,
            "cap_flagged_count": cap_flagged_count,
            "fallback_routed_count": fallback_routed_count,
            "fallback_rate": round(fallback_routed_count / len(scenarios), 4),
        }

    adap_stats = policy_summary[adap.name]
    qr_stats = policy_summary["AlwaysQR+Fixed60s"]
    banxico_cap_enforced = (
        adap_stats["unguarded_codi_attempts"] == 0
        and adap_stats["cap_flagged_count"] == len(scenarios)
        and adap_stats["fallback_rate"] == 1.0
        and qr_stats["unguarded_codi_attempts"] == len(scenarios)
    )
    return {
        "scenario_count": len(scenarios),
        "min_ticket_mxn": round(min(s.expected_amount_centavos for s in scenarios) / 100.0, 2),
        "max_ticket_mxn": round(max(s.expected_amount_centavos for s in scenarios) / 100.0, 2),
        "policies": policy_summary,
        "banxico_cap_enforced": banxico_cap_enforced,
    }


def evaluate_mtu_advisory_guard(
    *,
    seed: int = 20261214,
    count: int = 12,
    adaptive_policy: AdaptiveCodiPolicy | None = None,
) -> dict[str, Any]:
    """Verify MXN 10,000 passes cleanly and MXN 12,801-52,000 CNBV MTU advisory is non-blocking."""
    adap = adaptive_policy or AdaptiveCodiPolicy()
    mxn_10k_ctx = ChannelContext(
        device_surface="mobile_inapp_webview",
        ticket_centavos=1_000_000,
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="electronica_refacciones",
        previous_pn_failures=0,
    )
    mxn_10k_decision = adap.select_channel(mxn_10k_ctx)
    mxn_10k_valid_codi = (
        mxn_10k_decision.selected_channel in {"QR", "PN"}
        and mxn_10k_decision.exceeds_codi_cap is False
        and mxn_10k_decision.exceeds_mtu_advisory is False
        and mxn_10k_decision.fallback_rail is None
        and mxn_10k_decision.advisory_fallback_rail is None
    )

    scenarios = generate_mtu_advisory_scenarios(seed=seed, count=count)
    codi_allowed_count = 0
    mtu_advisory_flagged_count = 0
    hard_cap_false_positive_count = 0
    advisory_rail_populated_count = 0

    for sc in scenarios:
        ctx = ChannelContext(
            device_surface=sc.device_surface,
            ticket_centavos=sc.expected_amount_centavos,
            has_valid_phone=sc.has_phone,
            order_flow=sc.order_flow,
            vertical=sc.vertical,
            previous_pn_failures=0,
        )
        decision = adap.select_channel(ctx)
        if decision.selected_channel in {"QR", "PN"} and decision.fallback_rail is None:
            codi_allowed_count += 1
        if decision.exceeds_mtu_advisory:
            mtu_advisory_flagged_count += 1
        if decision.exceeds_codi_cap:
            hard_cap_false_positive_count += 1
        if decision.advisory_fallback_rail in {"PAYMENT_LINK", "SPEI_CLABE"}:
            advisory_rail_populated_count += 1

    mtu_advisory_non_blocking_verified = (
        mxn_10k_valid_codi
        and codi_allowed_count == len(scenarios)
        and mtu_advisory_flagged_count == len(scenarios)
        and hard_cap_false_positive_count == 0
        and advisory_rail_populated_count == len(scenarios)
    )
    return {
        "scenario_count": len(scenarios),
        "min_ticket_mxn": round(min(s.expected_amount_centavos for s in scenarios) / 100.0, 2),
        "max_ticket_mxn": round(max(s.expected_amount_centavos for s in scenarios) / 100.0, 2),
        "mxn_10k_valid_codi": mxn_10k_valid_codi,
        "codi_allowed_count": codi_allowed_count,
        "mtu_advisory_flagged_count": mtu_advisory_flagged_count,
        "hard_cap_false_positive_count": hard_cap_false_positive_count,
        "advisory_rail_populated_count": advisory_rail_populated_count,
        "mtu_advisory_non_blocking_verified": mtu_advisory_non_blocking_verified,
    }


def evaluate_bandit_safety_guards() -> dict[str, Any]:
    """Verify observation_mode and rolling 25%/50-window PN circuit breaker."""
    mobile_ctx = ChannelContext(
        device_surface="mobile_inapp_webview",
        ticket_centavos=50_000,
        has_valid_phone=True,
        order_flow="post_checkout_pending",
        vertical="ropa_social",
        previous_pn_failures=0,
    )

    obs_bandit = ContextualChannelBandit(observation_mode=True)
    obs_decision = obs_bandit.select_channel(mobile_ctx)
    observation_mode_verified = (
        obs_decision.selected_channel == "QR"
        and obs_decision.observation_mode is True
        and obs_decision.reason == "observation_mode_deterministic_qr"
        and obs_decision.shadow_channel in {"QR", "PN"}
    )

    cb_bandit = ContextualChannelBandit(
        pn_circuit_breaker_threshold=0.25,
        pn_circuit_breaker_window=50,
        pn_circuit_breaker_min_samples=25,
    )
    for idx in range(25):
        cb_bandit.update(
            mobile_ctx,
            "PN",
            completed=(idx >= 10),
            latency_seconds=12.0 if idx >= 10 else 360.0,
        )
    cb_open = cb_bandit.is_pn_circuit_open
    cb_decision = cb_bandit.select_channel(mobile_ctx)
    tripped_ok = (
        cb_open
        and cb_decision.selected_channel == "QR"
        and cb_decision.circuit_breaker_open is True
        and cb_decision.reason == "pn_circuit_breaker_open"
    )
    cb_bandit.reset_circuit_breaker()
    reset_ok = not cb_bandit.is_pn_circuit_open

    return {
        "observation_mode_verified": observation_mode_verified,
        "circuit_breaker_tripped_at_40pct": tripped_ok,
        "circuit_breaker_reset_ok": reset_ok,
        "circuit_breaker_verified": bool(observation_mode_verified and tripped_ok and reset_ok),
    }


def evaluate_inventory_hold_optimization(
    *,
    seed: int = 20261214,
    count: int = 60,
) -> dict[str, Any]:
    """Compare Fixed 900s Hold TTL vs V3 Surface-Aware Adaptive Hold TTL on heavy-tail QR cohort."""
    scenarios = generate_inventory_hold_scenarios(seed=seed, count=count)
    fixed_policy = AlwaysQRPolicy(default_qr_expiration_seconds=900)
    adaptive_policy = AdaptiveCodiPolicy()

    fixed_metrics = run_policy_suite(
        scenarios=scenarios,
        policy=fixed_policy,
        policy_name="Fixed900sHold",
        split_name="inventory_hold_fixed",
        learn_from_outcomes=False,
        adaptive_hold_ttl_enabled=False,
    )
    adaptive_metrics = run_policy_suite(
        scenarios=scenarios,
        policy=adaptive_policy,
        policy_name="AdaptiveHoldV3",
        split_name="inventory_hold_adaptive",
        learn_from_outcomes=False,
        adaptive_hold_ttl_enabled=True,
    )

    dropoff_indices = [
        idx for idx, sc in enumerate(scenarios) if sc.edge_stress_mode == "bank_app_dropoff"
    ]
    legit_indices = [
        idx for idx, sc in enumerate(scenarios) if sc.edge_stress_mode != "bank_app_dropoff"
    ]

    def _abandoned_minutes(metrics: PolicyBenchmarkMetrics) -> float:
        total_sec = 0
        for idx in dropoff_indices:
            res = metrics.results[idx]
            dur = res.hold_duration_seconds
            if dur is None:
                dur = res.hold_ttl_seconds if res.hold_ttl_seconds is not None else 900
            total_sec += dur
        return round(total_sec / 60.0, 2)

    fixed_abandoned_min = _abandoned_minutes(fixed_metrics)
    adaptive_abandoned_min = _abandoned_minutes(adaptive_metrics)
    sku_minutes_unlocked = round(fixed_abandoned_min - adaptive_abandoned_min, 2)
    sku_minutes_unlocked_pct = (
        round((sku_minutes_unlocked / fixed_abandoned_min) * 100.0, 2)
        if fixed_abandoned_min > 0
        else 0.0
    )

    premature_cancellation_count = 0
    for idx in legit_indices:
        res = adaptive_metrics.results[idx]
        if not res.completed_paid:
            premature_cancellation_count += 1
    premature_cancellation_rate = (
        round(premature_cancellation_count / len(legit_indices), 4) if legit_indices else 0.0
    )

    restocked_orders_count = sum(
        1 for idx in dropoff_indices if adaptive_metrics.results[idx].restocked_order
    )

    inventory_hold_roi_verified = bool(
        sku_minutes_unlocked_pct >= 35.0
        and premature_cancellation_rate <= 0.05
        and restocked_orders_count > 0
        and adaptive_metrics.invariant_pass_rate == 1.0
        and fixed_metrics.invariant_pass_rate == 1.0
    )

    return {
        "scenario_count": len(scenarios),
        "abandoned_dropoff_count": len(dropoff_indices),
        "legitimate_qr_count": len(legit_indices),
        "fixed_abandoned_sku_minutes_locked": fixed_abandoned_min,
        "adaptive_abandoned_sku_minutes_locked": adaptive_abandoned_min,
        "sku_minutes_unlocked": sku_minutes_unlocked,
        "sku_minutes_unlocked_pct": sku_minutes_unlocked_pct,
        "premature_cancellation_count": premature_cancellation_count,
        "premature_cancellation_rate": premature_cancellation_rate,
        "restocked_orders_count": restocked_orders_count,
        "fixed_completion_rate": fixed_metrics.checkout_completion_rate,
        "adaptive_completion_rate": adaptive_metrics.checkout_completion_rate,
        "inventory_hold_roi_verified": inventory_hold_roi_verified,
    }


def _metrics_to_dict(metrics: PolicyBenchmarkMetrics) -> dict[str, Any]:
    raw = asdict(metrics)
    raw.pop("results", None)
    raw.pop("pilot_telemetry_events", None)
    return raw


def _format_pct(value: float | None) -> str:
    if value is None:
        return "N/A"
    return f"{value * 100:.2f}%"


def run_benchmark(
    *,
    seed: int = 20261214,
    discovery_n: int = 120,
    holdout_n: int = 60,
    output_json: Path | None = None,
    export_dir: Path | None = None,
) -> dict[str, Any]:
    """Run strict discovery->holdout Simula benchmark across baseline and adaptive policies."""
    dataset = generate_simula_dataset(
        seed=seed,
        discovery_n=discovery_n,
        holdout_n=holdout_n,
    )

    disc_verticals = {s.vertical for s in dataset.discovery}
    hold_verticals = {s.vertical for s in dataset.holdout}
    assert disc_verticals.issubset(set(DISCOVERY_VERTICALS))
    assert hold_verticals.issubset(set(HOLDOUT_VERTICALS))
    assert disc_verticals.isdisjoint(hold_verticals)

    disc_order_ids = {s.shopify_order_id for s in dataset.discovery}
    hold_order_ids = {s.shopify_order_id for s in dataset.holdout}
    assert disc_order_ids.isdisjoint(hold_order_ids)

    adaptive_policy = AdaptiveCodiPolicy(
        bandit=ContextualChannelBandit(
            kappa=0.55,
            lambda_latency=0.18,
            t_max_seconds=120.0,
            gamma=0.98,
            min_exploration_pulls=2,
        ),
        scheduler=HazardAwarePollScheduler(),
    )

    # Phase 1: Calibrate AdaptiveCodiPolicy ONLY on discovery split (zero holdout leakage).
    discovery_metrics = run_policy_suite(
        scenarios=dataset.discovery,
        policy=adaptive_policy,
        policy_name=adaptive_policy.name,
        split_name="discovery",
        learn_from_outcomes=True,
    )

    # Phase 2: Freeze learned parameters before holdout evaluation and reset transient discovery breaker.
    adaptive_policy.freeze()
    adaptive_policy.reset_circuit_breaker()
    assert adaptive_policy.is_frozen

    always_qr = AlwaysQRPolicy()
    static_pn = StaticMobilePNPolicy()

    holdout_results: list[PolicyBenchmarkMetrics] = []
    for pol_name, pol in (
        (always_qr.name, always_qr),
        (static_pn.name, static_pn),
        (adaptive_policy.name, adaptive_policy),
    ):
        holdout_results.append(
            run_policy_suite(
                scenarios=dataset.holdout,
                policy=pol,
                policy_name=pol_name,
                split_name="holdout",
                learn_from_outcomes=False,
            )
        )

    qr_m, pn_m, adap_m = holdout_results
    completion_lift_vs_qr_pp = round(
        (adap_m.checkout_completion_rate - qr_m.checkout_completion_rate) * 100.0, 2
    )
    completion_lift_vs_pn_pp = round(
        (adap_m.checkout_completion_rate - pn_m.checkout_completion_rate) * 100.0, 2
    )

    holdout_mean_ticket_mxn = round(
        sum(s.expected_amount_centavos for s in dataset.holdout) / len(dataset.holdout) / 100.0,
        2,
    )
    break_even_elasticity = compute_break_even_matrix(holdout_mean_ticket_mxn)
    high_cap_guard = evaluate_high_cap_guard(seed=seed, adaptive_policy=adaptive_policy)
    mtu_advisory_guard = evaluate_mtu_advisory_guard(seed=seed, adaptive_policy=adaptive_policy)
    safety_guards = evaluate_bandit_safety_guards()
    inventory_hold_optimization = evaluate_inventory_hold_optimization(seed=seed)
    pilot_telemetry_summary = aggregate_pilot_telemetry(adap_m.pilot_telemetry_events)

    spec_targets = {
        "completion_lift_vs_always_qr_ge_4pp": completion_lift_vs_qr_pp >= 4.0,
        "completion_ge_static_mobile_pn": (
            adap_m.checkout_completion_rate >= pn_m.checkout_completion_rate
        ),
        "dropped_webhook_p95_le_25s": adap_m.dropped_webhook_p95_latency_s <= 25.0,
        "avg_polls_strictly_lt_static_30s": (
            adap_m.avg_active_polls_per_order < pn_m.avg_active_polls_per_order
        ),
        "zero_double_credits": adap_m.double_credit_count == 0,
        "zero_false_mark_paid": adap_m.false_mark_paid_count == 0,
        "invariant_pass_100pct": adap_m.invariant_pass_rate == 1.0,
        "banxico_cap_enforced": bool(high_cap_guard["banxico_cap_enforced"]),
        "mtu_advisory_non_blocking_verified": bool(
            mtu_advisory_guard["mtu_advisory_non_blocking_verified"]
        ),
        "circuit_breaker_verified": bool(safety_guards["circuit_breaker_verified"]),
        "pilot_telemetry_valid": (
            pilot_telemetry_summary["total_events"] == len(dataset.holdout)
            and pilot_telemetry_summary["settled_count"] > 0
        ),
        "inventory_hold_roi_verified": bool(
            inventory_hold_optimization["inventory_hold_roi_verified"]
        ),
    }

    manifest_path: str | None = None
    if export_dir is not None:
        manifest_path = str(export_dataset_jsonl(dataset, export_dir))

    report: dict[str, Any] = {
        "seed": seed,
        "discovery_n": discovery_n,
        "holdout_n": holdout_n,
        "currency": "MXN",
        "critic_rejections": {
            "discovery": dataset.discovery_rejections.model_dump(mode="json"),
            "holdout": dataset.holdout_rejections.model_dump(mode="json"),
        },
        "discovery_calibration": _metrics_to_dict(discovery_metrics),
        "learned_bandit_buckets": adaptive_policy.bandit.snapshot(),
        "holdout_comparison": [_metrics_to_dict(m) for m in holdout_results],
        "deltas": {
            "completion_lift_vs_always_qr_pp": completion_lift_vs_qr_pp,
            "completion_lift_vs_static_pn_pp": completion_lift_vs_pn_pp,
            "avg_poll_reduction_vs_static_pn": round(
                pn_m.avg_active_polls_per_order - adap_m.avg_active_polls_per_order, 4
            ),
            "p95_dropped_latency_reduction_vs_always_qr_s": round(
                qr_m.dropped_webhook_p95_latency_s - adap_m.dropped_webhook_p95_latency_s, 2
            ),
        },
        "high_cap_guard": high_cap_guard,
        "mtu_advisory_guard": mtu_advisory_guard,
        "safety_guards": safety_guards,
        "inventory_hold_optimization": inventory_hold_optimization,
        "pilot_telemetry_summary": pilot_telemetry_summary,
        "break_even_elasticity": break_even_elasticity,
        "spec_targets_met": spec_targets,
        "dataset_manifest_path": manifest_path,
    }

    if output_json is not None:
        output_json.parent.mkdir(parents=True, exist_ok=True)
        output_json.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    return report


def _format_sec(value: float | int | None) -> str:
    if value is None:
        return "N/A"
    return f"{float(value):.1f}s"


def _print_report(report: dict[str, Any]) -> None:
    print(
        f"=== Simula Shopify-CoDi Benchmark (seed={report['seed']}, "
        f"discovery={report['discovery_n']}, holdout={report['holdout_n']}, currency=MXN) ==="
    )
    disc_rej = report["critic_rejections"]["discovery"]
    hold_rej = report["critic_rejections"]["holdout"]
    print(
        "Double-Critic Rejections | "
        f"Discovery: candidates={disc_rej['total_candidates']} accepted={disc_rej['accepted']} "
        f"structural={disc_rej['structural_rejected']} semantic={disc_rej['semantic_rejected']} | "
        f"Holdout: candidates={hold_rej['total_candidates']} accepted={hold_rej['accepted']} "
        f"structural={hold_rej['structural_rejected']} semantic={hold_rej['semantic_rejected']}"
    )
    print()
    header = (
        f"{'Policy':<25} | {'Comp%':>7} | {'WebViewQR%':>10} | {'MobPN%':>7} | "
        f"{'PNFail%':>7} | {'FbackRec%':>9} | {'DropP50':>7} | {'DropP95':>7} | "
        f"{'AvgPoll':>7} | {'SubGrace0%':>10} | {'Safety':>7}"
    )
    print(header)
    print("-" * len(header))
    for row in report["holdout_comparison"]:
        safety = f"{row['invariant_pass_rate'] * 100:.0f}%"
        print(
            f"{row['policy_name']:<25} | "
            f"{_format_pct(row['checkout_completion_rate']):>7} | "
            f"{_format_pct(row['mobile_webview_qr_completion_rate']):>10} | "
            f"{_format_pct(row['mobile_pn_completion_rate']):>7} | "
            f"{_format_pct(row['pn_failure_rate']):>7} | "
            f"{_format_pct(row['fallback_recovery_rate']):>9} | "
            f"{row['dropped_webhook_p50_latency_s']:>6.1f}s | "
            f"{row['dropped_webhook_p95_latency_s']:>6.1f}s | "
            f"{row['avg_active_polls_per_order']:>7.3f} | "
            f"{_format_pct(row['normal_sub_grace_zero_poll_rate']):>10} | "
            f"{safety:>7}"
        )
    print()
    hcap = report["high_cap_guard"]
    print(
        f"Banxico Circular 2/2025 MXN 52,000 (6,000 UDIs) High-Cap Guard (n={hcap['scenario_count']}, "
        f"MXN {hcap['min_ticket_mxn']:.2f} - MXN {hcap['max_ticket_mxn']:.2f}):"
    )
    for pol_name, stats in hcap["policies"].items():
        print(
            f"  {pol_name:<25} | unguarded_codi_attempts={stats['unguarded_codi_attempts']:>2} | "
            f"fallback_routed={stats['fallback_routed_count']:>2}/{stats['total_scenarios']} "
            f"({_format_pct(stats['fallback_rate'])})"
        )

    mtu = report["mtu_advisory_guard"]
    print(
        f"CNBV MTU MXN 12,800 (1,500 UDIs) Non-Blocking Advisory Guard (n={mtu['scenario_count']}, "
        f"MXN {mtu['min_ticket_mxn']:.2f} - MXN {mtu['max_ticket_mxn']:.2f}):"
    )
    print(
        f"  mxn_10k_valid_codi={mtu['mxn_10k_valid_codi']} | "
        f"codi_allowed={mtu['codi_allowed_count']}/{mtu['scenario_count']} | "
        f"mtu_flagged={mtu['mtu_advisory_flagged_count']}/{mtu['scenario_count']} | "
        f"hard_cap_false_positives={mtu['hard_cap_false_positive_count']}"
    )

    print()
    ptel = report["pilot_telemetry_summary"]
    print(
        f"8-Block Pilot Telemetry (AdaptiveCodiPolicy holdout, n={ptel['total_events']}, "
        f"webhook_reliability={_format_pct(ptel['webhook_reliability_rate'])}, "
        f"poll_recoveries={ptel['poll_recovery_count']}):"
    )
    for ch, lat in ptel["settlement_latency_by_channel"].items():
        print(
            f"  Channel {ch:<12} | settled_n={lat['count']:>2} | "
            f"P50={_format_sec(lat['p50_sec'])} P75={_format_sec(lat['p75_sec'])} "
            f"P90={_format_sec(lat['p90_sec'])} P95={_format_sec(lat['p95_sec'])}"
        )

    print()
    be = report["break_even_elasticity"]
    print(
        f"Break-Even Conversion Drop d* Matrix "
        f"(codi_var_cost=MXN {be['codi_var_cost_mxn']:.2f}):"
    )
    for row in be["matrix"]:
        if row["gross_margin"] == 0.40:
            print(
                f"  Ticket {row['ticket_label']:<16} (MXN {row['ticket_mxn']:>7.2f}, M=0.40) | "
                f"{row['comparator_label']:<42} | "
                f"PSP=MXN {row['psp_fee_mxn']:>5.2f} | d*={row['d_star_pct']:>6.2f}%"
            )

    print()
    iho = report["inventory_hold_optimization"]
    print(
        f"Opt 3 Adaptive Inventory-Hold TTL (n={iho['scenario_count']}, "
        f"dropoffs={iho['abandoned_dropoff_count']}, legit_qr={iho['legitimate_qr_count']}):"
    )
    print(
        f"  fixed_abandoned_sku_min={iho['fixed_abandoned_sku_minutes_locked']:.2f} | "
        f"adaptive_abandoned_sku_min={iho['adaptive_abandoned_sku_minutes_locked']:.2f} | "
        f"unlocked={iho['sku_minutes_unlocked']:.2f} min ({iho['sku_minutes_unlocked_pct']:.2f}%)"
    )
    print(
        f"  premature_cancellations={iho['premature_cancellation_count']}/{iho['legitimate_qr_count']} "
        f"({_format_pct(iho['premature_cancellation_rate'])}) | "
        f"restocked_orders={iho['restocked_orders_count']}/{iho['abandoned_dropoff_count']}"
    )

    print()
    print("Deltas & Targets (Frozen Holdout):")
    print(f"  Completion lift vs AlwaysQR: {report['deltas']['completion_lift_vs_always_qr_pp']:+.2f} pp")
    print(f"  Completion lift vs StaticMobilePN: {report['deltas']['completion_lift_vs_static_pn_pp']:+.2f} pp")
    print(f"  Avg poll reduction vs StaticMobilePN: {report['deltas']['avg_poll_reduction_vs_static_pn']:+.4f} polls/order")
    print(f"  P95 dropped latency reduction vs AlwaysQR: {report['deltas']['p95_dropped_latency_reduction_vs_always_qr_s']:+.2f} s")
    for target, ok in report["spec_targets_met"].items():
        print(f"  [ {'PASS' if ok else 'FAIL'} ] {target}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Simula synthetic dataset generation and CoDi policy benchmark."
    )
    parser.add_argument("--seed", type=int, default=20261214)
    parser.add_argument("--discovery-n", type=int, default=120)
    parser.add_argument("--holdout-n", type=int, default=60)
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument("--export-dir", type=Path, default=None)
    args = parser.parse_args(argv)

    report = run_benchmark(
        seed=args.seed,
        discovery_n=args.discovery_n,
        holdout_n=args.holdout_n,
        output_json=args.output_json,
        export_dir=args.export_dir,
    )
    _print_report(report)
    all_ok = all(report["spec_targets_met"].values())
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
