"""Simula Stage 2 diversification & Stage 3 Double-Critic synthetic scenario generator."""

from __future__ import annotations

import hashlib
import json
import random
from pathlib import Path
from typing import Any

from shopify_codi.simula.taxonomy import (
    DEVICE_SURFACES,
    DISCOVERY_VERTICALS,
    EDGE_STRESS_MODES,
    HOLDOUT_VERTICALS,
    INVENTORY_HOLD_DROPOFF_SHARE,
    INVENTORY_HOLD_SURFACE_WEIGHTS,
    ORDER_FLOWS,
    TICKET_TIERS,
    ChannelBehaviorProfile,
    CriticRejections,
    DeviceSurface,
    EdgeStressMode,
    GeneratedDataset,
    GroundTruthExpectation,
    OrderFlow,
    PaymentTranche,
    ScenarioTimelineEvent,
    SimulaScenario,
    SplitName,
    TicketTier,
)

_VALID_STATUSES = frozenset(
    {
        "PENDING_PAYMENT",
        "CODI_ISSUED",
        "PARTIALLY_PAID",
        "PAID",
        "NEEDS_REVIEW",
        "CANCELLED",
        "EXPIRED",
        "REJECTED_401",
    }
)

_STRESS_WEIGHTS: dict[EdgeStressMode, float] = {
    "happy_path": 0.54,
    "dropped_webhook": 0.12,
    "duplicate_webhook": 0.04,
    "out_of_order_webhook_before_issue_ack": 0.04,
    "partial_single_payment": 0.04,
    "split_multi_payment_exact": 0.04,
    "overpayment_same_qr": 0.03,
    "issuance_timeout_outcome_unknown": 0.03,
    "pn_failed_pre_send": 0.04,
    "bank_app_dropoff": 0.03,
    "late_payment_after_expiry": 0.03,
    "invalid_hmac_attack": 0.02,
}


class StructuralCritic:
    """Stage 3 Critic A: validates schema, positive integer centavos, monotonic time, and sums."""

    @staticmethod
    def validate(scenario: SimulaScenario) -> list[str]:
        failures: list[str] = []
        if isinstance(scenario.expected_amount_centavos, bool) or scenario.expected_amount_centavos <= 0:
            failures.append("structural:non_positive_expected_amount")
        if scenario.ground_truth.expected_status not in _VALID_STATUSES:
            failures.append("structural:invalid_expected_status")
        if scenario.ground_truth.expected_paid_centavos < 0:
            failures.append("structural:negative_expected_paid")
        if scenario.ground_truth.expected_review_count < 0:
            failures.append("structural:negative_expected_review_count")

        last_ts = -1
        for event in scenario.timeline_events:
            if event.timestamp_offset_s < last_ts:
                failures.append("structural:non_monotonic_timeline_timestamp")
                break
            last_ts = event.timestamp_offset_s

        if not scenario.tamper_hmac and not scenario.tranches:
            failures.append("structural:missing_tranches")

        for idx, tranche in enumerate(scenario.tranches):
            if tranche.tranche_index != idx:
                failures.append("structural:non_sequential_tranche_index")
            if tranche.requested_centavos <= 0 or tranche.settled_centavos <= 0:
                failures.append("structural:non_positive_tranche_centavos")
            if tranche.settlement_delay_seconds <= 0:
                failures.append("structural:non_positive_settlement_delay")

        if scenario.edge_stress_mode == "split_multi_payment_exact":
            total_req = sum(t.requested_centavos for t in scenario.tranches)
            total_set = sum(t.settled_centavos for t in scenario.tranches)
            if total_req != scenario.expected_amount_centavos or total_set != scenario.expected_amount_centavos:
                failures.append("structural:split_sum_mismatch")

        return failures


class SemanticRealismCritic:
    """Stage 3 Critic B: rejects domain-impossible or leaky combinations."""

    @staticmethod
    def validate(scenario: SimulaScenario) -> list[str]:
        failures: list[str] = []

        if scenario.split == "discovery" and scenario.vertical not in DISCOVERY_VERTICALS:
            failures.append("semantic:vertical_split_leakage")
        if scenario.split == "holdout" and scenario.vertical not in HOLDOUT_VERTICALS:
            failures.append("semantic:vertical_split_leakage")

        if scenario.has_phone:
            if not scenario.synthetic_phone_10d or len(scenario.synthetic_phone_10d) != 10:
                failures.append("semantic:has_phone_missing_10d")
            elif not scenario.synthetic_phone_10d.isdigit():
                failures.append("semantic:invalid_phone_digits")
        elif scenario.synthetic_phone_10d is not None:
            failures.append("semantic:unexpected_phone_when_has_phone_false")

        mode = scenario.edge_stress_mode
        gt = scenario.ground_truth

        if mode == "pn_failed_pre_send" and not scenario.has_phone:
            failures.append("semantic:pn_failed_pre_send_without_phone")
        if mode == "pn_failed_pre_send" and not scenario.pn_behavior.pre_send_error:
            failures.append("semantic:pn_failed_pre_send_missing_error_flag")

        if mode == "partial_single_payment":
            if len(scenario.tranches) != 1:
                failures.append("semantic:partial_single_requires_one_tranche")
            if gt.expected_paid_centavos >= scenario.expected_amount_centavos:
                failures.append("semantic:partial_paid_ge_expected")
            if gt.expected_shopify_marked_paid:
                failures.append("semantic:partial_cannot_mark_shopify_paid")
            if gt.expected_status != "PARTIALLY_PAID":
                failures.append("semantic:partial_wrong_status")

        if mode == "split_multi_payment_exact":
            if len(scenario.tranches) < 2:
                failures.append("semantic:split_requires_multiple_tranches")
            if gt.expected_status != "PAID" or not gt.expected_shopify_marked_paid:
                failures.append("semantic:split_must_complete_paid")

        if mode == "overpayment_same_qr":
            if gt.expected_paid_centavos <= scenario.expected_amount_centavos:
                failures.append("semantic:overpayment_not_above_expected")
            if gt.expected_status != "NEEDS_REVIEW" or gt.expected_review_count < 1:
                failures.append("semantic:overpayment_must_flag_review")
            if gt.expected_shopify_marked_paid:
                failures.append("semantic:overpayment_cannot_mark_shopify_paid")

        if mode == "late_payment_after_expiry":
            if gt.expected_status != "NEEDS_REVIEW" or gt.expected_review_count < 1:
                failures.append("semantic:late_payment_must_flag_review")
            if gt.expected_shopify_marked_paid:
                failures.append("semantic:late_payment_cannot_mark_shopify_paid")
            if not any(t.late_after_expiry for t in scenario.tranches):
                failures.append("semantic:late_payment_missing_flag")

        if mode == "invalid_hmac_attack":
            if not scenario.tamper_hmac:
                failures.append("semantic:invalid_hmac_missing_tamper_flag")
            if gt.expected_paid_centavos != 0 or gt.expected_shopify_marked_paid:
                failures.append("semantic:invalid_hmac_must_not_pay")

        if mode == "dropped_webhook":
            if any(t.webhook_delivery_delay_seconds is not None for t in scenario.tranches):
                failures.append("semantic:dropped_webhook_cannot_deliver_webhook")

        if mode == "bank_app_dropoff":
            if gt.expected_status != "EXPIRED":
                failures.append("semantic:bank_dropoff_must_expire")
            if gt.expected_paid_centavos != 0 or gt.expected_shopify_marked_paid:
                failures.append("semantic:bank_dropoff_cannot_mark_paid")
            if gt.expected_restocked != (scenario.order_flow == "post_checkout_pending"):
                failures.append("semantic:bank_dropoff_restock_mismatch")

        return failures


def _sample_ticket_centavos(rng: random.Random, tier: TicketTier) -> int:
    if tier == "low_150_499":
        pesos = rng.randint(150, 499)
    elif tier == "mid_500_1999":
        pesos = rng.randint(500, 1999)
    elif tier == "high_2000_12800":
        pesos = rng.randint(2000, 12800)
    elif tier == "mtu_advisory_12801_52000":
        pesos = rng.randint(12801, 52000)
    else:
        pesos = rng.randint(52500, 75000)
    cents = rng.choice((0, 0, 0, 50, 90))
    if tier == "mtu_advisory_12801_52000" and pesos == 52000:
        cents = 0
    return (pesos * 100) + cents


def _sample_channel_behaviors(
    rng: random.Random,
    *,
    device_surface: DeviceSurface,
    ticket_tier: TicketTier,
    has_phone: bool,
    mode: EdgeStressMode,
) -> tuple[ChannelBehaviorProfile, ChannelBehaviorProfile]:
    """Synthesize realistic counterfactual QR and PN buyer/bank outcomes."""
    if mode in {
        "dropped_webhook",
        "duplicate_webhook",
        "out_of_order_webhook_before_issue_ack",
        "partial_single_payment",
        "split_multi_payment_exact",
        "overpayment_same_qr",
        "issuance_timeout_outcome_unknown",
        "late_payment_after_expiry",
        "invalid_hmac_attack",
    }:
        # Protocol/reconciliation edge modes force settlement so edge invariants are tested.
        if device_surface == "desktop_browser":
            qr_delay = rng.randint(7, 17)
            pn_delay = rng.randint(12, 28)
        elif device_surface == "mobile_inapp_webview":
            qr_delay = rng.randint(24, 58)
            pn_delay = rng.randint(6, 15)
        elif ticket_tier in {"high_2000_12800", "mtu_advisory_12801_52000", "high_cap_gt_52000"}:
            qr_delay = rng.randint(12, 28)
            pn_delay = rng.randint(14, 34)
        else:
            qr_delay = rng.randint(20, 48)
            pn_delay = rng.randint(6, 15)

        qr_profile = ChannelBehaviorProfile(
            will_complete=(mode != "invalid_hmac_attack"),
            settlement_delay_seconds=qr_delay,
            issuance_timeout=(mode == "issuance_timeout_outcome_unknown"),
        )
        pn_profile = ChannelBehaviorProfile(
            will_complete=(has_phone and mode != "invalid_hmac_attack"),
            settlement_delay_seconds=pn_delay,
            issuance_timeout=(mode == "issuance_timeout_outcome_unknown"),
        )
        return qr_profile, pn_profile

    if mode == "pn_failed_pre_send":
        qr_delay = rng.randint(18, 45) if device_surface != "desktop_browser" else rng.randint(8, 19)
        return (
            ChannelBehaviorProfile(
                will_complete=(rng.random() < 0.88),
                settlement_delay_seconds=qr_delay,
            ),
            ChannelBehaviorProfile(
                will_complete=False,
                settlement_delay_seconds=12,
                pre_send_error=True,
                dropoff_reason="pn_pre_send_rejected_422",
            ),
        )

    if mode == "bank_app_dropoff":
        return (
            ChannelBehaviorProfile(
                will_complete=False,
                settlement_delay_seconds=45,
                dropoff_reason="qr_bank_app_abandoned",
            ),
            ChannelBehaviorProfile(
                will_complete=False,
                settlement_delay_seconds=30,
                dropoff_reason="pn_bank_push_dismissed",
            ),
        )

    # Happy path counterfactual channel dynamics (Mexican mobile QR screenshot friction vs PN).
    if device_surface == "mobile_inapp_webview":
        qr_prob, qr_delay = 0.45, rng.randint(24, 62)
        pn_prob, pn_delay = (0.90 if has_phone else 0.0), rng.randint(6, 16)
    elif device_surface == "mobile_browser":
        if ticket_tier in {"high_2000_12800", "mtu_advisory_12801_52000", "high_cap_gt_52000"}:
            qr_prob, qr_delay = 0.84, rng.randint(14, 36)
            pn_prob, pn_delay = (0.48 if has_phone else 0.0), rng.randint(18, 42)
        else:
            qr_prob, qr_delay = 0.54, rng.randint(20, 50)
            pn_prob, pn_delay = (0.90 if has_phone else 0.0), rng.randint(6, 16)
    else:  # desktop_browser
        qr_prob, qr_delay = 0.92, rng.randint(7, 18)
        pn_prob, pn_delay = (0.68 if has_phone else 0.0), rng.randint(14, 32)

    qr_completes = rng.random() < qr_prob
    pn_completes = rng.random() < pn_prob
    return (
        ChannelBehaviorProfile(
            will_complete=qr_completes,
            settlement_delay_seconds=qr_delay,
            dropoff_reason=None if qr_completes else "qr_same_device_screenshot_friction",
        ),
        ChannelBehaviorProfile(
            will_complete=pn_completes,
            settlement_delay_seconds=pn_delay,
            dropoff_reason=None if pn_completes else "pn_bank_push_dropoff",
        ),
    )


def _build_candidate_scenario(
    rng: random.Random,
    *,
    split: SplitName,
    index: int,
    forced_mode: EdgeStressMode | None = None,
    forced_ticket_tier: TicketTier | None = None,
    order_id_prefix: str | None = None,
    inject_critic_trap: bool = False,
) -> SimulaScenario:
    verticals = DISCOVERY_VERTICALS if split == "discovery" else HOLDOUT_VERTICALS
    vertical = rng.choice(verticals)
    device_surface: DeviceSurface = rng.choices(
        DEVICE_SURFACES, weights=(0.35, 0.40, 0.25), k=1
    )[0]
    order_flow: OrderFlow = rng.choices(
        ORDER_FLOWS,
        weights=(0.65, 0.35) if vertical == "servicios_profesionales" else (0.78, 0.22),
        k=1,
    )[0]
    ticket_tier: TicketTier = (
        forced_ticket_tier
        if forced_ticket_tier is not None
        else rng.choices(TICKET_TIERS, weights=(0.35, 0.40, 0.25), k=1)[0]
    )
    expected_amount_centavos = _sample_ticket_centavos(rng, ticket_tier)

    mode: EdgeStressMode = (
        forced_mode
        if forced_mode is not None
        else rng.choices(
            list(_STRESS_WEIGHTS.keys()),
            weights=list(_STRESS_WEIGHTS.values()),
            k=1,
        )[0]
    )

    has_phone = rng.random() < 0.76
    if mode == "pn_failed_pre_send" and not inject_critic_trap:
        has_phone = True

    synthetic_phone = (
        f"55{rng.randint(10000000, 99999999)}" if has_phone else None
    )

    # Intentional raw Stage-2 noise trap (~6% on unforced candidates) so Stage 3 Double-Critic
    # proves real filtering rather than rubber-stamping.
    if inject_critic_trap and mode != "pn_failed_pre_send":
        has_phone = False
        mode = "pn_failed_pre_send"

    qr_behavior, pn_behavior = _sample_channel_behaviors(
        rng,
        device_surface=device_surface,
        ticket_tier=ticket_tier,
        has_phone=has_phone,
        mode=mode,
    )

    shop_slug = vertical.replace("_", "-")
    shop_domain = f"{shop_slug}.myshopify.com"
    prefix = order_id_prefix or ("9100" if split == "discovery" else "9200")
    order_id = f"{prefix}{index:05d}"
    order_token = f"tok_{split[:3]}_{order_id}"
    order_name = f"#{order_id[-5:]}"

    tranches: list[PaymentTranche] = []
    timeline_events: list[ScenarioTimelineEvent] = [
        ScenarioTimelineEvent(
            timestamp_offset_s=0,
            event_type="shopify_order_ingested",
            detail={"order_flow": order_flow, "expected_centavos": expected_amount_centavos},
        ),
        ScenarioTimelineEvent(
            timestamp_offset_s=1,
            event_type="checkout_attempt_requested",
            detail={"device_surface": device_surface, "has_phone": has_phone},
        ),
    ]

    tamper_hmac = False
    if mode == "invalid_hmac_attack":
        tamper_hmac = True
        gt = GroundTruthExpectation(
            expected_status="REJECTED_401",
            expected_paid_centavos=0,
            expected_shopify_marked_paid=False,
            expected_review_count=0,
        )
    elif mode == "partial_single_payment":
        partial = max(100, (expected_amount_centavos * rng.randint(35, 65)) // 100)
        delay = min(qr_behavior.settlement_delay_seconds, pn_behavior.settlement_delay_seconds)
        tranches.append(
            PaymentTranche(
                tranche_index=0,
                requested_centavos=partial,
                settled_centavos=partial,
                settlement_delay_seconds=delay,
                webhook_delivery_delay_seconds=2,
            )
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=1 + delay,
                event_type="partial_payment_settled",
                detail={"paid_centavos": partial},
            )
        )
        gt = GroundTruthExpectation(
            expected_status="PARTIALLY_PAID",
            expected_paid_centavos=partial,
            expected_shopify_marked_paid=False,
            expected_review_count=0,
        )
    elif mode == "split_multi_payment_exact":
        first = max(100, (expected_amount_centavos * rng.randint(40, 60)) // 100)
        second = expected_amount_centavos - first
        if inject_critic_trap:
            second += 100
        d1 = rng.randint(6, 15)
        d2 = rng.randint(6, 15)
        tranches.extend(
            [
                PaymentTranche(
                    tranche_index=0,
                    requested_centavos=first,
                    settled_centavos=first,
                    settlement_delay_seconds=d1,
                    webhook_delivery_delay_seconds=2,
                ),
                PaymentTranche(
                    tranche_index=1,
                    requested_centavos=second,
                    settled_centavos=second,
                    settlement_delay_seconds=d2,
                    webhook_delivery_delay_seconds=2,
                ),
            ]
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=1 + d1,
                event_type="split_tranche_1_settled",
                detail={"centavos": first},
            )
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=5 + d1 + d2,
                event_type="split_tranche_2_settled",
                detail={"centavos": second},
            )
        )
        gt = GroundTruthExpectation(
            expected_status="PAID",
            expected_paid_centavos=expected_amount_centavos,
            expected_shopify_marked_paid=True,
            expected_review_count=0,
        )
    elif mode == "overpayment_same_qr":
        extra = rng.choice((500, 1000, 2500))
        paid = expected_amount_centavos + extra
        delay = rng.randint(8, 16)
        tranches.append(
            PaymentTranche(
                tranche_index=0,
                requested_centavos=expected_amount_centavos,
                settled_centavos=paid,
                settlement_delay_seconds=delay,
                webhook_delivery_delay_seconds=2,
            )
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=1 + delay,
                event_type="overpayment_received",
                detail={"paid_centavos": paid, "expected_centavos": expected_amount_centavos},
            )
        )
        gt = GroundTruthExpectation(
            expected_status="NEEDS_REVIEW",
            expected_paid_centavos=paid,
            expected_shopify_marked_paid=False,
            expected_review_count=1,
        )
    elif mode == "late_payment_after_expiry":
        tranches.append(
            PaymentTranche(
                tranche_index=0,
                requested_centavos=expected_amount_centavos,
                settled_centavos=expected_amount_centavos,
                settlement_delay_seconds=20,
                webhook_delivery_delay_seconds=2,
                late_after_expiry=True,
            )
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=905,
                event_type="late_payment_webhook_after_expiry",
                detail={"paid_centavos": expected_amount_centavos},
            )
        )
        gt = GroundTruthExpectation(
            expected_status="NEEDS_REVIEW",
            expected_paid_centavos=expected_amount_centavos,
            expected_shopify_marked_paid=False,
            expected_review_count=1,
        )
    elif mode == "bank_app_dropoff":
        tranches.append(
            PaymentTranche(
                tranche_index=0,
                requested_centavos=expected_amount_centavos,
                settled_centavos=expected_amount_centavos,
                settlement_delay_seconds=30,
                webhook_delivery_delay_seconds=None,
            )
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=360,
                event_type="attempt_expired_dropoff",
                detail={"reason": "bank_app_dropoff"},
            )
        )
        gt = GroundTruthExpectation(
            expected_status="EXPIRED",
            expected_paid_centavos=0,
            expected_shopify_marked_paid=False,
            expected_review_count=0,
            expected_restocked=(order_flow == "post_checkout_pending"),
        )
    else:
        is_dropped = mode == "dropped_webhook"
        wh_delay: int | None = None if is_dropped else rng.randint(1, 3)
        dup_count = 2 if mode == "duplicate_webhook" else 0
        ooo_flag = mode == "out_of_order_webhook_before_issue_ack"
        tranches.append(
            PaymentTranche(
                tranche_index=0,
                requested_centavos=expected_amount_centavos,
                settled_centavos=expected_amount_centavos,
                settlement_delay_seconds=qr_behavior.settlement_delay_seconds,
                webhook_delivery_delay_seconds=wh_delay,
                duplicate_webhook_count=dup_count,
                out_of_order_before_issue_ack=ooo_flag,
            )
        )
        timeline_events.append(
            ScenarioTimelineEvent(
                timestamp_offset_s=1 + qr_behavior.settlement_delay_seconds,
                event_type=f"{mode}_settled",
                detail={"amount_centavos": expected_amount_centavos},
            )
        )
        gt = GroundTruthExpectation(
            expected_status="PAID",
            expected_paid_centavos=expected_amount_centavos,
            expected_shopify_marked_paid=True,
            expected_review_count=0,
        )

    return SimulaScenario(
        scenario_id=f"sim_{split}_{index:05d}",
        split=split,
        vertical=vertical,
        shop_domain=shop_domain,
        shopify_order_id=order_id,
        order_name=order_name,
        order_token=order_token,
        device_surface=device_surface,
        order_flow=order_flow,
        ticket_tier=ticket_tier,
        expected_amount_centavos=expected_amount_centavos,
        has_phone=has_phone,
        synthetic_phone_10d=synthetic_phone,
        edge_stress_mode=mode,
        tranches=tranches,
        qr_behavior=qr_behavior,
        pn_behavior=pn_behavior,
        timeline_events=timeline_events,
        ground_truth=gt,
        tamper_hmac=tamper_hmac,
    )


def _generate_split(
    rng: random.Random,
    *,
    split: SplitName,
    target_n: int,
) -> tuple[list[SimulaScenario], CriticRejections]:
    accepted: list[SimulaScenario] = []
    rejections = CriticRejections()
    rule_counts: dict[str, int] = {}

    # Guarantee every one of the 12 stress modes is covered when target_n >= len(EDGE_STRESS_MODES).
    forced_queue: list[EdgeStressMode | None] = []
    if target_n >= len(EDGE_STRESS_MODES):
        forced_queue.extend(EDGE_STRESS_MODES)
        rng.shuffle(forced_queue)

    candidate_seq = 0
    max_candidates = max(target_n * 25, target_n + 500)
    while len(accepted) < target_n:
        if candidate_seq >= max_candidates:
            raise RuntimeError(
                f"Exceeded max_candidates={max_candidates} generating split={split!r}; "
                f"accepted={len(accepted)}/{target_n}, rejections={rule_counts}"
            )
        candidate_seq += 1
        forced_mode = forced_queue[0] if forced_queue else None
        inject_trap = (forced_mode is None) and (rng.random() < 0.08)

        candidate = _build_candidate_scenario(
            rng,
            split=split,
            index=candidate_seq,
            forced_mode=forced_mode,
            inject_critic_trap=inject_trap,
        )
        rejections.total_candidates += 1

        struct_errors = StructuralCritic.validate(candidate)
        if struct_errors:
            rejections.structural_rejected += 1
            for err in struct_errors:
                rule_counts[err] = rule_counts.get(err, 0) + 1
            continue

        sem_errors = SemanticRealismCritic.validate(candidate)
        if sem_errors:
            rejections.semantic_rejected += 1
            for err in sem_errors:
                rule_counts[err] = rule_counts.get(err, 0) + 1
            continue

        if forced_queue:
            forced_queue.pop(0)

        # Re-number accepted scenario_id cleanly while keeping shopify_order_id disjoint.
        accepted_idx = len(accepted) + 1
        final_scenario = candidate.model_copy(
            update={
                "scenario_id": f"sim_{split}_{accepted_idx:04d}",
            }
        )
        accepted.append(final_scenario)
        rejections.accepted += 1

    rejections.by_rule = dict(sorted(rule_counts.items()))
    return accepted, rejections


def generate_simula_dataset(
    *,
    seed: int = 20261214,
    discovery_n: int = 120,
    holdout_n: int = 60,
) -> GeneratedDataset:
    """Generate disjoint `discovery` and `holdout` splits through Stage 2 + Stage 3 Double-Critic."""
    if discovery_n <= 0 or holdout_n <= 0:
        raise ValueError("discovery_n and holdout_n must be positive")

    rng_discovery = random.Random(seed)
    rng_holdout = random.Random(seed + 10_007)

    discovery, disc_rej = _generate_split(rng_discovery, split="discovery", target_n=discovery_n)
    holdout, hold_rej = _generate_split(rng_holdout, split="holdout", target_n=holdout_n)

    return GeneratedDataset(
        seed=seed,
        discovery=discovery,
        holdout=holdout,
        discovery_rejections=disc_rej,
        holdout_rejections=hold_rej,
    )


def generate_high_cap_scenarios(
    *,
    seed: int = 20261214,
    count: int = 12,
) -> list[SimulaScenario]:
    """Generate synthetic orders exceeding Banxico Circular 2/2025 MXN 52,000 CoDi cap (MXN 52,500-75,000)."""
    if count <= 0:
        raise ValueError("count must be positive")
    rng = random.Random(seed + 30_011)
    scenarios: list[SimulaScenario] = []
    for idx in range(1, count + 1):
        candidate = _build_candidate_scenario(
            rng,
            split="holdout",
            index=idx,
            forced_mode="happy_path",
            forced_ticket_tier="high_cap_gt_52000",
            order_id_prefix="9300",
            inject_critic_trap=False,
        )
        final_sc = candidate.model_copy(
            update={"scenario_id": f"sim_highcap_{idx:04d}"}
        )
        assert not StructuralCritic.validate(final_sc)
        assert not SemanticRealismCritic.validate(final_sc)
        scenarios.append(final_sc)
    return scenarios


def generate_mtu_advisory_scenarios(
    *,
    seed: int = 20261214,
    count: int = 12,
) -> list[SimulaScenario]:
    """Generate synthetic orders in the non-blocking CNBV MTU advisory band (MXN 12,801-52,000)."""
    if count <= 0:
        raise ValueError("count must be positive")
    rng = random.Random(seed + 40_019)
    scenarios: list[SimulaScenario] = []
    for idx in range(1, count + 1):
        candidate = _build_candidate_scenario(
            rng,
            split="holdout",
            index=idx,
            forced_mode="happy_path",
            forced_ticket_tier="mtu_advisory_12801_52000",
            order_id_prefix="9400",
            inject_critic_trap=False,
        )
        final_sc = candidate.model_copy(
            update={"scenario_id": f"sim_mtu_{idx:04d}"}
        )
        assert not StructuralCritic.validate(final_sc)
        assert not SemanticRealismCritic.validate(final_sc)
        scenarios.append(final_sc)
    return scenarios


def _allocate_surface_counts(
    total: int, weights: dict[DeviceSurface, float]
) -> list[DeviceSurface]:
    """Deterministically allocate `total` slots across surfaces via largest remainder."""
    raw = [(surface, total * weight) for surface, weight in weights.items()]
    counts = {surface: int(val) for surface, val in raw}
    remainder = total - sum(counts.values())
    by_frac = sorted(raw, key=lambda item: (item[1] - int(item[1])), reverse=True)
    for idx in range(remainder):
        counts[by_frac[idx][0]] += 1
    result: list[DeviceSurface] = []
    for surface in DEVICE_SURFACES:
        result.extend([surface] * counts.get(surface, 0))
    return result


def _sample_heavy_tail_qr_delay(rng: random.Random, surface: DeviceSurface) -> int:
    """Sample calibrated heavy-tail QR settlement delay (seconds) per surface."""
    if surface == "mobile_inapp_webview":
        if rng.random() < 0.94:
            return rng.randint(20, 210)
        return rng.randint(240, 420)
    if surface == "mobile_browser":
        if rng.random() < 0.94:
            return rng.randint(20, 360)
        return rng.randint(400, 620)
    if rng.random() < 0.95:
        return rng.randint(10, 420)
    return rng.randint(480, 780)


def generate_inventory_hold_scenarios(
    seed: int = 20261214,
    count: int = 60,
) -> list[SimulaScenario]:
    """Generate Opt 3 flash-sale / high-SKU-contention cohort (45% dropoff, 55% heavy-tail QR)."""
    if count <= 0:
        raise ValueError("count must be positive")
    rng = random.Random(seed + 50_023)

    n_dropoff = round(count * INVENTORY_HOLD_DROPOFF_SHARE)
    n_legit = count - n_dropoff

    dropoff_surfaces = _allocate_surface_counts(n_dropoff, INVENTORY_HOLD_SURFACE_WEIGHTS)
    legit_surfaces = _allocate_surface_counts(n_legit, INVENTORY_HOLD_SURFACE_WEIGHTS)

    specs: list[tuple[DeviceSurface, EdgeStressMode]] = [
        (surf, "bank_app_dropoff") for surf in dropoff_surfaces
    ] + [(surf, "happy_path") for surf in legit_surfaces]
    rng.shuffle(specs)

    scenarios: list[SimulaScenario] = []
    for idx, (device_surface, mode) in enumerate(specs, start=1):
        vertical = rng.choice(HOLDOUT_VERTICALS)
        ticket_tier: TicketTier = rng.choices(TICKET_TIERS, weights=(0.35, 0.40, 0.25), k=1)[0]
        expected_amount_centavos = _sample_ticket_centavos(rng, ticket_tier)
        shop_domain = f"{vertical.replace('_', '-')}.myshopify.com"
        order_id = f"9500{idx:05d}"
        order_token = f"tok_hold_{order_id}"
        order_name = f"#{order_id[-5:]}"

        timeline_events: list[ScenarioTimelineEvent] = [
            ScenarioTimelineEvent(
                timestamp_offset_s=0,
                event_type="shopify_order_ingested",
                detail={
                    "order_flow": "post_checkout_pending",
                    "expected_centavos": expected_amount_centavos,
                },
            ),
            ScenarioTimelineEvent(
                timestamp_offset_s=1,
                event_type="checkout_attempt_requested",
                detail={"device_surface": device_surface, "has_phone": False},
            ),
        ]

        if mode == "bank_app_dropoff":
            qr_behavior = ChannelBehaviorProfile(
                will_complete=False,
                settlement_delay_seconds=45,
                dropoff_reason="qr_bank_app_abandoned",
            )
            pn_behavior = ChannelBehaviorProfile(
                will_complete=False,
                settlement_delay_seconds=30,
                dropoff_reason="pn_bank_push_dismissed",
            )
            tranches = [
                PaymentTranche(
                    tranche_index=0,
                    requested_centavos=expected_amount_centavos,
                    settled_centavos=expected_amount_centavos,
                    settlement_delay_seconds=30,
                    webhook_delivery_delay_seconds=None,
                )
            ]
            timeline_events.append(
                ScenarioTimelineEvent(
                    timestamp_offset_s=300,
                    event_type="attempt_expired_dropoff",
                    detail={"reason": "bank_app_dropoff"},
                )
            )
            gt = GroundTruthExpectation(
                expected_status="EXPIRED",
                expected_paid_centavos=0,
                expected_shopify_marked_paid=False,
                expected_review_count=0,
                expected_restocked=True,
            )
        else:
            delay = _sample_heavy_tail_qr_delay(rng, device_surface)
            qr_behavior = ChannelBehaviorProfile(
                will_complete=True,
                settlement_delay_seconds=delay,
            )
            pn_behavior = ChannelBehaviorProfile(
                will_complete=False,
                settlement_delay_seconds=30,
                dropoff_reason="pn_no_phone",
            )
            tranches = [
                PaymentTranche(
                    tranche_index=0,
                    requested_centavos=expected_amount_centavos,
                    settled_centavos=expected_amount_centavos,
                    settlement_delay_seconds=delay,
                    webhook_delivery_delay_seconds=rng.randint(1, 3),
                )
            ]
            timeline_events.append(
                ScenarioTimelineEvent(
                    timestamp_offset_s=1 + delay,
                    event_type="happy_path_settled",
                    detail={"amount_centavos": expected_amount_centavos},
                )
            )
            gt = GroundTruthExpectation(
                expected_status="PAID",
                expected_paid_centavos=expected_amount_centavos,
                expected_shopify_marked_paid=True,
                expected_review_count=0,
                expected_restocked=False,
            )

        scenario = SimulaScenario(
            scenario_id=f"sim_hold_{idx:04d}",
            split="holdout",
            vertical=vertical,
            shop_domain=shop_domain,
            shopify_order_id=order_id,
            order_name=order_name,
            order_token=order_token,
            device_surface=device_surface,
            order_flow="post_checkout_pending",
            ticket_tier=ticket_tier,
            expected_amount_centavos=expected_amount_centavos,
            has_phone=False,
            synthetic_phone_10d=None,
            edge_stress_mode=mode,
            tranches=tranches,
            qr_behavior=qr_behavior,
            pn_behavior=pn_behavior,
            timeline_events=timeline_events,
            ground_truth=gt,
            tamper_hmac=False,
        )
        assert not StructuralCritic.validate(scenario)
        assert not SemanticRealismCritic.validate(scenario)
        scenarios.append(scenario)

    return scenarios


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _redact_scenario_for_export(scenario: SimulaScenario) -> dict[str, Any]:
    """Never write synthetic phone strings to exported JSONL artifacts."""
    data = scenario.model_dump(mode="json")
    data["synthetic_phone_10d"] = None
    return data


def export_dataset_jsonl(dataset: GeneratedDataset, output_dir: Path) -> Path:
    """Export frozen `discovery.jsonl`, `holdout.jsonl`, and `manifest.json` with SHA-256 digests."""
    output_dir.mkdir(parents=True, exist_ok=True)
    disc_path = output_dir / "discovery.jsonl"
    hold_path = output_dir / "holdout.jsonl"
    manifest_path = output_dir / "manifest.json"

    with disc_path.open("w", encoding="utf-8") as fh:
        for sc in dataset.discovery:
            fh.write(json.dumps(_redact_scenario_for_export(sc), sort_keys=True) + "\n")

    with hold_path.open("w", encoding="utf-8") as fh:
        for sc in dataset.holdout:
            fh.write(json.dumps(_redact_scenario_for_export(sc), sort_keys=True) + "\n")

    manifest = {
        "seed": dataset.seed,
        "discovery_count": len(dataset.discovery),
        "holdout_count": len(dataset.holdout),
        "discovery_verticals": list(DISCOVERY_VERTICALS),
        "holdout_verticals": list(HOLDOUT_VERTICALS),
        "discovery_critic_rejections": dataset.discovery_rejections.model_dump(mode="json"),
        "holdout_critic_rejections": dataset.holdout_rejections.model_dump(mode="json"),
        "files": {
            "discovery.jsonl": {
                "sha256": _sha256_file(disc_path),
                "bytes": disc_path.stat().st_size,
            },
            "holdout.jsonl": {
                "sha256": _sha256_file(hold_path),
                "bytes": hold_path.stat().st_size,
            },
        },
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return manifest_path
