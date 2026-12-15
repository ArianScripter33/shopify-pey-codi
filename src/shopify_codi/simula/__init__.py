"""Simula-inspired synthetic Shopify-CoDi dataset generator, simulator, and benchmark."""

from shopify_codi.simula.generator import (
    SemanticRealismCritic,
    StructuralCritic,
    export_dataset_jsonl,
    generate_high_cap_scenarios,
    generate_inventory_hold_scenarios,
    generate_mtu_advisory_scenarios,
    generate_simula_dataset,
)
from shopify_codi.simula.simulator import (
    PolicyBenchmarkMetrics,
    ScenarioExecutionResult,
    run_policy_suite,
)
from shopify_codi.simula.taxonomy import (
    DEVICE_SURFACES,
    DISCOVERY_VERTICALS,
    EDGE_STRESS_MODES,
    HOLDOUT_VERTICALS,
    INVENTORY_HOLD_DROPOFF_SHARE,
    INVENTORY_HOLD_SURFACE_WEIGHTS,
    ORDER_FLOWS,
    TICKET_TIERS,
    CriticRejections,
    GeneratedDataset,
    SimulaScenario,
)

__all__ = [
    "CriticRejections",
    "DEVICE_SURFACES",
    "DISCOVERY_VERTICALS",
    "EDGE_STRESS_MODES",
    "GeneratedDataset",
    "HOLDOUT_VERTICALS",
    "INVENTORY_HOLD_DROPOFF_SHARE",
    "INVENTORY_HOLD_SURFACE_WEIGHTS",
    "ORDER_FLOWS",
    "PolicyBenchmarkMetrics",
    "ScenarioExecutionResult",
    "SemanticRealismCritic",
    "SimulaScenario",
    "StructuralCritic",
    "TICKET_TIERS",
    "export_dataset_jsonl",
    "generate_high_cap_scenarios",
    "generate_inventory_hold_scenarios",
    "generate_mtu_advisory_scenarios",
    "generate_simula_dataset",
    "run_policy_suite",
]
