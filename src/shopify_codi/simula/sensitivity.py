"""Deterministic Decimal sensitivity engine & CLI across TCO, d*, Burst Coalescing, and PN Stress."""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import math
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import boto3
import httpx
from moto import mock_aws
from standardwebhooks import Webhook

from shopify_codi.config import Settings
from shopify_codi.domain.models import AttemptStatus, OrderStatus
from shopify_codi.domain.policy_interface import (
    BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
    CNBV_MTU_ADVISORY_CENTAVOS,
    ChannelContext,
)
from shopify_codi.handlers.api_handlers import (
    HandlerDependencies,
    checkout_session_handler,
    orders_create_handler,
    pey_webhook_handler,
    reconcile_worker_handler,
)
from shopify_codi.optimizer.policy import (
    AdaptiveCodiPolicy,
    AlwaysQRPolicy,
    StaticMobilePNPolicy,
)
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.storage.dynamo_repo import DynamoRepository

FX_MXN_PER_USD = Decimal("19.9222")
KB_PER_GB = Decimal("1048576")
D2 = Decimal("0.01")
D4 = Decimal("0.0001")
D6 = Decimal("0.000001")
IVA_RATE = Decimal("1.16")
CODI_VAR_COST_MXN = Decimal("1.44")

_FREE_LAM_REQ = Decimal("1000000")
_FREE_LAM_GBS = Decimal("400000")
_FREE_DDB_GB = Decimal("25")
_FREE_CW_GB = Decimal("5")

_BURST_TABLE_NAME = "ShopifyCodiBurstTable"
_BURST_SHOPIFY_SECRET = "sim_burst_shopify_secret_2026"
_BURST_PEY_WEBHOOK_SECRET = "whsec_" + base64.b64encode(
    b"sim_burst_pey_wh_secret_32bytes!"
).decode("ascii")
_BURST_PEY_API_KEY = "sim_burst_pey_api_key_2026"
_BURST_SHOPIFY_TOKEN = "shpat_sim_burst_token_2026"


def _q2(val: Decimal) -> Decimal:
    return val.quantize(D2, rounding=ROUND_HALF_UP)


def _q4(val: Decimal) -> Decimal:
    return val.quantize(D4, rounding=ROUND_HALF_UP)


def _q6(val: Decimal) -> Decimal:
    return val.quantize(D6, rounding=ROUND_HALF_UP)


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, Path):
        return str(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def compute_tco_sensitivity_surface(
    *,
    orders_grid: tuple[int, ...] = (100, 500, 1_000, 5_000, 10_000),
    store_counts_grid: tuple[int, ...] = (1, 10, 50, 200, 1_000),
    platform_secret_usd: Decimal = Decimal("0.40"),
) -> dict[str, Any]:
    """Surface 1: Closed-form Decimal cloud bill & full TCO across V1, V2, and V3."""
    if platform_secret_usd < Decimal("0"):
        raise ValueError("platform_secret_usd must be non-negative")

    coalesce_poll_fraction = Decimal("0.20")
    coalesce_reduction = Decimal("0.60")
    poll_savings = coalesce_poll_fraction * coalesce_reduction

    v3_lam_inv_per_ord = Decimal("7") * (
        Decimal("1") - (Decimal("2") / Decimal("7")) * poll_savings
    )
    v3_lam_gbs_per_ord = Decimal("0.6125") * (v3_lam_inv_per_ord / Decimal("7"))
    v3_ddb_rru_per_ord = Decimal("10") * (
        Decimal("1") - (Decimal("2") / Decimal("10")) * poll_savings
    )
    v3_cw_kb_per_ord = Decimal("15") * (
        Decimal("1") - (Decimal("2") / Decimal("7")) * poll_savings
    )

    rows: list[dict[str, Any]] = []
    comparison_cells: list[dict[str, Any]] = []

    for orders_int in orders_grid:
        orders = Decimal(orders_int)
        # V1 Isolated Baseline (per-store isolated AWS account, independent of S).
        v1_apigw_usd = (orders * Decimal("6")) * Decimal("3.50") / Decimal("1000000")
        v1_lam_usd = (
            (orders * Decimal("7") + Decimal("43200")) * Decimal("0.20") / Decimal("1000000")
            + (orders * Decimal("0.6125") + Decimal("2160")) * Decimal("0.0000166667")
        )
        v1_ddb_gb = (orders * Decimal("6") * Decimal("12")) / KB_PER_GB
        v1_ddb_usd = (
            (orders * Decimal("17")) * Decimal("0.625") / Decimal("1000000")
            + (orders * Decimal("10") + Decimal("21600")) * Decimal("0.125") / Decimal("1000000")
            + v1_ddb_gb * (Decimal("0.25") + Decimal("0.20"))
        )
        v1_sm_usd = (
            Decimal("1.60")
            + (Decimal("4000") + orders * Decimal("0.1")) * Decimal("0.05") / Decimal("10000")
        )
        v1_cw_gb = (orders * Decimal("15") + Decimal("64800")) / KB_PER_GB
        v1_cw_usd = v1_cw_gb * Decimal("0.50") + v1_cw_gb * Decimal("0.03") * Decimal("0.5")

        v1_aws_raw = (v1_apigw_usd + v1_lam_usd + v1_ddb_usd + v1_sm_usd + v1_cw_usd) * FX_MXN_PER_USD
        v1_ops_raw = orders * Decimal("0.06") * Decimal("24.00")
        v1_eng_raw = Decimal("1600.00")
        v1_aws_mxn = _q2(v1_aws_raw)
        v1_tco_mxn = _q2(v1_aws_raw + v1_ops_raw + v1_eng_raw)

        for store_count in store_counts_grid:
            s_dec = Decimal(store_count)
            tot = s_dec * orders

            # V2 Multitenant KMS + Scheduler.
            v2_apigw_usd = (tot * Decimal("6")) * Decimal("1.00") / Decimal("1000000")
            v2_lam_usd = (
                max(Decimal("0"), tot * Decimal("7") - _FREE_LAM_REQ)
                * Decimal("0.20")
                / Decimal("1000000")
                + max(Decimal("0"), tot * Decimal("0.6125") - _FREE_LAM_GBS)
                * Decimal("0.0000133334")
            )
            v2_ddb_gb = (tot * Decimal("72")) / KB_PER_GB
            v2_ddb_usd = (
                (tot * Decimal("17")) * Decimal("0.625") / Decimal("1000000")
                + (tot * Decimal("10")) * Decimal("0.125") / Decimal("1000000")
                + max(Decimal("0"), v2_ddb_gb - _FREE_DDB_GB) * Decimal("0.25")
                + v2_ddb_gb * Decimal("0.20")
            )
            kms_calls = min(tot, s_dec * Decimal("6000"))
            kms_usd = (
                Decimal("1.00")
                + platform_secret_usd
                + kms_calls * Decimal("0.03") / Decimal("10000")
            )
            v2_cw_gb = (tot * Decimal("15")) / KB_PER_GB
            v2_cw_usd = (
                max(Decimal("0"), v2_cw_gb - _FREE_CW_GB) * Decimal("0.50")
                + v2_cw_gb * Decimal("0.03") * Decimal("0.5")
            )
            v2_aws_raw = (
                (v2_apigw_usd + v2_lam_usd + v2_ddb_usd + kms_usd + v2_cw_usd)
                * FX_MXN_PER_USD
                / s_dec
            )
            v2_ops_raw = orders * Decimal("0.02") * Decimal("20.00")
            v2_eng_raw = Decimal("6400.00") / s_dec
            v2_aws_mxn = _q2(v2_aws_raw)
            v2_tco_mxn = _q2(v2_aws_raw + v2_ops_raw + v2_eng_raw)

            # V3 Multitenant + Bulk Coalescing + Algorithmic Guards.
            v3_apigw_usd = v2_apigw_usd
            v3_lam_usd = (
                max(Decimal("0"), tot * v3_lam_inv_per_ord - _FREE_LAM_REQ)
                * Decimal("0.20")
                / Decimal("1000000")
                + max(Decimal("0"), tot * v3_lam_gbs_per_ord - _FREE_LAM_GBS)
                * Decimal("0.0000133334")
            )
            v3_ddb_usd = (
                (tot * Decimal("17")) * Decimal("0.625") / Decimal("1000000")
                + (tot * v3_ddb_rru_per_ord) * Decimal("0.125") / Decimal("1000000")
                + max(Decimal("0"), v2_ddb_gb - _FREE_DDB_GB) * Decimal("0.25")
                + v2_ddb_gb * Decimal("0.20")
            )
            v3_cw_gb = (tot * v3_cw_kb_per_ord) / KB_PER_GB
            v3_cw_usd = (
                max(Decimal("0"), v3_cw_gb - _FREE_CW_GB) * Decimal("0.50")
                + v3_cw_gb * Decimal("0.03") * Decimal("0.5")
            )
            v3_aws_raw = (
                (v3_apigw_usd + v3_lam_usd + v3_ddb_usd + kms_usd + v3_cw_usd)
                * FX_MXN_PER_USD
                / s_dec
            )
            v3_ops_raw = orders * Decimal("0.015") * Decimal("20.00")
            v3_eng_raw = Decimal("6400.00") / s_dec
            v3_aws_mxn = _q2(v3_aws_raw)
            v3_tco_mxn = _q2(v3_aws_raw + v3_ops_raw + v3_eng_raw)

            for arch, aws_mxn, ops_raw, eng_raw, tco_mxn in (
                ("v1_isolated", v1_aws_mxn, v1_ops_raw, v1_eng_raw, v1_tco_mxn),
                ("v2_multitenant", v2_aws_mxn, v2_ops_raw, v2_eng_raw, v2_tco_mxn),
                ("v3_algorithmic", v3_aws_mxn, v3_ops_raw, v3_eng_raw, v3_tco_mxn),
            ):
                rows.append(
                    {
                        "architecture": arch,
                        "orders_per_store_month": orders_int,
                        "store_count": store_count,
                        "total_platform_orders_month": orders_int * store_count,
                        "aws_per_store_mxn": aws_mxn,
                        "ops_per_store_mxn": _q2(ops_raw),
                        "eng_per_store_mxn": _q2(eng_raw),
                        "full_tco_per_store_mxn": tco_mxn,
                        "tco_per_order_mxn": _q4(tco_mxn / orders),
                    }
                )

            v2_vs_v1_aws_pct = _q2(((v2_aws_mxn - v1_aws_mxn) / v1_aws_mxn) * Decimal("100"))
            v3_vs_v1_aws_pct = _q2(((v3_aws_mxn - v1_aws_mxn) / v1_aws_mxn) * Decimal("100"))
            v3_vs_v2_tco_savings = _q2(v2_tco_mxn - v3_tco_mxn)
            comparison_cells.append(
                {
                    "orders_per_store_month": orders_int,
                    "store_count": store_count,
                    "v1_aws_mxn": v1_aws_mxn,
                    "v2_aws_per_store_mxn": v2_aws_mxn,
                    "v3_aws_per_store_mxn": v3_aws_mxn,
                    "v2_vs_v1_aws_delta_pct": v2_vs_v1_aws_pct,
                    "v3_vs_v1_aws_delta_pct": v3_vs_v1_aws_pct,
                    "v1_full_tco_mxn": v1_tco_mxn,
                    "v2_full_tco_per_store_mxn": v2_tco_mxn,
                    "v3_full_tco_per_store_mxn": v3_tco_mxn,
                    "v3_vs_v2_tco_savings_per_store_mxn": v3_vs_v2_tco_savings,
                }
            )

    return {
        "fx_mxn_per_usd": FX_MXN_PER_USD,
        "platform_secret_usd": platform_secret_usd,
        "orders_grid": list(orders_grid),
        "store_counts_grid": list(store_counts_grid),
        "v3_workload_rates": {
            "lambda_invocations_per_order": _q4(v3_lam_inv_per_ord),
            "lambda_gbs_per_order": _q4(v3_lam_gbs_per_ord),
            "ddb_rru_per_order": _q4(v3_ddb_rru_per_ord),
            "cloudwatch_kb_per_order": _q4(v3_cw_kb_per_ord),
        },
        "rows": rows,
        "comparison_cells": comparison_cells,
    }


def _default_psp_comparators() -> tuple[tuple[str, str, Any], ...]:
    return (
        (
            "shopify_payments_basic",
            "Shopify Payments Basic (3.5% + MXN 3.00)",
            lambda t: Decimal("0.035") * t + Decimal("3.00"),
        ),
        (
            "shopify_payments_grow",
            "Shopify Payments Grow (3.4% + MXN 3.00)",
            lambda t: Decimal("0.034") * t + Decimal("3.00"),
        ),
        (
            "shopify_payments_advanced",
            "Shopify Payments Advanced (3.3% + MXN 3.00)",
            lambda t: Decimal("0.033") * t + Decimal("3.00"),
        ),
        (
            "conekta_spei_promo",
            "Conekta SPEI Promo (MXN 7.00 + IVA = MXN 8.12)",
            lambda _t: Decimal("7.00") * IVA_RATE,
        ),
        (
            "conekta_spei_regular",
            "Conekta SPEI Regular (MXN 12.50 + IVA = MXN 14.50)",
            lambda _t: Decimal("12.50") * IVA_RATE,
        ),
        (
            "openpay_spei",
            "Openpay SPEI (MXN 8.00 + IVA = MXN 9.28)",
            lambda _t: Decimal("8.00") * IVA_RATE,
        ),
        (
            "mercado_pago_checkout_pro_basic",
            "Mercado Pago Checkout Pro Inmediato + 2% Basic",
            lambda t: Decimal("0.0349") * t * IVA_RATE + Decimal("4.00") + Decimal("0.02") * t,
        ),
    )


def _classify_regulatory_tier(
    ticket_mxn: Decimal,
    *,
    codi_cap_centavos: int,
    mtu_advisory_centavos: int,
) -> str:
    centavos = int((ticket_mxn * Decimal("100")).to_integral_value(rounding=ROUND_HALF_UP))
    if centavos > codi_cap_centavos:
        return "above_codi_cap"
    if mtu_advisory_centavos > 0 and centavos > mtu_advisory_centavos:
        return "mtu_advisory"
    return "within_mtu"


def compute_d_star_sensitivity_surface(
    *,
    tickets_mxn: tuple[int | Decimal, ...] = (350, 886, 2_500, 10_000, 25_000),
    gross_margins: tuple[Decimal, ...] = (
        Decimal("0.25"),
        Decimal("0.35"),
        Decimal("0.40"),
        Decimal("0.50"),
    ),
    codi_var_cost_mxn: Decimal = CODI_VAR_COST_MXN,
    codi_cap_centavos: int = BANXICO_CODI_REGULATORY_CAP_CENTAVOS,
    mtu_advisory_centavos: int = CNBV_MTU_ADVISORY_CENTAVOS,
    comparators: tuple[tuple[str, str, Any], ...] | None = None,
) -> dict[str, Any]:
    """Surface 2: Exact Decimal Ticket x Gross Margin x PSP d* break-even surface."""
    active_comparators = comparators if comparators is not None else _default_psp_comparators()
    rows: list[dict[str, Any]] = []

    for raw_ticket in tickets_mxn:
        ticket_dec = raw_ticket if isinstance(raw_ticket, Decimal) else Decimal(str(raw_ticket))
        reg_tier = _classify_regulatory_tier(
            ticket_dec,
            codi_cap_centavos=codi_cap_centavos,
            mtu_advisory_centavos=mtu_advisory_centavos,
        )
        for margin_raw in gross_margins:
            margin_dec = (
                margin_raw if isinstance(margin_raw, Decimal) else Decimal(str(margin_raw))
            )
            denom = (ticket_dec * margin_dec) - codi_var_cost_mxn
            for comp_id, comp_label, fee_fn in active_comparators:
                psp_fee_raw = Decimal(str(fee_fn(ticket_dec)))
                psp_fee_mxn = _q2(psp_fee_raw)
                net_fee_savings_mxn = _q2(psp_fee_raw - codi_var_cost_mxn)
                codi_fee_disadvantage = psp_fee_raw < codi_var_cost_mxn

                if denom <= Decimal("0"):
                    d_star: Decimal | None = None
                    d_star_pct: Decimal | None = None
                else:
                    d_star_raw = (psp_fee_raw - codi_var_cost_mxn) / denom
                    d_star = _q6(d_star_raw)
                    d_star_pct = _q2(d_star_raw * Decimal("100"))

                rows.append(
                    {
                        "ticket_mxn": _q2(ticket_dec),
                        "gross_margin": _q2(margin_dec),
                        "comparator_id": comp_id,
                        "comparator_label": comp_label,
                        "psp_fee_mxn": psp_fee_mxn,
                        "net_fee_savings_mxn": net_fee_savings_mxn,
                        "d_star": d_star,
                        "d_star_pct": d_star_pct,
                        "codi_fee_disadvantage": codi_fee_disadvantage,
                        "regulatory_tier": reg_tier,
                    }
                )

    return {
        "codi_var_cost_mxn": _q2(codi_var_cost_mxn),
        "tickets_mxn": [_q2(Decimal(str(t))) for t in tickets_mxn],
        "gross_margins": [_q2(Decimal(str(m))) for m in gross_margins],
        "comparators": [{"id": cid, "label": clabel} for cid, clabel, _ in active_comparators],
        "rows": rows,
    }


@dataclass
class _BurstOrderSpec:
    idx: int
    order_id: str
    order_token: str
    order_name: str
    amount_centavos: int
    arrival_offset_s: int
    settlement_delay_s: int
    is_dropped: bool
    webhook_delay_s: int | None


@dataclass
class _BurstPeyBackend:
    """In-memory Pey MockTransport supporting paginated bank-account bulk sweep and GET /transaction."""

    bank_account_id: str = "acct_burst_01"
    tx_list: list[dict[str, Any]] = field(default_factory=list)
    tx_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    tx_by_qr_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    tx_by_attempt_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    http_get_calls: int = 0
    http_get_bulk_calls: int = 0
    http_get_individual_calls: int = 0
    http_post_qr_calls: int = 0

    def mark_paid(self, attempt_id: str) -> dict[str, Any]:
        rec = self.tx_by_attempt_id[attempt_id]
        rec["status"] = "PAID"
        return rec

    def _serialize_tx(self, rec: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": rec["tx_id"],
            "status": rec["status"],
            "paymentMethod": "CODI",
            "payableType": "API_CODI_QR",
            "payableId": rec["payable_id"],
            "currency": "MXN",
            "amount": rec["amount_pesos"],
            "bankAccountId": self.bank_account_id,
            "metadata": {"externalMetadata": rec["metadata"]},
        }

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/codi/qr":
            self.http_post_qr_calls += 1
            body = json.loads(request.content.decode("utf-8"))
            meta = body.get("metadata") or {}
            attempt_id = str(meta.get("connector_attempt_ref") or uuid.uuid4().hex[:8])
            qr_id = f"qr_{uuid.uuid4().hex[:12]}"
            tx_id = f"tx_{uuid.uuid4().hex[:12]}"
            rec = {
                "channel": "QR",
                "payable_id": qr_id,
                "tx_id": tx_id,
                "status": "PENDING",
                "amount_pesos": float(body["amount"]),
                "metadata": meta,
            }
            self.tx_list.append(rec)
            self.tx_by_id[tx_id] = rec
            self.tx_by_qr_id[qr_id] = rec
            self.tx_by_attempt_id[attempt_id] = rec
            return httpx.Response(201, json={"id": qr_id, "qrString": f"000201010212{qr_id}"})

        if request.method == "GET" and path == f"/transaction/bank-account/{self.bank_account_id}":
            self.http_get_calls += 1
            self.http_get_bulk_calls += 1
            raw_limit = request.url.params.get("limit", "80")
            limit = max(1, min(80, int(raw_limit)))
            raw_tok = request.url.params.get("nextToken")
            offset = int(raw_tok) if raw_tok is not None else 0
            page_slice = self.tx_list[offset : offset + limit]
            next_tok = str(offset + limit) if (offset + limit) < len(self.tx_list) else None
            return httpx.Response(
                200,
                json={
                    "transactions": [self._serialize_tx(r) for r in page_slice],
                    "nextToken": next_tok,
                },
            )

        if request.method == "GET" and path.startswith("/transaction/codi/qr/"):
            self.http_get_calls += 1
            self.http_get_individual_calls += 1
            qr_id = path.rsplit("/", 1)[-1]
            rec = self.tx_by_qr_id.get(qr_id)
            if rec is None:
                return httpx.Response(404, json={"message": "Not found"})
            return httpx.Response(200, json=self._serialize_tx(rec))

        if request.method == "GET" and path.startswith("/transaction/"):
            self.http_get_calls += 1
            self.http_get_individual_calls += 1
            tx_id = path.rsplit("/", 1)[-1]
            rec = self.tx_by_id.get(tx_id)
            if rec is None:
                return httpx.Response(404, json={"message": "Not found"})
            return httpx.Response(200, json=self._serialize_tx(rec))

        return httpx.Response(404, json={"message": f"Unhandled burst mock route {path}"})


@dataclass
class _BurstShopifyBackend:
    """In-memory Shopify Admin GraphQL mock for burst concurrency sweep."""

    mark_paid_calls: int = 0
    cancel_calls: int = 0
    marked_order_gids: list[str] = field(default_factory=list)

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        query = str(body.get("query") or "")
        variables = body.get("variables") or {}
        if "orderMarkAsPaid" in query:
            self.mark_paid_calls += 1
            order_gid = str((variables.get("input") or {}).get("id") or "")
            self.marked_order_gids.append(order_gid)
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderMarkAsPaid": {
                            "order": {"id": order_gid, "displayFinancialStatus": "PAID"},
                            "userErrors": [],
                        }
                    }
                },
            )
        if "orderCancel" in query:
            self.cancel_calls += 1
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderCancel": {
                            "job": {"id": f"gid://shopify/Job/burst_{self.cancel_calls}", "done": True},
                            "orderCancelUserErrors": [],
                        }
                    }
                },
            )
        return httpx.Response(400, json={"errors": [{"message": "Unknown GraphQL query"}]})


def _create_burst_moto_table(ddb_client: Any) -> None:
    ddb_client.create_table(
        TableName=_BURST_TABLE_NAME,
        AttributeDefinitions=[
            {"AttributeName": "PK", "AttributeType": "S"},
            {"AttributeName": "SK", "AttributeType": "S"},
            {"AttributeName": "GSI1PK", "AttributeType": "S"},
            {"AttributeName": "GSI1SK", "AttributeType": "S"},
            {"AttributeName": "GSI2PK", "AttributeType": "S"},
            {"AttributeName": "GSI2SK", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "PK", "KeyType": "HASH"},
            {"AttributeName": "SK", "KeyType": "RANGE"},
        ],
        BillingMode="PAY_PER_REQUEST",
        GlobalSecondaryIndexes=[
            {
                "IndexName": "GSI1",
                "KeySchema": [
                    {"AttributeName": "GSI1PK", "KeyType": "HASH"},
                    {"AttributeName": "GSI1SK", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "GSI2",
                "KeySchema": [
                    {"AttributeName": "GSI2PK", "KeyType": "HASH"},
                    {"AttributeName": "GSI2SK", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    )


def _sign_burst_shopify_hmac(raw_body: bytes) -> str:
    digest = hmac.new(_BURST_SHOPIFY_SECRET.encode("utf-8"), raw_body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def _build_burst_webhook_event(
    *,
    tx_record: dict[str, Any],
    delivery_id: str,
    now_epoch: int,
    bank_account_id: str,
) -> dict[str, Any]:
    payload = {
        "id": delivery_id,
        "type": "codi.qr.payment_received",
        "data": {
            "codiQrId": tx_record["payable_id"],
            "transactionId": tx_record["tx_id"],
            "amount": tx_record["amount_pesos"],
            "currency": "MXN",
            "bankAccountId": bank_account_id,
            "externalMetadata": tx_record["metadata"],
        },
    }
    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    wh = Webhook(_BURST_PEY_WEBHOOK_SECRET)
    ts_dt = datetime.fromtimestamp(now_epoch, tz=UTC)
    signature = wh.sign(delivery_id, ts_dt, raw_bytes)
    return {
        "httpMethod": "POST",
        "path": "/webhooks/pey",
        "headers": {
            "Content-Type": "application/json",
            "webhook-id": delivery_id,
            "webhook-timestamp": str(now_epoch),
            "webhook-signature": signature,
        },
        "body": raw_bytes.decode("utf-8"),
        "isBase64Encoded": False,
    }


def _percentile_or_none(values: list[int], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(float(ordered[0]), 2)
    rank = (len(ordered) - 1) * pct
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return round(float(ordered[lo]), 2)
    frac = rank - lo
    return round(float(ordered[lo] * (1.0 - frac) + ordered[hi] * frac), 2)


def _simulate_burst_variant(
    orders: list[_BurstOrderSpec],
    *,
    enable_bulk_coalescing: bool,
) -> dict[str, Any]:
    shop_domain = "flash-burst-store.myshopify.com"
    bank_id = "acct_burst_01"
    burst_size = len(orders)
    reconcile_limit = max(250, burst_size + 50)

    settings = Settings(
        dynamodb_table_name=_BURST_TABLE_NAME,
        aws_region="us-east-1",
        pey_base_url="https://api.pey.mx",
        pey_bank_account_id=bank_id,
        allow_test_account_null_id=False,
        shopify_api_version="2026-10",
        overpayment_tolerance_centavos=0,
        enable_bulk_coalescing=enable_bulk_coalescing,
        coalesce_window_seconds=15,
        coalesce_min_batch_size=2,
        coalesce_max_pages=5,
        adaptive_hold_ttl_enabled=True,
    )
    policy = AdaptiveCodiPolicy.from_settings(settings)
    base_epoch = int(time.time()) + 120
    sim_clock = [base_epoch]

    def now_epoch_fn() -> int:
        return sim_clock[0]

    pey_backend = _BurstPeyBackend(bank_account_id=bank_id)
    shopify_backend = _BurstShopifyBackend()

    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=_BURST_PEY_API_KEY,
        bank_account_id=bank_id,
        transport=httpx.MockTransport(pey_backend.handler),
    )
    shopify_client = ShopifyAdminGraphQLClient(
        admin_token=_BURST_SHOPIFY_TOKEN,
        api_version=settings.shopify_api_version,
        transport=httpx.MockTransport(shopify_backend.handler),
    )

    try:
        with mock_aws():
            ddb_client = boto3.client("dynamodb", region_name="us-east-1")
            _create_burst_moto_table(ddb_client)
            repo = DynamoRepository(_BURST_TABLE_NAME, client=ddb_client, region_name="us-east-1")
            deps = HandlerDependencies(
                settings=settings,
                repo=repo,
                pey_client=pey_client,
                shopify_client=shopify_client,
                policy=policy,
                shopify_webhook_secret=_BURST_SHOPIFY_SECRET,
                pey_webhook_secret=_BURST_PEY_WEBHOOK_SECRET,
                now_epoch_fn=now_epoch_fn,
            )

            attempt_state: dict[str, dict[str, Any]] = {}
            ordered_by_arrival = sorted(orders, key=lambda o: (o.arrival_offset_s, o.idx))
            for spec in ordered_by_arrival:
                sim_clock[0] = base_epoch + spec.arrival_offset_s
                pesos_str = f"{spec.amount_centavos / 100:.2f}"
                payload = {
                    "id": spec.order_id,
                    "admin_graphql_api_id": f"gid://shopify/Order/{spec.order_id}",
                    "name": spec.order_name,
                    "token": spec.order_token,
                    "currency": "MXN",
                    "total_price": pesos_str,
                    "financial_status": "pending",
                    "device_surface": "desktop_browser",
                    "vertical": "electronica_refacciones",
                    "order_flow": "post_checkout_pending",
                    "phone": None,
                }
                raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
                ingest_ev = {
                    "httpMethod": "POST",
                    "path": "/webhooks/shopify/orders-create",
                    "headers": {
                        "Content-Type": "application/json",
                        "X-Shopify-Hmac-Sha256": _sign_burst_shopify_hmac(raw_bytes),
                        "X-Shopify-Shop-Domain": shop_domain,
                        "X-Shopify-Topic": "orders/create",
                        "X-Shopify-Webhook-Id": f"wh_burst_{spec.order_id}",
                    },
                    "body": raw_bytes.decode("utf-8"),
                    "isBase64Encoded": False,
                }
                ingest_resp = orders_create_handler(ingest_ev, None, deps=deps)
                assert ingest_resp["statusCode"] == 200

                issue_ev = {
                    "httpMethod": "POST",
                    "path": f"/checkout/session/{spec.order_token}/issue",
                    "pathParameters": {"order_token": spec.order_token},
                    "headers": {"Content-Type": "application/json"},
                    "body": json.dumps(
                        {
                            "amount_centavos": spec.amount_centavos,
                            "phone_number": None,
                            "device_surface": "desktop_browser",
                        }
                    ),
                    "isBase64Encoded": False,
                }
                issue_resp = checkout_session_handler(issue_ev, None, deps=deps)
                assert issue_resp["statusCode"] == 201
                issue_body = json.loads(issue_resp["body"])
                att_id = str(issue_body["attempt"]["attempt_id"])
                issued_epoch = sim_clock[0]
                next_poll_raw = issue_body["attempt"].get("next_poll_at_epoch")
                initial_next_poll = (
                    int(next_poll_raw) if next_poll_raw is not None else issued_epoch + 22
                )
                paid_at_epoch = issued_epoch + spec.settlement_delay_s
                wh_at_epoch = (
                    paid_at_epoch + spec.webhook_delay_s
                    if spec.webhook_delay_s is not None
                    else None
                )
                attempt_state[spec.order_id] = {
                    "spec": spec,
                    "attempt_id": att_id,
                    "paid_at_epoch": paid_at_epoch,
                    "wh_at_epoch": wh_at_epoch,
                    "next_poll_at_epoch": initial_next_poll,
                    "marked_paid_in_pey": False,
                    "webhook_sent": False,
                    "settled_recorded": False,
                    "dropped_latency_s": None,
                }

            for _step in range(1000):
                any_open = any(st["next_poll_at_epoch"] is not None for st in attempt_state.values())
                if not any_open and all(
                    st["marked_paid_in_pey"] and (st["wh_at_epoch"] is None or st["webhook_sent"])
                    for st in attempt_state.values()
                ):
                    break

                candidates: list[int] = []
                for st in attempt_state.values():
                    if not st["marked_paid_in_pey"]:
                        candidates.append(st["paid_at_epoch"])
                    if st["wh_at_epoch"] is not None and not st["webhook_sent"]:
                        candidates.append(st["wh_at_epoch"])
                earliest_poll = min(
                    (
                        int(st["next_poll_at_epoch"])
                        for st in attempt_state.values()
                        if st["next_poll_at_epoch"] is not None
                    ),
                    default=None,
                )
                if earliest_poll is not None:
                    candidates.append(earliest_poll)

                if not candidates:
                    break
                next_ts = min(candidates)
                sim_clock[0] = max(sim_clock[0], next_ts)

                for st in attempt_state.values():
                    if not st["marked_paid_in_pey"] and sim_clock[0] >= st["paid_at_epoch"]:
                        pey_backend.mark_paid(st["attempt_id"])
                        st["marked_paid_in_pey"] = True

                for st in attempt_state.values():
                    if (
                        st["wh_at_epoch"] is not None
                        and not st["webhook_sent"]
                        and sim_clock[0] >= st["wh_at_epoch"]
                    ):
                        tx_rec = pey_backend.tx_by_attempt_id[st["attempt_id"]]
                        wh_ev = _build_burst_webhook_event(
                            tx_record=tx_rec,
                            delivery_id=f"wh_burst_{tx_rec['tx_id']}",
                            now_epoch=sim_clock[0],
                            bank_account_id=bank_id,
                        )
                        wh_resp = pey_webhook_handler(wh_ev, None, deps=deps)
                        assert wh_resp["statusCode"] == 200
                        st["webhook_sent"] = True
                        st["settled_recorded"] = True
                        st["next_poll_at_epoch"] = None

                if earliest_poll is not None and sim_clock[0] >= earliest_poll:
                    reconcile_worker_handler(
                        {"limit": reconcile_limit, "window_seconds": 15},
                        None,
                        deps=deps,
                    )
                    open_now = {
                        a.shopify_order_id: (
                            a.next_poll_at_epoch
                            if a.next_poll_at_epoch is not None
                            else a.expires_at_epoch
                        )
                        for a in repo.query_open_reconciliation_attempts(
                            base_epoch + 5000, limit=reconcile_limit
                        )
                    }
                    for order_id, st in attempt_state.items():
                        if order_id in open_now:
                            st["next_poll_at_epoch"] = open_now[order_id]
                        else:
                            st["next_poll_at_epoch"] = None
                            if not st["settled_recorded"] and st["spec"].is_dropped:
                                cur = repo.get_attempt(shop_domain, order_id, st["attempt_id"])
                                if cur is not None and cur.status == AttemptStatus.PAID:
                                    st["settled_recorded"] = True
                                    st["dropped_latency_s"] = max(
                                        0, sim_clock[0] - st["paid_at_epoch"]
                                    )

            zero_double_credits = True
            for spec in orders:
                loaded_order = repo.get_order(shop_domain, spec.order_id)
                if loaded_order is None or loaded_order.status != OrderStatus.PAID:
                    zero_double_credits = False
                    continue
                tx_ids = [p.transaction_id for p in loaded_order.payments]
                if len(tx_ids) != 1 or len(tx_ids) != len(set(tx_ids)):
                    zero_double_credits = False
                if loaded_order.paid_amount_centavos != loaded_order.expected_amount_centavos:
                    zero_double_credits = False

            dropped_latencies = [
                int(st["dropped_latency_s"])
                for st in attempt_state.values()
                if st["spec"].is_dropped and st["dropped_latency_s"] is not None
            ]
            return {
                "pey_get_calls": pey_backend.http_get_calls,
                "pey_get_bulk_calls": pey_backend.http_get_bulk_calls,
                "pey_get_individual_calls": pey_backend.http_get_individual_calls,
                "dropped_webhook_count": sum(1 for o in orders if o.is_dropped),
                "p50_latency_s": _percentile_or_none(dropped_latencies, 0.50),
                "p95_latency_s": _percentile_or_none(dropped_latencies, 0.95),
                "zero_double_credits": zero_double_credits,
            }
    finally:
        pey_client.close()
        shopify_client.close()


def run_burst_concurrency_sweep(
    *,
    seed: int = 20261214,
    dropped_webhook_rates: tuple[float, ...] = (0.02, 0.05, 0.12, 0.25),
    burst_sizes: tuple[int, ...] = (1, 10, 50, 200),
) -> dict[str, Any]:
    """Surface 3: Real moto + MockTransport burst concurrency sweep comparing V2 vs V3 coalescing."""
    cells: list[dict[str, Any]] = []
    for drop_rate in dropped_webhook_rates:
        for burst_size in burst_sizes:
            if burst_size <= 0:
                raise ValueError("burst_sizes must be positive")
            rng = random.Random(seed + round(drop_rate * 10_000) * 97 + burst_size * 131)
            orders: list[_BurstOrderSpec] = []
            for idx in range(burst_size):
                is_dropped = rng.random() < drop_rate
                orders.append(
                    _BurstOrderSpec(
                        idx=idx,
                        order_id=f"98{burst_size:03d}{idx:04d}",
                        order_token=f"tok_b_{burst_size}_{idx}",
                        order_name=f"#B{idx:04d}",
                        amount_centavos=rng.choice((35000, 88600, 150000, 250000)),
                        arrival_offset_s=idx % 5,
                        settlement_delay_s=rng.randint(15, 65),
                        is_dropped=is_dropped,
                        webhook_delay_s=None if is_dropped else rng.randint(1, 3),
                    )
                )

            v2_res = _simulate_burst_variant(orders, enable_bulk_coalescing=False)
            v3_res = _simulate_burst_variant(orders, enable_bulk_coalescing=True)

            v2_calls = int(v2_res["pey_get_calls"])
            v3_calls = int(v3_res["pey_get_calls"])
            saved = v2_calls - v3_calls
            reduction_pct = _q2((Decimal(saved) / Decimal(v2_calls)) * Decimal("100")) if v2_calls > 0 else Decimal("0.00")

            cells.append(
                {
                    "dropped_webhook_rate": _q2(Decimal(str(drop_rate))),
                    "burst_size": burst_size,
                    "v2_pey_get_calls": v2_calls,
                    "v3_pey_get_calls": v3_calls,
                    "v3_bulk_get_calls": int(v3_res["pey_get_bulk_calls"]),
                    "v3_individual_get_calls": int(v3_res["pey_get_individual_calls"]),
                    "api_calls_saved": saved,
                    "api_call_reduction_pct": reduction_pct,
                    "dropped_webhook_count": int(v3_res["dropped_webhook_count"]),
                    "v2_p50_latency_s": v2_res["p50_latency_s"],
                    "v2_p95_latency_s": v2_res["p95_latency_s"],
                    "v3_p50_latency_s": v3_res["p50_latency_s"],
                    "v3_p95_latency_s": v3_res["p95_latency_s"],
                    "zero_double_credits": bool(
                        v2_res["zero_double_credits"] and v3_res["zero_double_credits"]
                    ),
                }
            )

    return {
        "seed": seed,
        "dropped_webhook_rates": [str(_q2(Decimal(str(r)))) for r in dropped_webhook_rates],
        "burst_sizes": list(burst_sizes),
        "cells": cells,
    }


@dataclass(frozen=True)
class _PnStressOrder:
    device_surface: str
    ticket_centavos: int
    has_valid_phone: bool
    u_qr: float
    u_pn: float
    u_pn_presend: float
    u_pl: float
    lat_qr: float
    lat_pn: float
    lat_pl: float


def _qr_completion_prob(device_surface: str, ticket_centavos: int) -> float:
    if device_surface == "mobile_inapp_webview":
        return 0.45
    if device_surface == "mobile_browser":
        return 0.84 if ticket_centavos >= 200_000 else 0.54
    return 0.92


def _simulate_pn_stress_policy(
    *,
    policy: Any,
    policy_label: str,
    cohort: list[_PnStressOrder],
    pn_failure_rate: float,
    gross_margin: Decimal,
    codi_var_cost_mxn: Decimal,
    payment_link_fee_mxn: Decimal,
    online_learning: bool,
) -> dict[str, Any]:
    completed_count = 0
    pn_attempts = 0
    breaker_tripped = False
    net_gross_profit = Decimal("0.00")

    for order in cohort:
        ctx = ChannelContext(
            device_surface=order.device_surface,
            ticket_centavos=order.ticket_centavos,
            has_valid_phone=order.has_valid_phone,
            order_flow="post_checkout_pending",
            vertical="electronica_refacciones",
            previous_pn_failures=0,
        )
        decision = policy.select_channel(ctx)
        if getattr(decision, "circuit_breaker_open", False):
            breaker_tripped = True

        selected = decision.selected_channel
        final_channel = selected
        completed = False
        latency = 20.0

        if selected == "PN":
            pn_attempts += 1
            if order.u_pn < pn_failure_rate:
                if order.u_pn_presend < 0.20:
                    if online_learning:
                        policy.record_outcome(ctx, "PN", False, 0.0)
                    final_channel = "QR"
                    qr_prob = _qr_completion_prob(order.device_surface, order.ticket_centavos)
                    completed = order.u_qr < qr_prob
                    latency = order.lat_qr if completed else 300.0
                    if online_learning:
                        policy.record_outcome(ctx, "QR", completed, latency)
                else:
                    completed = False
                    latency = 360.0
                    if online_learning:
                        policy.record_outcome(ctx, "PN", False, latency)
            else:
                completed = True
                latency = order.lat_pn
                if online_learning:
                    policy.record_outcome(ctx, "PN", completed, latency)
        elif selected == "PAYMENT_LINK":
            pl_prob = 0.86 if order.device_surface != "desktop_browser" else 0.88
            completed = order.u_pl < pl_prob
            latency = order.lat_pl if completed else 900.0
            if online_learning:
                policy.record_outcome(ctx, "PAYMENT_LINK", completed, latency)
        else:
            final_channel = "QR"
            qr_prob = _qr_completion_prob(order.device_surface, order.ticket_centavos)
            completed = order.u_qr < qr_prob
            latency = order.lat_qr if completed else 900.0
            if online_learning:
                policy.record_outcome(ctx, "QR", completed, latency)

        if hasattr(policy, "is_pn_circuit_open") and policy.is_pn_circuit_open:
            breaker_tripped = True
        if (
            hasattr(policy, "is_high_ticket_pn_circuit_open")
            and policy.is_high_ticket_pn_circuit_open
        ):
            breaker_tripped = True

        if completed:
            completed_count += 1
            ticket_mxn = Decimal(order.ticket_centavos) / Decimal("100")
            unit_cost = codi_var_cost_mxn + (
                payment_link_fee_mxn if final_channel == "PAYMENT_LINK" else Decimal("0.00")
            )
            net_gross_profit += (ticket_mxn * gross_margin) - unit_cost

    completion_rate_pct = _q2((Decimal(completed_count) / Decimal(len(cohort))) * Decimal("100"))
    return {
        "policy": policy_label,
        "completion_rate_pct": completion_rate_pct,
        "completed_orders": completed_count,
        "pn_attempts": pn_attempts,
        "breaker_tripped": breaker_tripped,
        "net_gross_profit_mxn": _q2(net_gross_profit),
    }


def run_pn_failure_stress_sweep(
    *,
    seed: int = 20261214,
    pn_failure_rates: tuple[float, ...] = (0.05, 0.15, 0.25, 0.40, 0.60),
    orders_per_level: int = 100,
    gross_margin: Decimal = Decimal("0.40"),
    codi_var_cost_mxn: Decimal = CODI_VAR_COST_MXN,
    payment_link_fee_mxn: Decimal = Decimal("0.00"),
) -> dict[str, Any]:
    """Surface 4: Bank PN failure stress sweep across AlwaysQR, StaticMobilePN, and V3 AdaptiveCodiPolicy."""
    if orders_per_level <= 0:
        raise ValueError("orders_per_level must be positive")

    ticket_choices_mxn = (350, 500, 886, 1_500, 2_500, 5_000, 10_000)
    rows: list[dict[str, Any]] = []

    for rate in pn_failure_rates:
        rng = random.Random(seed + round(rate * 10_000) * 193)
        cohort: list[_PnStressOrder] = []
        for _ in range(orders_per_level):
            surface = rng.choices(
                ("mobile_inapp_webview", "mobile_browser", "desktop_browser"),
                weights=(0.40, 0.35, 0.25),
                k=1,
            )[0]
            ticket_mxn = rng.choice(ticket_choices_mxn)
            cohort.append(
                _PnStressOrder(
                    device_surface=surface,
                    ticket_centavos=ticket_mxn * 100,
                    has_valid_phone=(rng.random() < 0.85),
                    u_qr=rng.random(),
                    u_pn=rng.random(),
                    u_pn_presend=rng.random(),
                    u_pl=rng.random(),
                    lat_qr=float(rng.randint(12, 48)),
                    lat_pn=float(rng.randint(6, 18)),
                    lat_pl=float(rng.randint(18, 42)),
                )
            )

        v3_settings = Settings(
            enable_3arm_routing=True,
            bandit_gross_margin=float(gross_margin),
            bandit_reference_psp_fee_mxn=8.12,
            bandit_d_star_tighten_threshold=0.02,
        )
        adap_policy = AdaptiveCodiPolicy.from_settings(
            v3_settings,
            bandit_kwargs={"min_exploration_pulls": 1},
        )
        # Pre-calibrate 3-arm posteriors on 60 baseline normal orders (5% PN failure) before stress wave.
        warmup_rng = random.Random(seed + 77_003)
        warmup_cohort: list[_PnStressOrder] = [
            _PnStressOrder(
                device_surface=warmup_rng.choices(
                    ("mobile_inapp_webview", "mobile_browser", "desktop_browser"),
                    weights=(0.40, 0.35, 0.25),
                    k=1,
                )[0],
                ticket_centavos=warmup_rng.choice(ticket_choices_mxn) * 100,
                has_valid_phone=(warmup_rng.random() < 0.85),
                u_qr=warmup_rng.random(),
                u_pn=warmup_rng.random(),
                u_pn_presend=warmup_rng.random(),
                u_pl=warmup_rng.random(),
                lat_qr=float(warmup_rng.randint(12, 48)),
                lat_pn=float(warmup_rng.randint(6, 18)),
                lat_pl=float(warmup_rng.randint(18, 42)),
            )
            for _ in range(60)
        ]
        _simulate_pn_stress_policy(
            policy=adap_policy,
            policy_label="warmup",
            cohort=warmup_cohort,
            pn_failure_rate=0.05,
            gross_margin=gross_margin,
            codi_var_cost_mxn=codi_var_cost_mxn,
            payment_link_fee_mxn=payment_link_fee_mxn,
            online_learning=True,
        )
        adap_policy.reset_circuit_breaker()

        qr_res = _simulate_pn_stress_policy(
            policy=AlwaysQRPolicy(),
            policy_label="AlwaysQR",
            cohort=cohort,
            pn_failure_rate=rate,
            gross_margin=gross_margin,
            codi_var_cost_mxn=codi_var_cost_mxn,
            payment_link_fee_mxn=payment_link_fee_mxn,
            online_learning=False,
        )
        pn_res = _simulate_pn_stress_policy(
            policy=StaticMobilePNPolicy(),
            policy_label="StaticMobilePN",
            cohort=cohort,
            pn_failure_rate=rate,
            gross_margin=gross_margin,
            codi_var_cost_mxn=codi_var_cost_mxn,
            payment_link_fee_mxn=payment_link_fee_mxn,
            online_learning=False,
        )
        adap_res = _simulate_pn_stress_policy(
            policy=adap_policy,
            policy_label="AdaptiveCodiPolicyV3",
            cohort=cohort,
            pn_failure_rate=rate,
            gross_margin=gross_margin,
            codi_var_cost_mxn=codi_var_cost_mxn,
            payment_link_fee_mxn=payment_link_fee_mxn,
            online_learning=True,
        )

        qr_profit = qr_res["net_gross_profit_mxn"]
        pn_profit = pn_res["net_gross_profit_mxn"]
        rate_pct = _q2(Decimal(str(rate)) * Decimal("100"))

        for res in (qr_res, pn_res, adap_res):
            profit = res["net_gross_profit_mxn"]
            rows.append(
                {
                    "pn_failure_rate": _q2(Decimal(str(rate))),
                    "pn_failure_rate_pct": rate_pct,
                    "policy": res["policy"],
                    "completion_rate_pct": res["completion_rate_pct"],
                    "completed_orders": res["completed_orders"],
                    "pn_attempts": res["pn_attempts"],
                    "breaker_tripped": res["breaker_tripped"],
                    "net_gross_profit_mxn": profit,
                    "profit_preserved_vs_static_pn_mxn": _q2(profit - pn_profit),
                    "profit_preserved_vs_always_qr_mxn": _q2(profit - qr_profit),
                }
            )

    return {
        "seed": seed,
        "orders_per_level": orders_per_level,
        "gross_margin": _q2(gross_margin),
        "codi_var_cost_mxn": _q2(codi_var_cost_mxn),
        "payment_link_fee_mxn": _q2(payment_link_fee_mxn),
        "pn_failure_rates": [str(_q2(Decimal(str(r)))) for r in pn_failure_rates],
        "rows": rows,
    }


def _fmt_opt(val: float | Decimal | None, suffix: str = "") -> str:
    if val is None:
        return "N/A"
    return f"{val}{suffix}"


def _print_sensitivity_tables(report: dict[str, Any]) -> None:
    print(f"=== Shopify-CoDi V3 Deterministic Sensitivity Engine (seed={report['seed']}, currency=MXN) ===")

    if "tco" in report:
        print()
        print("Surface 1 · Architecture & Scale TCO (MXN / store / month):")
        header = (
            f"{'Ord/Mo':>7} | {'Stores':>6} | {'V1 AWS':>10} | {'V2 AWS':>10} | {'V3 AWS':>10} | "
            f"{'V1 Full TCO':>12} | {'V2 Full TCO':>12} | {'V3 Full TCO':>12} | {'V3 vs V2':>10}"
        )
        print(header)
        print("-" * len(header))
        for cell in report["tco"]["comparison_cells"]:
            print(
                f"{cell['orders_per_store_month']:>7} | "
                f"{cell['store_count']:>6} | "
                f"MXN {str(cell['v1_aws_mxn']):>6} | "
                f"MXN {str(cell['v2_aws_per_store_mxn']):>6} | "
                f"MXN {str(cell['v3_aws_per_store_mxn']):>6} | "
                f"MXN {str(cell['v1_full_tco_mxn']):>8} | "
                f"MXN {str(cell['v2_full_tco_per_store_mxn']):>8} | "
                f"MXN {str(cell['v3_full_tco_per_store_mxn']):>8} | "
                f"MXN {str(cell['v3_vs_v2_tco_savings_per_store_mxn']):>6}"
            )

    if "d_star" in report:
        print()
        print("Surface 2 · Ticket x Gross Margin x PSP d* Break-Even Surface (M = 0.40 highlight):")
        header = (
            f"{'Ticket':>10} | {'Tier':<12} | {'Comparator':<46} | "
            f"{'PSP Fee':>10} | {'Net Sav':>10} | {'d* (%)':>8}"
        )
        print(header)
        print("-" * len(header))
        for row in report["d_star"]["rows"]:
            if row["gross_margin"] == Decimal("0.40"):
                d_str = "N/A" if row["d_star_pct"] is None else f"{row['d_star_pct']}%"
                print(
                    f"MXN {str(row['ticket_mxn']):>6} | "
                    f"{row['regulatory_tier']:<12} | "
                    f"{row['comparator_label']:<46} | "
                    f"MXN {str(row['psp_fee_mxn']):>6} | "
                    f"MXN {str(row['net_fee_savings_mxn']):>6} | "
                    f"{d_str:>8}"
                )

    if "burst" in report:
        print()
        print("Surface 3 · Webhook Loss & Flash-Sale Burst Concurrency Sweep (V2 vs V3 Coalescing):")
        header = (
            f"{'Drop%':>6} | {'Burst':>5} | {'V2 GETs':>8} | {'V3 GETs':>8} | "
            f"{'Saved':>7} | {'Red%':>7} | {'Drops':>5} | "
            f"{'V2 P50/P95':>13} | {'V3 P50/P95':>13} | {'Safe':>5}"
        )
        print(header)
        print("-" * len(header))
        for cell in report["burst"]["cells"]:
            v2_lat = f"{_fmt_opt(cell['v2_p50_latency_s'], 's')}/{_fmt_opt(cell['v2_p95_latency_s'], 's')}"
            v3_lat = f"{_fmt_opt(cell['v3_p50_latency_s'], 's')}/{_fmt_opt(cell['v3_p95_latency_s'], 's')}"
            print(
                f"{str(cell['dropped_webhook_rate']):>6} | "
                f"{cell['burst_size']:>5} | "
                f"{cell['v2_pey_get_calls']:>8} | "
                f"{cell['v3_pey_get_calls']:>8} | "
                f"{cell['api_calls_saved']:>7} | "
                f"{str(cell['api_call_reduction_pct']):>6}% | "
                f"{cell['dropped_webhook_count']:>5} | "
                f"{v2_lat:>13} | "
                f"{v3_lat:>13} | "
                f"{'OK' if cell['zero_double_credits'] else 'FAIL':>5}"
            )

    if "pn_stress" in report:
        print()
        print("Surface 4 · Bank PN Failure Stress Sweep (N=100/level, M=0.40, CoDi var=MXN 1.44):")
        header = (
            f"{'PNFail%':>7} | {'Policy':<20} | {'Comp%':>7} | {'PN Att':>6} | "
            f"{'Breaker':>7} | {'Net Gross Profit':>17} | {'vs StaticPN':>13} | {'vs AlwaysQR':>13}"
        )
        print(header)
        print("-" * len(header))
        for row in report["pn_stress"]["rows"]:
            print(
                f"{str(row['pn_failure_rate_pct']):>6}% | "
                f"{row['policy']:<20} | "
                f"{str(row['completion_rate_pct']):>6}% | "
                f"{row['pn_attempts']:>6} | "
                f"{'OPEN' if row['breaker_tripped'] else 'CLOSED':>7} | "
                f"MXN {str(row['net_gross_profit_mxn']):>13} | "
                f"MXN {str(row['profit_preserved_vs_static_pn_mxn']):>9} | "
                f"MXN {str(row['profit_preserved_vs_always_qr_mxn']):>9}"
            )


def run_sensitivity_suite(
    *,
    seed: int = 20261214,
    surface: str = "all",
    output_json: Path | None = None,
) -> dict[str, Any]:
    """Run requested sensitivity surfaces deterministically."""
    if surface not in {"all", "tco", "d_star", "burst", "pn_stress"}:
        raise ValueError(f"Unsupported surface {surface!r}")

    report: dict[str, Any] = {"seed": seed, "currency": "MXN", "surface": surface}
    if surface in {"all", "tco"}:
        report["tco"] = compute_tco_sensitivity_surface()
    if surface in {"all", "d_star"}:
        report["d_star"] = compute_d_star_sensitivity_surface()
    if surface in {"all", "burst"}:
        report["burst"] = run_burst_concurrency_sweep(seed=seed)
    if surface in {"all", "pn_stress"}:
        report["pn_stress"] = run_pn_failure_stress_sweep(seed=seed)

    if output_json is not None:
        output_json.parent.mkdir(parents=True, exist_ok=True)
        output_json.write_text(
            json.dumps(report, indent=2, sort_keys=True, default=_json_default) + "\n",
            encoding="utf-8",
        )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run deterministic Decimal sensitivity sweeps across TCO, d*, Burst, and PN Stress."
    )
    parser.add_argument("--seed", type=int, default=20261214)
    parser.add_argument("--format", choices=("table", "json"), default="table")
    parser.add_argument(
        "--surface",
        choices=("all", "tco", "d_star", "burst", "pn_stress"),
        default="all",
    )
    parser.add_argument("--output-json", type=Path, default=None)
    args = parser.parse_args(argv)

    report = run_sensitivity_suite(
        seed=args.seed,
        surface=args.surface,
        output_json=args.output_json,
    )
    if args.format == "json":
        print(json.dumps(report, indent=2, sort_keys=True, default=_json_default))
    else:
        _print_sensitivity_tables(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
