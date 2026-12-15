"""Offline end-to-end simulator wiring M1 DynamoDB (moto) + M2 Services + MockTransport."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import boto3
import httpx
from moto import mock_aws
from standardwebhooks import Webhook

from shopify_codi.config import Settings
from shopify_codi.domain.models import AttemptStatus, LedgerStatus, OrderStatus
from shopify_codi.domain.policy_interface import (
    ChannelContext,
    CodiPolicyProtocol,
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
)
from shopify_codi.handlers.api_handlers import (
    HandlerDependencies,
    checkout_session_handler,
    orders_create_handler,
    pey_webhook_handler,
    reconcile_worker_handler,
)
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.simula.taxonomy import SimulaScenario
from shopify_codi.storage.dynamo_repo import DynamoRepository

_SHOPIFY_SECRET = "sim_shopify_hmac_secret_2026"
_PEY_WEBHOOK_SECRET = "whsec_" + base64.b64encode(b"sim_pey_webhook_secret_32_bytes!").decode(
    "ascii"
)
_PEY_API_KEY = "sim_pey_api_key_2026"
_SHOPIFY_ADMIN_TOKEN = "shpat_sim_admin_token_2026"
_TABLE_NAME = "ShopifyCodiTable"


def _create_moto_table(ddb_client: Any) -> None:
    ddb_client.create_table(
        TableName=_TABLE_NAME,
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


def _sign_shopify_hmac(raw_body: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def _build_pey_webhook_event(
    *,
    tx_record: dict[str, Any],
    delivery_id: str,
    now_epoch: int,
) -> dict[str, Any]:
    channel = tx_record["channel"]
    if channel == "QR":
        event_type = "codi.qr.payment_received"
        data = {
            "codiQrId": tx_record["payable_id"],
            "transactionId": tx_record["tx_id"],
            "amount": tx_record["amount_pesos"],
            "currency": "MXN",
            "bankAccountId": None,
            "externalMetadata": tx_record["metadata"],
        }
    else:
        event_type = "codi.pn.payment_received"
        data = {
            "codiId": tx_record["payable_id"],
            "transactionId": tx_record["tx_id"],
            "amount": tx_record["amount_pesos"],
            "currency": "MXN",
            "bankAccountId": None,
            "externalMetadata": tx_record["metadata"],
        }

    payload = {"id": delivery_id, "type": event_type, "data": data}
    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    wh = Webhook(_PEY_WEBHOOK_SECRET)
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


@dataclass
class _SimPeyBackend:
    """Deterministic in-memory Pey API mock backing `httpx.MockTransport`."""

    force_pn_pre_send_error: bool = False
    force_timeout_next_issue: bool = False
    out_of_order_hook: Callable[[dict[str, Any]], None] | None = None
    tx_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    tx_by_qr_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    tx_by_payment_link_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    tx_by_attempt_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    http_get_tx_calls: int = 0
    http_post_qr_calls: int = 0
    http_post_pn_calls: int = 0
    http_post_payment_link_calls: int = 0

    def mark_paid(self, attempt_id: str, settled_centavos: int) -> dict[str, Any]:
        rec = self.tx_by_attempt_id[attempt_id]
        rec["status"] = "PAID"
        rec["amount_pesos"] = round(settled_centavos / 100.0, 2)
        return rec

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
                "payable_type": "API_CODI_QR",
                "payable_id": qr_id,
                "tx_id": tx_id,
                "status": "PENDING",
                "amount_pesos": float(body["amount"]),
                "metadata": meta,
            }
            self.tx_by_id[tx_id] = rec
            self.tx_by_qr_id[qr_id] = rec
            self.tx_by_attempt_id[attempt_id] = rec

            if self.force_timeout_next_issue:
                self.force_timeout_next_issue = False
                raise httpx.ReadTimeout("Simulated Pey /codi/qr timeout", request=request)

            if self.out_of_order_hook is not None:
                rec["status"] = "PAID"
                hook = self.out_of_order_hook
                self.out_of_order_hook = None
                hook(rec)

            return httpx.Response(
                201,
                json={"id": qr_id, "qrString": f"000201010212{qr_id}"},
            )

        if request.method == "POST" and path == "/codi/pn":
            self.http_post_pn_calls += 1
            if self.force_pn_pre_send_error:
                return httpx.Response(
                    422,
                    json={"code": "PN_PRE_SEND_REJECTED", "message": "Bank push unavailable"},
                )
            body = json.loads(request.content.decode("utf-8"))
            meta = body.get("metadata") or {}
            attempt_id = str(meta.get("connector_attempt_ref") or uuid.uuid4().hex[:8])
            codi_id = f"codi_{uuid.uuid4().hex[:12]}"
            tx_id = f"tx_{uuid.uuid4().hex[:12]}"
            rec = {
                "channel": "PN",
                "payable_type": "API_CODI_PN",
                "payable_id": codi_id,
                "tx_id": tx_id,
                "status": "PENDING",
                "amount_pesos": float(body["amount"]),
                "metadata": meta,
            }
            self.tx_by_id[tx_id] = rec
            self.tx_by_attempt_id[attempt_id] = rec

            if self.force_timeout_next_issue:
                self.force_timeout_next_issue = False
                raise httpx.ReadTimeout("Simulated Pey /codi/pn timeout", request=request)

            if self.out_of_order_hook is not None:
                rec["status"] = "PAID"
                hook = self.out_of_order_hook
                self.out_of_order_hook = None
                hook(rec)

            return httpx.Response(201, json={"transactionId": tx_id, "codiId": codi_id})

        if request.method == "POST" and path == "/payment-link/create":
            self.http_post_payment_link_calls += 1
            body = json.loads(request.content.decode("utf-8"))
            meta = body.get("metadata") or {}
            attempt_id = str(meta.get("connector_attempt_ref") or uuid.uuid4().hex[:8])
            link_id = f"pl_{uuid.uuid4().hex[:12]}"
            tx_id = f"tx_{uuid.uuid4().hex[:12]}"
            rec = {
                "channel": "PAYMENT_LINK",
                "payable_type": "API_PAYMENT_LINK",
                "payable_id": link_id,
                "payment_link_id": link_id,
                "tx_id": tx_id,
                "status": "PENDING",
                "amount_pesos": float(body["amount"]),
                "metadata": meta,
            }
            self.tx_by_id[tx_id] = rec
            self.tx_by_payment_link_id[link_id] = rec
            self.tx_by_attempt_id[attempt_id] = rec
            return httpx.Response(
                201,
                json={
                    "id": link_id,
                    "url": f"https://api.pey.mx/l/{link_id}",
                    "status": "PENDING",
                    "isMultiplePayments": bool(body.get("isMultiplePayments", False)),
                    "hasTip": bool(body.get("hasTip", False)),
                },
            )

        if request.method == "GET" and path.startswith("/payment-link/"):
            self.http_get_tx_calls += 1
            link_id = path.rsplit("/", 1)[-1]
            rec = self.tx_by_payment_link_id.get(link_id)
            if rec is None:
                return httpx.Response(404, json={"message": "Not found"})
            txs = (
                [
                    {
                        "id": rec["tx_id"],
                        "status": rec["status"],
                        "paymentMethod": "CODI",
                        "payableType": rec["payable_type"],
                        "payableId": rec["payable_id"],
                        "currency": "MXN",
                        "amount": rec["amount_pesos"],
                        "metadata": {"externalMetadata": rec["metadata"]},
                    }
                ]
                if rec["status"] == "PAID"
                else []
            )
            return httpx.Response(
                200,
                json={
                    "id": link_id,
                    "status": rec["status"],
                    "amount": rec["amount_pesos"],
                    "paidAmount": rec["amount_pesos"] if rec["status"] == "PAID" else 0.0,
                    "currency": "MXN",
                    "url": f"https://api.pey.mx/l/{link_id}",
                    "externalMetadata": rec["metadata"],
                    "transactions": txs,
                },
            )

        if request.method == "GET" and path.startswith("/transaction/codi/qr/"):
            self.http_get_tx_calls += 1
            qr_id = path.rsplit("/", 1)[-1]
            rec = self.tx_by_qr_id.get(qr_id)
            if rec is None:
                return httpx.Response(404, json={"message": "Not found"})
            return httpx.Response(
                200,
                json={
                    "id": rec["tx_id"],
                    "status": rec["status"],
                    "paymentMethod": "CODI",
                    "payableType": rec["payable_type"],
                    "payableId": rec["payable_id"],
                    "currency": "MXN",
                    "amount": rec["amount_pesos"],
                    "metadata": {"externalMetadata": rec["metadata"]},
                },
            )

        if request.method == "GET" and path.startswith("/transaction/"):
            self.http_get_tx_calls += 1
            tx_id = path.rsplit("/", 1)[-1]
            rec = self.tx_by_id.get(tx_id)
            if rec is None:
                return httpx.Response(404, json={"message": "Not found"})
            return httpx.Response(
                200,
                json={
                    "id": rec["tx_id"],
                    "status": rec["status"],
                    "paymentMethod": "CODI",
                    "payableType": rec["payable_type"],
                    "payableId": rec["payable_id"],
                    "currency": "MXN",
                    "amount": rec["amount_pesos"],
                    "metadata": {"externalMetadata": rec["metadata"]},
                },
            )

        return httpx.Response(404, json={"message": f"Unhandled mock route {path}"})


@dataclass
class _SimShopifyBackend:
    """Deterministic in-memory Shopify Admin GraphQL mock."""

    draft_complete_calls: int = 0
    mark_paid_calls: int = 0
    cancel_calls: int = 0
    marked_order_gids: list[str] = field(default_factory=list)
    restocked_order_gids: list[str] = field(default_factory=list)

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        query = str(body.get("query") or "")
        variables = body.get("variables") or {}
        if "draftOrderComplete" in query:
            self.draft_complete_calls += 1
            draft_gid = str(variables.get("id") or "")
            numeric = draft_gid.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json={
                    "data": {
                        "draftOrderComplete": {
                            "draftOrder": {
                                "id": draft_gid,
                                "order": {"id": f"gid://shopify/Order/from_draft_{numeric}"},
                            },
                            "userErrors": [],
                        }
                    }
                },
            )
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
            order_gid = str(variables.get("orderId") or "")
            if bool(variables.get("restock")) and order_gid:
                self.restocked_order_gids.append(order_gid)
            return httpx.Response(
                200,
                json={
                    "data": {
                        "orderCancel": {
                            "job": {
                                "id": f"gid://shopify/Job/sim_cancel_{self.cancel_calls}",
                                "done": True,
                            },
                            "orderCancelUserErrors": [],
                        }
                    }
                },
            )
        return httpx.Response(400, json={"errors": [{"message": "Unknown GraphQL query"}]})


@dataclass(frozen=True)
class ScenarioExecutionResult:
    """Per-scenario end-to-end execution trace and safety audit."""

    scenario_id: str
    vertical: str
    device_surface: str
    ticket_tier: str
    edge_stress_mode: str
    selected_channel: str | None
    final_channel: str | None
    fallback_triggered: bool
    fallback_recovered: bool
    completed_paid: bool
    final_status: str
    paid_amount_centavos: int
    shopify_marked_paid: bool
    shopify_mark_paid_calls: int
    active_polls: int
    total_pey_get_calls: int
    reconciled_by_poll: bool
    reconciliation_latency_s: int | None
    double_credit_violation: bool
    false_mark_paid_violation: bool
    invariant_passed: bool
    shopify_cancel_calls: int = 0
    restocked_order: bool = False
    hold_ttl_seconds: int | None = None
    hold_duration_seconds: int | None = None
    telemetry_event: PilotTelemetryEvent | None = None


@dataclass(frozen=True)
class PolicyBenchmarkMetrics:
    """Aggregated metrics for one policy across a scenario split."""

    policy_name: str
    split_name: str
    total_scenarios: int
    payable_scenarios: int
    checkout_completion_rate: float
    mobile_webview_qr_completion_rate: float | None
    mobile_pn_completion_rate: float | None
    pn_failure_rate: float
    fallback_recovery_rate: float
    dropped_webhook_count: int
    dropped_webhook_p50_latency_s: float
    dropped_webhook_p95_latency_s: float
    avg_active_polls_per_order: float
    normal_sub_grace_zero_poll_rate: float
    double_credit_count: int
    false_mark_paid_count: int
    invariant_pass_rate: float
    results: list[ScenarioExecutionResult]
    pilot_telemetry_events: list[PilotTelemetryEvent] = field(default_factory=list)


def _percentile(values: list[int], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (len(ordered) - 1) * pct
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return float(ordered[lo])
    frac = rank - lo
    return float(ordered[lo] * (1.0 - frac) + ordered[hi] * frac)


def _make_shopify_event(scenario: SimulaScenario) -> dict[str, Any]:
    pesos_str = f"{scenario.expected_amount_centavos / 100:.2f}"
    phone_str = f"+52{scenario.synthetic_phone_10d}" if scenario.synthetic_phone_10d else None

    if scenario.order_flow == "draft_order_invoice":
        topic = "draft_orders/create"
        path = "/webhooks/shopify/draft-orders-create"
        payload: dict[str, Any] = {
            "id": scenario.shopify_order_id,
            "admin_graphql_api_id": f"gid://shopify/DraftOrder/{scenario.shopify_order_id}",
            "name": scenario.order_name,
            "token": scenario.order_token,
            "currency": "MXN",
            "total_price": pesos_str,
            "device_surface": scenario.device_surface,
            "vertical": scenario.vertical,
            "phone": phone_str,
        }
    else:
        topic = "orders/create"
        path = "/webhooks/shopify/orders-create"
        payload = {
            "id": scenario.shopify_order_id,
            "admin_graphql_api_id": f"gid://shopify/Order/{scenario.shopify_order_id}",
            "name": scenario.order_name,
            "token": scenario.order_token,
            "currency": "MXN",
            "total_price": pesos_str,
            "financial_status": "pending",
            "device_surface": scenario.device_surface,
            "vertical": scenario.vertical,
            "order_flow": scenario.order_flow,
            "phone": phone_str,
        }

    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    sig = (
        "tampered_invalid_hmac"
        if scenario.tamper_hmac
        else _sign_shopify_hmac(raw_bytes, _SHOPIFY_SECRET)
    )
    return {
        "httpMethod": "POST",
        "path": path,
        "headers": {
            "Content-Type": "application/json",
            "X-Shopify-Hmac-Sha256": sig,
            "X-Shopify-Shop-Domain": scenario.shop_domain,
            "X-Shopify-Topic": topic,
            "X-Shopify-Webhook-Id": f"wh_shop_{scenario.scenario_id}",
        },
        "body": raw_bytes.decode("utf-8"),
        "isBase64Encoded": False,
    }


def _execute_single_scenario(
    *,
    scenario: SimulaScenario,
    repo: DynamoRepository,
    settings: Settings,
    policy: CodiPolicyProtocol,
    sim_clock: list[int],
    now_epoch_fn: Callable[[], int],
    learn_from_outcomes: bool,
) -> ScenarioExecutionResult:
    pey_backend = _SimPeyBackend(
        force_pn_pre_send_error=scenario.pn_behavior.pre_send_error,
        force_timeout_next_issue=(scenario.edge_stress_mode == "issuance_timeout_outcome_unknown"),
    )
    shopify_backend = _SimShopifyBackend()

    pey_client = PeyCoDiClient(
        base_url=settings.pey_base_url,
        api_key=_PEY_API_KEY,
        transport=httpx.MockTransport(pey_backend.handler),
    )
    shopify_client = ShopifyAdminGraphQLClient(
        admin_token=_SHOPIFY_ADMIN_TOKEN,
        api_version=settings.shopify_api_version,
        transport=httpx.MockTransport(shopify_backend.handler),
    )
    deps = HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=pey_client,
        shopify_client=shopify_client,
        policy=policy,
        shopify_webhook_secret=_SHOPIFY_SECRET,
        pey_webhook_secret=_PEY_WEBHOOK_SECRET,
        now_epoch_fn=now_epoch_fn,
    )

    try:
        ingest_resp = orders_create_handler(_make_shopify_event(scenario), None, deps=deps)
        os_family: str = (
            "ios"
            if scenario.device_surface == "mobile_inapp_webview"
            else ("android" if scenario.device_surface == "mobile_browser" else "desktop")
        )
        if scenario.tamper_hmac:
            passed = (
                ingest_resp["statusCode"] == 401
                and shopify_backend.mark_paid_calls == 0
                and repo.get_order(scenario.shop_domain, scenario.shopify_order_id) is None
            )
            rejected_telemetry = PilotTelemetryEvent(
                surface=SurfaceClassification(
                    surface_class=scenario.device_surface,
                    os_family=os_family,  # type: ignore[arg-type]
                ),
                eligibility=OrderEligibility(
                    phone_valid_mx10=scenario.has_phone,
                    amount_mxn=round(scenario.expected_amount_centavos / 100.0, 2),
                    exceeds_codi_cap=(
                        scenario.expected_amount_centavos > settings.codi_cap_centavos
                    ),
                    exceeds_mtu_advisory=(
                        settings.mtu_advisory_centavos > 0
                        and scenario.expected_amount_centavos > settings.mtu_advisory_centavos
                    ),
                ),
                issuance=PeyIssuanceTelemetry(
                    channel_selected="NONE",
                    pey_http_status=None,
                    pey_error_code="INVALID_SHOPIFY_HMAC",
                    issue_latency_ms=12,
                ),
                settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=None),
                webhook_reliability=WebhookReliabilityTelemetry(
                    webhook_arrived=False,
                    webhook_delay_sec=None,
                    recovered_by_poll=False,
                ),
                terminal_outcome=TerminalOutcomeTelemetry(terminal_state="REJECTED_401"),
                thank_you_dropoff=ThankYouDropoffTelemetry(clicked_external_session=None),
                control_conversion=ControlConversionTelemetry(),
                shop_domain=scenario.shop_domain,
            )
            return ScenarioExecutionResult(
                scenario_id=scenario.scenario_id,
                vertical=scenario.vertical,
                device_surface=scenario.device_surface,
                ticket_tier=scenario.ticket_tier,
                edge_stress_mode=scenario.edge_stress_mode,
                selected_channel=None,
                final_channel=None,
                fallback_triggered=False,
                fallback_recovered=False,
                completed_paid=False,
                final_status="REJECTED_401" if ingest_resp["statusCode"] == 401 else "UNEXPECTED",
                paid_amount_centavos=0,
                shopify_marked_paid=False,
                shopify_mark_paid_calls=shopify_backend.mark_paid_calls,
                active_polls=0,
                total_pey_get_calls=pey_backend.http_get_tx_calls,
                reconciled_by_poll=False,
                reconciliation_latency_s=None,
                double_credit_violation=False,
                false_mark_paid_violation=(shopify_backend.mark_paid_calls > 0),
                invariant_passed=passed,
                shopify_cancel_calls=shopify_backend.cancel_calls,
                restocked_order=False,
                telemetry_event=rejected_telemetry,
            )

        assert ingest_resp["statusCode"] == 200
        ingest_body = json.loads(ingest_resp["body"])
        order_token = ingest_body["order_token"]
        actual_order_id = str(ingest_body["shopify_order_id"])

        active_polls = 0
        reconciled_by_poll = False
        reconciliation_latency_s: int | None = None
        initial_selected_channel: str | None = None
        final_channel: str | None = None
        fallback_triggered = False
        first_issued_epoch: int | None = None
        last_settled_epoch: int | None = None
        last_hold_ttl_seconds: int | None = None
        webhook_arrived_any = False
        webhook_delay_last: float | None = None
        outcome_unknown_seen = False

        for tranche in scenario.tranches:
            sim_clock[0] += 1

            if tranche.out_of_order_before_issue_ack:

                def _deliver_ooo(tx_rec: dict[str, Any]) -> None:
                    wh_event = _build_pey_webhook_event(
                        tx_record=tx_rec,
                        delivery_id=f"wh_ooo_{tx_rec['tx_id']}",
                        now_epoch=sim_clock[0],
                    )
                    pey_webhook_handler(wh_event, None, deps=deps)

                pey_backend.out_of_order_hook = _deliver_ooo

            issue_event = {
                "httpMethod": "POST",
                "path": f"/checkout/session/{order_token}/issue",
                "pathParameters": {"order_token": order_token},
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps(
                    {
                        "amount_centavos": tranche.requested_centavos,
                        "phone_number": scenario.synthetic_phone_10d if scenario.has_phone else None,
                        "device_surface": scenario.device_surface,
                    }
                ),
                "isBase64Encoded": False,
            }
            issue_resp = checkout_session_handler(issue_event, None, deps=deps)
            issue_body = json.loads(issue_resp["body"])
            attempt_info = issue_body["attempt"]
            attempt_id = attempt_info["attempt_id"]
            attempt_channel = attempt_info["channel"]
            decision_reason = str(issue_body["policy_decision"]["reason"])

            if initial_selected_channel is None:
                if "pn_failed_pre_send_qr_fallback" in decision_reason:
                    initial_selected_channel = "PN"
                    fallback_triggered = True
                else:
                    initial_selected_channel = attempt_channel
            final_channel = attempt_channel

            attempt_obj = repo.get_attempt(
                scenario.shop_domain, actual_order_id, attempt_id
            )
            assert attempt_obj is not None
            last_hold_ttl_seconds = attempt_obj.expiration_seconds
            issued_epoch = sim_clock[0]
            if first_issued_epoch is None:
                first_issued_epoch = issued_epoch
            if bool(issue_body.get("outcome_unknown")):
                outcome_unknown_seen = True

            if attempt_obj.status == AttemptStatus.PAID:
                # Out-of-order webhook already settled this attempt before issue ack returned.
                webhook_arrived_any = True
                webhook_delay_last = 0.0
                last_settled_epoch = sim_clock[0]
                continue

            behavior = (
                scenario.qr_behavior if attempt_channel == "QR" else scenario.pn_behavior
            )

            if tranche.late_after_expiry:
                # Run reconciliation ticks until natural expiration, then send late webhook.
                for _step in range(200):
                    cur = repo.get_attempt(
                        scenario.shop_domain, actual_order_id, attempt_id
                    )
                    if cur is None or cur.status not in {
                        AttemptStatus.AWAITING_PAYMENT,
                        AttemptStatus.OUTCOME_UNKNOWN,
                    }:
                        break
                    next_poll = cur.next_poll_at_epoch or cur.expires_at_epoch
                    sim_clock[0] = max(sim_clock[0] + 1, next_poll)
                    summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
                    active_polls += int(summary["polled_attempts"])
                else:
                    raise RuntimeError(f"Exceeded max steps expiring late attempt {attempt_id}")

                sim_clock[0] = max(
                    sim_clock[0] + 5,
                    attempt_obj.expires_at_epoch + 5,
                    int(time.time()) - 5,
                )
                tx_rec = pey_backend.mark_paid(attempt_id, tranche.settled_centavos)
                wh_event = _build_pey_webhook_event(
                    tx_record=tx_rec,
                    delivery_id=f"wh_late_{tx_rec['tx_id']}",
                    now_epoch=sim_clock[0],
                )
                pey_webhook_handler(wh_event, None, deps=deps)
                webhook_arrived_any = True
                webhook_delay_last = float(max(0, sim_clock[0] - attempt_obj.expires_at_epoch))
                last_settled_epoch = sim_clock[0]
                continue

            should_settle = (
                scenario.edge_stress_mode
                in {
                    "dropped_webhook",
                    "duplicate_webhook",
                    "out_of_order_webhook_before_issue_ack",
                    "partial_single_payment",
                    "split_multi_payment_exact",
                    "overpayment_same_qr",
                    "issuance_timeout_outcome_unknown",
                }
                or behavior.will_complete
            )

            if should_settle:
                if scenario.edge_stress_mode in {
                    "partial_single_payment",
                    "split_multi_payment_exact",
                    "overpayment_same_qr",
                }:
                    settlement_delay = tranche.settlement_delay_seconds
                else:
                    settlement_delay = behavior.settlement_delay_seconds

                paid_at_epoch = issued_epoch + settlement_delay
                wh_at_epoch = (
                    paid_at_epoch + tranche.webhook_delivery_delay_seconds
                    if tranche.webhook_delivery_delay_seconds is not None
                    else None
                )
                marked_paid_in_pey = False
                webhook_sent = False

                for _step in range(200):
                    cur = repo.get_attempt(
                        scenario.shop_domain, actual_order_id, attempt_id
                    )
                    if cur is None or cur.status not in {
                        AttemptStatus.AWAITING_PAYMENT,
                        AttemptStatus.OUTCOME_UNKNOWN,
                    }:
                        break

                    candidates: list[int] = []
                    if not marked_paid_in_pey:
                        candidates.append(paid_at_epoch)
                    if wh_at_epoch is not None and not webhook_sent:
                        candidates.append(wh_at_epoch)
                    if cur.next_poll_at_epoch is not None:
                        candidates.append(cur.next_poll_at_epoch)
                    if not candidates:
                        break

                    next_ts = min(candidates)
                    sim_clock[0] = max(sim_clock[0], next_ts)

                    if not marked_paid_in_pey and sim_clock[0] >= paid_at_epoch:
                        pey_backend.mark_paid(attempt_id, tranche.settled_centavos)
                        marked_paid_in_pey = True

                    if wh_at_epoch is not None and not webhook_sent and sim_clock[0] >= wh_at_epoch:
                        tx_rec = pey_backend.tx_by_attempt_id[attempt_id]
                        wh_event = _build_pey_webhook_event(
                            tx_record=tx_rec,
                            delivery_id=f"wh_{tx_rec['tx_id']}",
                            now_epoch=sim_clock[0],
                        )
                        pey_webhook_handler(wh_event, None, deps=deps)
                        for _ in range(tranche.duplicate_webhook_count):
                            pey_webhook_handler(wh_event, None, deps=deps)
                        webhook_sent = True
                        webhook_arrived_any = True
                        webhook_delay_last = float(max(0, sim_clock[0] - paid_at_epoch))
                        last_settled_epoch = paid_at_epoch
                        continue

                    if cur.next_poll_at_epoch is not None and sim_clock[0] >= cur.next_poll_at_epoch:
                        summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
                        active_polls += int(summary["polled_attempts"])
                        if summary["reconciled_paid"] > 0:
                            reconciled_by_poll = True
                            reconciliation_latency_s = max(0, sim_clock[0] - paid_at_epoch)
                            last_settled_epoch = paid_at_epoch
                        elif sim_clock[0] >= cur.expires_at_epoch:
                            break
                else:
                    raise RuntimeError(f"Exceeded max steps settling attempt {attempt_id}")
            else:
                # Abandoned attempt: advance through scheduled reconciliation ticks until expiry.
                for _step in range(200):
                    cur = repo.get_attempt(
                        scenario.shop_domain, actual_order_id, attempt_id
                    )
                    if cur is None or cur.status not in {
                        AttemptStatus.AWAITING_PAYMENT,
                        AttemptStatus.OUTCOME_UNKNOWN,
                    }:
                        break
                    next_poll = cur.next_poll_at_epoch or cur.expires_at_epoch
                    sim_clock[0] = max(sim_clock[0] + 1, next_poll)
                    summary = reconcile_worker_handler({"limit": 50}, None, deps=deps)
                    active_polls += int(summary["polled_attempts"])
                else:
                    raise RuntimeError(f"Exceeded max steps expiring abandoned attempt {attempt_id}")

                if learn_from_outcomes:
                    ctx = ChannelContext(
                        device_surface=scenario.device_surface,
                        ticket_centavos=tranche.requested_centavos,
                        has_valid_phone=scenario.has_phone,
                        order_flow=scenario.order_flow,
                        vertical=scenario.vertical,
                        previous_pn_failures=0,
                    )
                    policy.record_outcome(
                        ctx,
                        attempt_channel,
                        False,
                        float(attempt_obj.expiration_seconds),
                    )

        final_order = repo.get_order(scenario.shop_domain, actual_order_id)
        assert final_order is not None

        # Verify safety invariants strictly.
        tx_ids = [p.transaction_id for p in final_order.payments]
        double_credit_violation = len(tx_ids) != len(set(tx_ids))
        if scenario.edge_stress_mode != "overpayment_same_qr":
            if final_order.paid_amount_centavos > final_order.expected_amount_centavos:
                double_credit_violation = True

        false_mark_paid_violation = False
        if scenario.edge_stress_mode in {
            "partial_single_payment",
            "overpayment_same_qr",
            "late_payment_after_expiry",
            "bank_app_dropoff",
        }:
            if final_order.shopify_marked_paid or shopify_backend.mark_paid_calls > 0:
                false_mark_paid_violation = True
        elif shopify_backend.mark_paid_calls > 1:
            false_mark_paid_violation = True

        review_count = 0
        for p in final_order.payments:
            ledger = repo.get_pey_transaction(p.transaction_id)
            if ledger is not None and ledger.ledger_status == LedgerStatus.IN_REVIEW:
                review_count += 1

        restocked_order = len(shopify_backend.restocked_order_gids) > 0

        # Ground-truth check for deterministic protocol edge modes and settled happy paths.
        invariant_passed = (not double_credit_violation) and (not false_mark_paid_violation)
        if scenario.edge_stress_mode in {
            "dropped_webhook",
            "duplicate_webhook",
            "out_of_order_webhook_before_issue_ack",
            "partial_single_payment",
            "split_multi_payment_exact",
            "overpayment_same_qr",
            "issuance_timeout_outcome_unknown",
            "bank_app_dropoff",
            "late_payment_after_expiry",
        }:
            gt = scenario.ground_truth
            if (
                final_order.status.value != gt.expected_status
                or final_order.paid_amount_centavos != gt.expected_paid_centavos
                or final_order.shopify_marked_paid != gt.expected_shopify_marked_paid
                or review_count != gt.expected_review_count
            ):
                invariant_passed = False
            if scenario.edge_stress_mode == "bank_app_dropoff":
                expected_restock_status = "RESTOCKED" if gt.expected_restocked else "NONE"
                if (
                    restocked_order != gt.expected_restocked
                    or final_order.shopify_restock_status != expected_restock_status
                ):
                    invariant_passed = False

        fallback_recovered = (
            fallback_triggered
            and final_order.status == OrderStatus.PAID
            and final_order.shopify_marked_paid
        )

        if final_order.status == OrderStatus.PAID:
            terminal_state = "SPLIT" if len(final_order.payments) > 1 else "PAID_EXACT"
        elif final_order.status == OrderStatus.PARTIALLY_PAID:
            terminal_state = "PARTIAL"
        elif final_order.status == OrderStatus.NEEDS_REVIEW:
            terminal_state = (
                "LATE_PAYMENT_AFTER_EXPIRY"
                if scenario.edge_stress_mode == "late_payment_after_expiry"
                else "OVERPAYMENT"
            )
        else:
            terminal_state = "EXPIRED_UNPAID"

        t_paid_sec: float | None = None
        if last_settled_epoch is not None and first_issued_epoch is not None:
            t_paid_sec = float(max(0, last_settled_epoch - first_issued_epoch))

        pey_http_status = 504 if outcome_unknown_seen else 201
        pey_error_code = (
            "PEY_TIMEOUT"
            if outcome_unknown_seen
            else ("PN_PRE_SEND_REJECTED" if fallback_triggered else None)
        )
        issue_latency_ms = 8000 if outcome_unknown_seen else (180 if final_channel == "PN" else 120)

        telemetry_event = PilotTelemetryEvent(
            surface=SurfaceClassification(
                surface_class=scenario.device_surface,
                os_family=os_family,  # type: ignore[arg-type]
            ),
            eligibility=OrderEligibility(
                phone_valid_mx10=scenario.has_phone,
                amount_mxn=round(scenario.expected_amount_centavos / 100.0, 2),
                exceeds_codi_cap=(
                    scenario.expected_amount_centavos > settings.codi_cap_centavos
                ),
                exceeds_mtu_advisory=(
                    settings.mtu_advisory_centavos > 0
                    and scenario.expected_amount_centavos > settings.mtu_advisory_centavos
                ),
            ),
            issuance=PeyIssuanceTelemetry(
                channel_selected=final_channel or initial_selected_channel or "QR",
                pey_http_status=pey_http_status,
                pey_error_code=pey_error_code,
                issue_latency_ms=issue_latency_ms,
            ),
            settlement_timing=SettlementTimingTelemetry(t_paid_minus_t_issued_sec=t_paid_sec),
            webhook_reliability=WebhookReliabilityTelemetry(
                webhook_arrived=webhook_arrived_any,
                webhook_delay_sec=webhook_delay_last if webhook_arrived_any else None,
                recovered_by_poll=reconciled_by_poll,
            ),
            terminal_outcome=TerminalOutcomeTelemetry(terminal_state=terminal_state),  # type: ignore[arg-type]
            thank_you_dropoff=ThankYouDropoffTelemetry(
                clicked_external_session=(scenario.edge_stress_mode != "bank_app_dropoff")
            ),
            control_conversion=ControlConversionTelemetry(),
            shop_domain=scenario.shop_domain,
        )

        return ScenarioExecutionResult(
            scenario_id=scenario.scenario_id,
            vertical=scenario.vertical,
            device_surface=scenario.device_surface,
            ticket_tier=scenario.ticket_tier,
            edge_stress_mode=scenario.edge_stress_mode,
            selected_channel=initial_selected_channel,
            final_channel=final_channel,
            fallback_triggered=fallback_triggered,
            fallback_recovered=fallback_recovered,
            completed_paid=(final_order.status == OrderStatus.PAID),
            final_status=final_order.status.value,
            paid_amount_centavos=final_order.paid_amount_centavos,
            shopify_marked_paid=final_order.shopify_marked_paid,
            shopify_mark_paid_calls=shopify_backend.mark_paid_calls,
            active_polls=active_polls,
            total_pey_get_calls=pey_backend.http_get_tx_calls,
            reconciled_by_poll=reconciled_by_poll,
            reconciliation_latency_s=reconciliation_latency_s,
            double_credit_violation=double_credit_violation,
            false_mark_paid_violation=false_mark_paid_violation,
            invariant_passed=invariant_passed,
            shopify_cancel_calls=shopify_backend.cancel_calls,
            restocked_order=restocked_order,
            hold_ttl_seconds=last_hold_ttl_seconds,
            hold_duration_seconds=(
                max(0, sim_clock[0] - first_issued_epoch)
                if first_issued_epoch is not None
                else None
            ),
            telemetry_event=telemetry_event,
        )
    finally:
        pey_client.close()
        shopify_client.close()


def run_policy_suite(
    *,
    scenarios: list[SimulaScenario],
    policy: CodiPolicyProtocol,
    policy_name: str,
    split_name: str,
    learn_from_outcomes: bool = False,
    adaptive_hold_ttl_enabled: bool = True,
) -> PolicyBenchmarkMetrics:
    """Run all `scenarios` sequentially against an isolated moto DynamoDB + MockTransport stack."""
    settings = Settings(
        dynamodb_table_name=_TABLE_NAME,
        aws_region="us-east-1",
        pey_base_url="https://api.pey.mx",
        shopify_api_version="2026-10",
        allow_test_account_null_id=True,
        overpayment_tolerance_centavos=0,
        adaptive_hold_ttl_enabled=adaptive_hold_ttl_enabled,
    )

    sim_clock = [int(time.time()) - 60]

    def now_epoch_fn() -> int:
        return sim_clock[0]

    results: list[ScenarioExecutionResult] = []
    with mock_aws():
        ddb_client = boto3.client("dynamodb", region_name="us-east-1")
        _create_moto_table(ddb_client)
        repo = DynamoRepository(_TABLE_NAME, client=ddb_client, region_name="us-east-1")

        for scenario in scenarios:
            base_now = int(time.time())
            sim_clock[0] = (
                base_now - 950
                if scenario.edge_stress_mode == "late_payment_after_expiry"
                else base_now - 60
            )
            res = _execute_single_scenario(
                scenario=scenario,
                repo=repo,
                settings=settings,
                policy=policy,
                sim_clock=sim_clock,
                now_epoch_fn=now_epoch_fn,
                learn_from_outcomes=learn_from_outcomes,
            )
            results.append(res)

    payable = [r for r in results if r.edge_stress_mode in {
        "happy_path",
        "dropped_webhook",
        "duplicate_webhook",
        "out_of_order_webhook_before_issue_ack",
        "split_multi_payment_exact",
        "issuance_timeout_outcome_unknown",
        "pn_failed_pre_send",
        "bank_app_dropoff",
    }]
    completed_payable = sum(1 for r in payable if r.completed_paid)
    completion_rate = (completed_payable / len(payable)) if payable else 0.0

    webview_qr = [
        r
        for r in payable
        if r.device_surface == "mobile_inapp_webview" and r.final_channel == "QR"
    ]
    webview_qr_rate = (
        sum(1 for r in webview_qr if r.completed_paid) / len(webview_qr)
        if webview_qr
        else None
    )

    mobile_pn = [
        r
        for r in payable
        if r.device_surface in {"mobile_inapp_webview", "mobile_browser"}
        and r.selected_channel == "PN"
    ]
    mobile_pn_rate = (
        sum(1 for r in mobile_pn if r.completed_paid) / len(mobile_pn)
        if mobile_pn
        else None
    )

    pn_selected = [r for r in payable if r.selected_channel == "PN"]
    pn_failed = [r for r in pn_selected if r.fallback_triggered]
    pn_failure_rate = (len(pn_failed) / len(pn_selected)) if pn_selected else 0.0
    fallback_recovery_rate = (
        sum(1 for r in pn_failed if r.fallback_recovered) / len(pn_failed)
        if pn_failed
        else 1.0
    )

    dropped_latencies = [
        r.reconciliation_latency_s
        for r in results
        if r.edge_stress_mode == "dropped_webhook" and r.reconciliation_latency_s is not None
    ]
    p50_dropped = _percentile(dropped_latencies, 0.50)
    p95_dropped = _percentile(dropped_latencies, 0.95)

    non_attack = [r for r in results if r.edge_stress_mode != "invalid_hmac_attack"]
    avg_polls = (
        sum(r.active_polls for r in non_attack) / len(non_attack)
        if non_attack
        else 0.0
    )

    # Normal sub-grace webhook orders (`happy_path`/`duplicate_webhook`/`split` that paid before 18/22 s).
    sub_grace_orders = [
        r
        for r, sc in zip(results, scenarios, strict=True)
        if sc.edge_stress_mode == "happy_path"
        and r.completed_paid
        and (
            (r.final_channel == "PN" and sc.pn_behavior.settlement_delay_seconds < 16)
            or (r.final_channel == "QR" and sc.qr_behavior.settlement_delay_seconds < 20)
        )
    ]
    sub_grace_zero_poll_rate = (
        sum(1 for r in sub_grace_orders if r.active_polls == 0) / len(sub_grace_orders)
        if sub_grace_orders
        else 1.0
    )

    double_credits = sum(1 for r in results if r.double_credit_violation)
    false_marks = sum(1 for r in results if r.false_mark_paid_violation)
    invariant_rate = sum(1 for r in results if r.invariant_passed) / len(results)

    return PolicyBenchmarkMetrics(
        policy_name=policy_name,
        split_name=split_name,
        total_scenarios=len(results),
        payable_scenarios=len(payable),
        checkout_completion_rate=round(completion_rate, 4),
        mobile_webview_qr_completion_rate=(
            round(webview_qr_rate, 4) if webview_qr_rate is not None else None
        ),
        mobile_pn_completion_rate=(
            round(mobile_pn_rate, 4) if mobile_pn_rate is not None else None
        ),
        pn_failure_rate=round(pn_failure_rate, 4),
        fallback_recovery_rate=round(fallback_recovery_rate, 4),
        dropped_webhook_count=len(dropped_latencies),
        dropped_webhook_p50_latency_s=round(p50_dropped, 2),
        dropped_webhook_p95_latency_s=round(p95_dropped, 2),
        avg_active_polls_per_order=round(avg_polls, 4),
        normal_sub_grace_zero_poll_rate=round(sub_grace_zero_poll_rate, 4),
        double_credit_count=double_credits,
        false_mark_paid_count=false_marks,
        invariant_pass_rate=round(invariant_rate, 4),
        results=results,
        pilot_telemetry_events=[r.telemetry_event for r in results if r.telemetry_event is not None],
    )
