"""On-demand EventBridge Scheduler client for active CoDi attempt reconciliation."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from typing import Any, Protocol, runtime_checkable

import boto3
from botocore.exceptions import ClientError

_SAFE_SCHEDULE_NAME_RE = re.compile(r"[^0-9A-Za-z\-_.]")


@runtime_checkable
class ReconcileSchedulerProtocol(Protocol):
    """Protocol for scheduling and cancelling per-attempt reconciliation ticks."""

    def schedule_attempt_reconcile(
        self,
        *,
        attempt_id: str,
        shop_domain: str,
        shopify_order_id: str,
        run_at_epoch: int,
        poll_count: int,
    ) -> str: ...

    def cancel_schedule(self, schedule_name: str) -> None: ...


class NoopSchedulerClient:
    """No-op scheduler used in offline unit tests when EventBridge Scheduler is omitted."""

    def schedule_attempt_reconcile(
        self,
        *,
        attempt_id: str,
        shop_domain: str,
        shopify_order_id: str,
        run_at_epoch: int,
        poll_count: int,
    ) -> str:
        del shop_domain, shopify_order_id, run_at_epoch
        raw_name = f"codi-rec-{attempt_id}-{poll_count}"
        return _SAFE_SCHEDULE_NAME_RE.sub("-", raw_name)[:64]

    def cancel_schedule(self, schedule_name: str) -> None:
        del schedule_name


class EventBridgeSchedulerClient:
    """AWS EventBridge Scheduler client creating one-time `at(...)` schedules."""

    def __init__(
        self,
        *,
        group_name: str,
        target_lambda_arn: str,
        role_arn: str,
        scheduler_client: Any | None = None,
        region_name: str = "us-east-1",
    ) -> None:
        self._group_name = group_name
        self._target_lambda_arn = target_lambda_arn
        self._role_arn = role_arn
        self._client = scheduler_client or boto3.client("scheduler", region_name=region_name)

    @staticmethod
    def build_schedule_name(attempt_id: str, poll_count: int) -> str:
        raw_name = f"codi-rec-{attempt_id}-{poll_count}"
        return _SAFE_SCHEDULE_NAME_RE.sub("-", raw_name)[:64]

    def schedule_attempt_reconcile(
        self,
        *,
        attempt_id: str,
        shop_domain: str,
        shopify_order_id: str,
        run_at_epoch: int,
        poll_count: int,
    ) -> str:
        """Create a one-time UTC `at(...)` schedule with ActionAfterCompletion='DELETE'."""
        schedule_name = self.build_schedule_name(attempt_id, poll_count)
        utc_dt = datetime.fromtimestamp(max(0, int(run_at_epoch)), tz=UTC)
        expr = f"at({utc_dt:%Y-%m-%dT%H:%M:%S})"
        target_input = json.dumps(
            {
                "mode": "attempt_reconcile",
                "attempt_id": attempt_id,
                "shop_domain": shop_domain,
                "shopify_order_id": shopify_order_id,
                "poll_count": int(poll_count),
            }
        )
        kwargs: dict[str, Any] = {
            "Name": schedule_name,
            "GroupName": self._group_name,
            "ScheduleExpression": expr,
            "ScheduleExpressionTimezone": "UTC",
            "FlexibleTimeWindow": {"Mode": "OFF"},
            "ActionAfterCompletion": "DELETE",
            "Target": {
                "Arn": self._target_lambda_arn,
                "RoleArn": self._role_arn,
                "Input": target_input,
            },
        }
        try:
            self._client.create_schedule(**kwargs)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConflictException":
                self._client.update_schedule(**kwargs)
            else:
                raise
        return schedule_name

    def cancel_schedule(self, schedule_name: str) -> None:
        """Idempotently delete a pending EventBridge schedule (ignoring ResourceNotFoundException)."""
        cleaned = (schedule_name or "").strip()
        if not cleaned:
            return
        try:
            self._client.delete_schedule(Name=cleaned, GroupName=self._group_name)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ResourceNotFoundException":
                return
            raise
