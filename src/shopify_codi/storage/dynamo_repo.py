"""Single-table DynamoDB repository with conditional-write idempotency and TransactWriteItems."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Literal

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.exceptions import ClientError

from shopify_codi.domain.exceptions import (
    DuplicateIdempotencyError,
    StateConflictError,
    WebhookConflictError,
)
from shopify_codi.domain.models import (
    Attempt,
    AttemptStatus,
    Channel,
    EncryptedMerchantConfig,
    LedgerStatus,
    Order,
    OrderStatus,
    PaymentRecord,
    PeyTransactionLedger,
    ShopifySyncStatus,
    WebhookInbox,
    WebhookProcessingStatus,
    WebhookProvider,
    epoch_12d,
    make_attempt_sk,
    make_merchant_config_pk,
    make_order_pk,
    make_order_token_gsi1pk,
    make_payable_gsi1pk,
    make_payment_link_gsi1pk,
    make_tx_gsi1pk,
    make_tx_ledger_pk,
    make_webhook_pk,
)

_SERIALIZER = TypeSerializer()
_DESERIALIZER = TypeDeserializer()


def _strip_none(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _strip_none(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [_strip_none(v) for v in obj if v is not None]
    return obj


def _to_ddb_item(data: dict[str, Any]) -> dict[str, dict[str, Any]]:
    cleaned = _strip_none(data)
    return {k: _SERIALIZER.serialize(v) for k, v in cleaned.items()}


def _to_ddb_attr(value: Any) -> dict[str, Any]:
    return _SERIALIZER.serialize(_strip_none(value))


def _from_ddb_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: _from_ddb_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_from_ddb_value(v) for v in value]
    return value


def _from_ddb_item(item: dict[str, dict[str, Any]]) -> dict[str, Any]:
    raw = {k: _DESERIALIZER.deserialize(v) for k, v in item.items()}
    return _from_ddb_value(raw)


def _is_conditional_check_failed(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code", "")
    return code == "ConditionalCheckFailedException"


@dataclass(frozen=True)
class ApplyPaymentResult:
    """Result of an atomic idempotent payment application."""

    order: Order
    attempt: Attempt
    ledger: PeyTransactionLedger
    is_duplicate: bool


class DynamoRepository:
    """Single-table DynamoDB repository for Orders, Attempts, Pey Tx Ledger, and Webhook Inbox."""

    def __init__(
        self,
        table_name: str,
        *,
        client: Any | None = None,
        region_name: str = "us-east-1",
    ) -> None:
        self.table_name = table_name
        self._client = client or boto3.client("dynamodb", region_name=region_name)

    def _order_to_item(self, order: Order) -> dict[str, dict[str, Any]]:
        data = order.model_dump(mode="json")
        data["PK"] = order.pk
        data["SK"] = order.sk
        data["entity_type"] = "ORDER"
        data["GSI1PK"] = make_order_token_gsi1pk(order.order_token)
        data["GSI1SK"] = "META"
        if order.status == OrderStatus.PAID and order.shopify_sync_status in {
            ShopifySyncStatus.PENDING_SYNC,
            ShopifySyncStatus.SYNC_FAILED,
        }:
            data["GSI2PK"] = "RECONCILE#SHOPIFY_SYNC"
            data["GSI2SK"] = f"{epoch_12d(0)}#{order.shop_domain}#{order.shopify_order_id}"
        return _to_ddb_item(data)

    def _attempt_to_item(self, attempt: Attempt) -> dict[str, dict[str, Any]]:
        data = attempt.model_dump(mode="json")
        data["PK"] = attempt.pk
        data["SK"] = attempt.sk
        data["entity_type"] = "ATTEMPT"
        if attempt.pey_payment_link_id:
            data["GSI1PK"] = make_payment_link_gsi1pk(attempt.pey_payment_link_id)
            data["GSI1SK"] = attempt.sk
        elif attempt.pey_qr_id or (attempt.channel == Channel.QR and attempt.pey_payable_id):
            data["GSI1PK"] = make_payable_gsi1pk(attempt.pey_payable_id or attempt.pey_qr_id or "")
            data["GSI1SK"] = attempt.sk
        elif attempt.pey_transaction_id:
            data["GSI1PK"] = make_tx_gsi1pk(attempt.pey_transaction_id)
            data["GSI1SK"] = attempt.sk
        elif attempt.pey_payable_id:
            data["GSI1PK"] = make_payable_gsi1pk(attempt.pey_payable_id)
            data["GSI1SK"] = attempt.sk

        if attempt.status in {AttemptStatus.AWAITING_PAYMENT, AttemptStatus.OUTCOME_UNKNOWN}:
            poll_epoch = attempt.next_poll_at_epoch or attempt.expires_at_epoch
            data["GSI2PK"] = "RECONCILE#OPEN"
            data["GSI2SK"] = f"{epoch_12d(poll_epoch)}#{attempt.attempt_id}"
        return _to_ddb_item(data)

    def _merchant_config_to_item(
        self, config: EncryptedMerchantConfig
    ) -> dict[str, dict[str, Any]]:
        data = config.model_dump(mode="json")
        data["PK"] = config.pk
        data["SK"] = config.sk
        data["entity_type"] = "MERCHANT_CONFIG"
        return _to_ddb_item(data)

    def _ledger_to_item(self, ledger: PeyTransactionLedger) -> dict[str, dict[str, Any]]:
        data = ledger.model_dump(mode="json")
        data["PK"] = ledger.pk
        data["SK"] = ledger.sk
        data["entity_type"] = "PEY_TX_LEDGER"
        return _to_ddb_item(data)

    def _inbox_to_item(self, inbox: WebhookInbox) -> dict[str, dict[str, Any]]:
        data = inbox.model_dump(mode="json")
        data["PK"] = inbox.pk
        data["SK"] = inbox.sk
        data["entity_type"] = "WEBHOOK_INBOX"
        return _to_ddb_item(data)

    # ------------------------------------------------------------------
    # Multitenant encrypted merchant config operations
    # ------------------------------------------------------------------

    def put_merchant_config(
        self,
        config: EncryptedMerchantConfig,
        *,
        expected_version: int | None = None,
    ) -> EncryptedMerchantConfig:
        """Persist an EncryptedMerchantConfig item, optionally checking config_version."""
        kwargs: dict[str, Any] = {
            "TableName": self.table_name,
            "Item": self._merchant_config_to_item(config),
        }
        if expected_version is not None:
            kwargs["ConditionExpression"] = "attribute_exists(PK) AND config_version = :expected_v"
            kwargs["ExpressionAttributeValues"] = {":expected_v": _to_ddb_attr(expected_version)}
        try:
            self._client.put_item(**kwargs)
            return config
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Merchant config version conflict") from exc
            raise

    def get_merchant_config(self, shop_domain: str) -> EncryptedMerchantConfig | None:
        resp = self._client.get_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_merchant_config_pk(shop_domain)),
                "SK": _to_ddb_attr("SECRETS"),
            },
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not item:
            return None
        return EncryptedMerchantConfig.model_validate(_from_ddb_item(item))

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    def create_order(self, order: Order) -> tuple[Order, bool]:
        """Insert a new Order idempotently. Returns (order, created)."""
        try:
            self._client.put_item(
                TableName=self.table_name,
                Item=self._order_to_item(order),
                ConditionExpression="attribute_not_exists(PK)",
            )
            return order, True
        except ClientError as exc:
            if not _is_conditional_check_failed(exc):
                raise
            existing = self.get_order(order.shop_domain, order.shopify_order_id)
            if existing is None:
                raise StateConflictError("Order collision occurred but item could not be reloaded") from exc
            if (
                existing.expected_amount_centavos == order.expected_amount_centavos
                and existing.currency == order.currency
            ):
                return existing, False
            raise DuplicateIdempotencyError(
                "Order already exists with mismatched amount or currency",
                existing_id=existing.shopify_order_id,
            ) from exc

    def get_order(self, shop_domain: str, shopify_order_id: str) -> Order | None:
        resp = self._client.get_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                "SK": _to_ddb_attr("META"),
            },
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not item:
            return None
        return Order.model_validate(_from_ddb_item(item))

    def get_order_by_token(self, order_token: str) -> Order | None:
        resp = self._client.query(
            TableName=self.table_name,
            IndexName="GSI1",
            KeyConditionExpression="GSI1PK = :pk AND GSI1SK = :sk",
            ExpressionAttributeValues={
                ":pk": _to_ddb_attr(make_order_token_gsi1pk(order_token)),
                ":sk": _to_ddb_attr("META"),
            },
            Limit=1,
        )
        items = resp.get("Items", [])
        if not items:
            return None
        return Order.model_validate(_from_ddb_item(items[0]))

    def attach_draft_order_gid(
        self,
        shop_domain: str,
        shopify_order_id: str,
        draft_order_gid: str,
        expected_version: int,
        now_iso: str,
    ) -> Order:
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_draft_order_gid = :gid, #v = #v + :one, updated_at = :now"
                ),
                ConditionExpression="attribute_exists(PK) AND #v = :expected_v",
                ExpressionAttributeNames={"#v": "version"},
                ExpressionAttributeValues={
                    ":gid": _to_ddb_attr(draft_order_gid),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Order version mismatch attaching draft_order_gid") from exc
            raise

    def set_shopify_order_gid(
        self,
        shop_domain: str,
        shopify_order_id: str,
        shopify_order_gid: str,
        expected_version: int,
        now_iso: str,
    ) -> Order:
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_order_gid = :gid, #v = #v + :one, updated_at = :now"
                ),
                ConditionExpression="attribute_exists(PK) AND #v = :expected_v",
                ExpressionAttributeNames={"#v": "version"},
                ExpressionAttributeValues={
                    ":gid": _to_ddb_attr(shopify_order_gid),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Order version mismatch setting shopify_order_gid") from exc
            raise

    def cancel_order(
        self,
        shop_domain: str,
        shopify_order_id: str,
        now_iso: str,
    ) -> tuple[Order | None, list[Attempt]]:
        """Cancel an open order and expire any open attempts; never alter PAID/NEEDS_REVIEW orders."""
        order = self.get_order(shop_domain, shopify_order_id)
        if order is None:
            return None, []
        if order.status in {
            OrderStatus.PAID,
            OrderStatus.NEEDS_REVIEW,
            OrderStatus.CANCELLED,
            OrderStatus.EXPIRED,
        }:
            return order, []

        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(order.pk),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression="SET #s = :cancelled, #v = #v + :one, updated_at = :now",
                ConditionExpression=(
                    "attribute_exists(PK) AND #v = :expected_v "
                    "AND #s IN (:pending, :issued, :partial)"
                ),
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":cancelled": _to_ddb_attr(OrderStatus.CANCELLED.value),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(order.version),
                    ":pending": _to_ddb_attr(OrderStatus.PENDING_PAYMENT.value),
                    ":issued": _to_ddb_attr(OrderStatus.CODI_ISSUED.value),
                    ":partial": _to_ddb_attr(OrderStatus.PARTIALLY_PAID.value),
                },
                ReturnValues="ALL_NEW",
            )
            updated_order = Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                reloaded = self.get_order(shop_domain, shopify_order_id)
                if reloaded and reloaded.status in {
                    OrderStatus.PAID,
                    OrderStatus.NEEDS_REVIEW,
                    OrderStatus.CANCELLED,
                }:
                    return reloaded, []
                raise StateConflictError("Order changed state concurrently during cancel") from exc
            raise

        expired_attempts: list[Attempt] = []
        for attempt in self.list_attempts_for_order(shop_domain, shopify_order_id):
            if attempt.status in {
                AttemptStatus.RESERVED,
                AttemptStatus.IN_FLIGHT,
                AttemptStatus.AWAITING_PAYMENT,
                AttemptStatus.OUTCOME_UNKNOWN,
            }:
                try:
                    expired_attempts.append(
                        self.expire_attempt(
                            shop_domain,
                            shopify_order_id,
                            attempt.attempt_id,
                            attempt.version,
                            now_iso,
                        )
                    )
                except StateConflictError:
                    continue
        return updated_order, expired_attempts

    # ------------------------------------------------------------------
    # Attempt operations
    # ------------------------------------------------------------------

    def get_attempt(
        self, shop_domain: str, shopify_order_id: str, attempt_id: str
    ) -> Attempt | None:
        resp = self._client.get_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
            },
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not item:
            return None
        return Attempt.model_validate(_from_ddb_item(item))

    def list_attempts_for_order(self, shop_domain: str, shopify_order_id: str) -> list[Attempt]:
        resp = self._client.query(
            TableName=self.table_name,
            KeyConditionExpression="PK = :pk AND begins_with(SK, :prefix)",
            ExpressionAttributeValues={
                ":pk": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                ":prefix": _to_ddb_attr("ATTEMPT#"),
            },
            ConsistentRead=True,
        )
        return [Attempt.model_validate(_from_ddb_item(i)) for i in resp.get("Items", [])]

    def reserve_attempt(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt: Attempt,
        expected_order_version: int,
        now_iso: str,
        *,
        previous_attempt_id: str | None = None,
    ) -> tuple[Order, Attempt]:
        """Atomically reserve an Attempt and bind active_attempt_id on the Order."""
        order = self.get_order(shop_domain, shopify_order_id)
        if order is None:
            raise StateConflictError("Order not found")
        if order.version != expected_order_version:
            raise StateConflictError("Order version mismatch reserving attempt")
        if order.status not in {
            OrderStatus.PENDING_PAYMENT,
            OrderStatus.CODI_ISSUED,
            OrderStatus.PARTIALLY_PAID,
        }:
            raise StateConflictError(f"Order is not payable in status {order.status.value}")

        prev_id = previous_attempt_id if previous_attempt_id is not None else order.active_attempt_id
        new_order_status = (
            OrderStatus.PARTIALLY_PAID
            if order.status == OrderStatus.PARTIALLY_PAID
            else OrderStatus.CODI_ISSUED
        )

        order_cond = (
            "attribute_exists(PK) AND #v = :expected_v AND #s IN (:pending, :issued, :partial)"
        )
        order_expr_values: dict[str, dict[str, Any]] = {
            ":new_attempt_id": _to_ddb_attr(attempt.attempt_id),
            ":new_status": _to_ddb_attr(new_order_status.value),
            ":one": _to_ddb_attr(1),
            ":now": _to_ddb_attr(now_iso),
            ":expected_v": _to_ddb_attr(expected_order_version),
            ":pending": _to_ddb_attr(OrderStatus.PENDING_PAYMENT.value),
            ":issued": _to_ddb_attr(OrderStatus.CODI_ISSUED.value),
            ":partial": _to_ddb_attr(OrderStatus.PARTIALLY_PAID.value),
        }
        if prev_id is None:
            order_cond += " AND attribute_not_exists(active_attempt_id)"
        else:
            order_cond += " AND active_attempt_id = :prev_attempt_id"
            order_expr_values[":prev_attempt_id"] = _to_ddb_attr(prev_id)

        transact_items: list[dict[str, Any]] = [
            {
                "Put": {
                    "TableName": self.table_name,
                    "Item": self._attempt_to_item(attempt),
                    "ConditionExpression": "attribute_not_exists(PK) AND attribute_not_exists(SK)",
                }
            },
            {
                "Update": {
                    "TableName": self.table_name,
                    "Key": {
                        "PK": _to_ddb_attr(order.pk),
                        "SK": _to_ddb_attr("META"),
                    },
                    "UpdateExpression": (
                        "SET active_attempt_id = :new_attempt_id, #s = :new_status, "
                        "#v = #v + :one, updated_at = :now"
                    ),
                    "ConditionExpression": order_cond,
                    "ExpressionAttributeNames": {"#v": "version", "#s": "status"},
                    "ExpressionAttributeValues": order_expr_values,
                }
            },
        ]

        if prev_id is not None:
            transact_items.append(
                {
                    "ConditionCheck": {
                        "TableName": self.table_name,
                        "Key": {
                            "PK": _to_ddb_attr(order.pk),
                            "SK": _to_ddb_attr(make_attempt_sk(prev_id)),
                        },
                        "ConditionExpression": "#s IN (:failed_pre, :expired, :superseded, :paid)",
                        "ExpressionAttributeNames": {"#s": "status"},
                        "ExpressionAttributeValues": {
                            ":failed_pre": _to_ddb_attr(AttemptStatus.FAILED_PRE_SEND.value),
                            ":expired": _to_ddb_attr(AttemptStatus.EXPIRED.value),
                            ":superseded": _to_ddb_attr(AttemptStatus.SUPERSEDED.value),
                            ":paid": _to_ddb_attr(AttemptStatus.PAID.value),
                        },
                    }
                }
            )

        try:
            self._client.transact_write_items(TransactItems=transact_items)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in {"TransactionCanceledException", "ConditionalCheckFailedException"}:
                raise StateConflictError(
                    "Concurrent attempt reservation or non-replaceable active attempt"
                ) from exc
            raise

        updated_order = self.get_order(shop_domain, shopify_order_id)
        created_attempt = self.get_attempt(shop_domain, shopify_order_id, attempt.attempt_id)
        if updated_order is None or created_attempt is None:
            raise StateConflictError("Reserved attempt state could not be reloaded")
        return updated_order, created_attempt

    def transition_attempt_to_in_flight(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        now_iso: str,
    ) -> Attempt:
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression="SET #s = :in_flight, #v = #v + :one, updated_at = :now",
                ConditionExpression="#s = :reserved AND #v = :expected_v",
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":in_flight": _to_ddb_attr(AttemptStatus.IN_FLIGHT.value),
                    ":reserved": _to_ddb_attr(AttemptStatus.RESERVED.value),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Attempt could not transition RESERVED -> IN_FLIGHT") from exc
            raise

    def transition_attempt_to_awaiting_payment(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        now_iso: str,
        *,
        next_poll_at_epoch: int,
        pey_qr_id: str | None = None,
        pey_codi_id: str | None = None,
        pey_transaction_id: str | None = None,
        pey_payable_id: str | None = None,
        pey_payment_link_id: str | None = None,
        payment_link_url: str | None = None,
        reconcile_schedule_name: str | None = None,
        qr_string: str | None = None,
    ) -> Attempt:
        """Transition IN_FLIGHT -> AWAITING_PAYMENT, indexing GSI1 and GSI2.

        If a racing webhook already settled the Attempt as PAID, re-read and return it.
        """
        set_clauses = [
            "#s = :awaiting",
            "#v = #v + :one",
            "updated_at = :now",
            "next_poll_at_epoch = :next_poll",
            "GSI2PK = :gsi2pk",
            "GSI2SK = :gsi2sk",
        ]
        expr_values: dict[str, dict[str, Any]] = {
            ":awaiting": _to_ddb_attr(AttemptStatus.AWAITING_PAYMENT.value),
            ":in_flight": _to_ddb_attr(AttemptStatus.IN_FLIGHT.value),
            ":one": _to_ddb_attr(1),
            ":now": _to_ddb_attr(now_iso),
            ":next_poll": _to_ddb_attr(next_poll_at_epoch),
            ":gsi2pk": _to_ddb_attr("RECONCILE#OPEN"),
            ":gsi2sk": _to_ddb_attr(f"{epoch_12d(next_poll_at_epoch)}#{attempt_id}"),
            ":expected_v": _to_ddb_attr(expected_version),
        }

        if pey_qr_id is not None:
            set_clauses.append("pey_qr_id = :qr_id")
            expr_values[":qr_id"] = _to_ddb_attr(pey_qr_id)
        if pey_codi_id is not None:
            set_clauses.append("pey_codi_id = :codi_id")
            expr_values[":codi_id"] = _to_ddb_attr(pey_codi_id)
        if pey_transaction_id is not None:
            set_clauses.append("pey_transaction_id = :tx_id")
            expr_values[":tx_id"] = _to_ddb_attr(pey_transaction_id)
        if pey_payable_id is not None:
            set_clauses.append("pey_payable_id = :payable_id")
            expr_values[":payable_id"] = _to_ddb_attr(pey_payable_id)
        if pey_payment_link_id is not None:
            set_clauses.append("pey_payment_link_id = :link_id")
            expr_values[":link_id"] = _to_ddb_attr(pey_payment_link_id)
        if payment_link_url is not None:
            set_clauses.append("payment_link_url = :link_url")
            expr_values[":link_url"] = _to_ddb_attr(payment_link_url)
        if reconcile_schedule_name is not None:
            set_clauses.append("reconcile_schedule_name = :sched_name")
            expr_values[":sched_name"] = _to_ddb_attr(reconcile_schedule_name)
        if qr_string is not None:
            set_clauses.append("qr_string = :qr_str")
            expr_values[":qr_str"] = _to_ddb_attr(qr_string)

        gsi1_pk: str | None = None
        if pey_payment_link_id:
            gsi1_pk = make_payment_link_gsi1pk(pey_payment_link_id)
        elif pey_qr_id:
            gsi1_pk = make_payable_gsi1pk(pey_payable_id or pey_qr_id)
        elif pey_transaction_id:
            gsi1_pk = make_tx_gsi1pk(pey_transaction_id)
        elif pey_payable_id:
            gsi1_pk = make_payable_gsi1pk(pey_payable_id)

        if gsi1_pk is not None:
            set_clauses.append("GSI1PK = :gsi1pk")
            set_clauses.append("GSI1SK = :gsi1sk")
            expr_values[":gsi1pk"] = _to_ddb_attr(gsi1_pk)
            expr_values[":gsi1sk"] = _to_ddb_attr(make_attempt_sk(attempt_id))

        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression="SET " + ", ".join(set_clauses),
                ConditionExpression="#s = :in_flight AND #v = :expected_v",
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if not _is_conditional_check_failed(exc):
                raise
            current = self.get_attempt(shop_domain, shopify_order_id, attempt_id)
            if current is not None and current.status == AttemptStatus.PAID:
                return current
            raise StateConflictError(
                "Attempt could not transition IN_FLIGHT -> AWAITING_PAYMENT"
            ) from exc

    def transition_attempt_to_outcome_unknown(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        next_poll_at_epoch: int,
        failure_reason: str,
        now_iso: str,
    ) -> Attempt:
        """Transition IN_FLIGHT -> OUTCOME_UNKNOWN, keeping GSI2 open for recovery."""
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression=(
                    "SET #s = :unknown, #v = #v + :one, updated_at = :now, "
                    "next_poll_at_epoch = :next_poll, failure_reason = :reason, "
                    "GSI2PK = :gsi2pk, GSI2SK = :gsi2sk"
                ),
                ConditionExpression="#s = :in_flight AND #v = :expected_v",
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":unknown": _to_ddb_attr(AttemptStatus.OUTCOME_UNKNOWN.value),
                    ":in_flight": _to_ddb_attr(AttemptStatus.IN_FLIGHT.value),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":next_poll": _to_ddb_attr(next_poll_at_epoch),
                    ":reason": _to_ddb_attr(failure_reason),
                    ":gsi2pk": _to_ddb_attr("RECONCILE#OPEN"),
                    ":gsi2sk": _to_ddb_attr(f"{epoch_12d(next_poll_at_epoch)}#{attempt_id}"),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if not _is_conditional_check_failed(exc):
                raise
            current = self.get_attempt(shop_domain, shopify_order_id, attempt_id)
            if current is not None and current.status == AttemptStatus.PAID:
                return current
            raise StateConflictError(
                "Attempt could not transition IN_FLIGHT -> OUTCOME_UNKNOWN"
            ) from exc

    def transition_attempt_to_failed_pre_send(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        failure_reason: str,
        now_iso: str,
    ) -> Attempt:
        """Transition IN_FLIGHT -> FAILED_PRE_SEND and clear GSI2 open index."""
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression=(
                    "SET #s = :failed, #v = #v + :one, updated_at = :now, "
                    "failure_reason = :reason REMOVE GSI2PK, GSI2SK"
                ),
                ConditionExpression="#s = :in_flight AND #v = :expected_v",
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":failed": _to_ddb_attr(AttemptStatus.FAILED_PRE_SEND.value),
                    ":in_flight": _to_ddb_attr(AttemptStatus.IN_FLIGHT.value),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":reason": _to_ddb_attr(failure_reason),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError(
                    "Attempt could not transition IN_FLIGHT -> FAILED_PRE_SEND"
                ) from exc
            raise

    def expire_attempt(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        now_iso: str,
    ) -> Attempt:
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression=(
                    "SET #s = :expired, #v = #v + :one, updated_at = :now "
                    "REMOVE GSI2PK, GSI2SK"
                ),
                ConditionExpression=(
                    "#s IN (:reserved, :in_flight, :awaiting, :unknown) AND #v = :expected_v"
                ),
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":expired": _to_ddb_attr(AttemptStatus.EXPIRED.value),
                    ":reserved": _to_ddb_attr(AttemptStatus.RESERVED.value),
                    ":in_flight": _to_ddb_attr(AttemptStatus.IN_FLIGHT.value),
                    ":awaiting": _to_ddb_attr(AttemptStatus.AWAITING_PAYMENT.value),
                    ":unknown": _to_ddb_attr(AttemptStatus.OUTCOME_UNKNOWN.value),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Attempt could not be expired") from exc
            raise

    def supersede_attempt(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        now_iso: str,
    ) -> Attempt:
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression=(
                    "SET #s = :superseded, #v = #v + :one, updated_at = :now "
                    "REMOVE GSI2PK, GSI2SK"
                ),
                ConditionExpression="#s IN (:reserved, :awaiting) AND #v = :expected_v",
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":superseded": _to_ddb_attr(AttemptStatus.SUPERSEDED.value),
                    ":reserved": _to_ddb_attr(AttemptStatus.RESERVED.value),
                    ":awaiting": _to_ddb_attr(AttemptStatus.AWAITING_PAYMENT.value),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Attempt could not be superseded") from exc
            raise

    def update_attempt_poll_schedule(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        expected_version: int,
        next_poll_at_epoch: int,
        poll_count: int,
        now_iso: str,
        *,
        reconcile_schedule_name: str | None = None,
    ) -> Attempt:
        set_clauses = [
            "next_poll_at_epoch = :next_poll",
            "poll_count = :poll_count",
            "#v = #v + :one",
            "updated_at = :now",
            "GSI2PK = :gsi2pk",
            "GSI2SK = :gsi2sk",
        ]
        expr_values: dict[str, dict[str, Any]] = {
            ":next_poll": _to_ddb_attr(next_poll_at_epoch),
            ":poll_count": _to_ddb_attr(poll_count),
            ":one": _to_ddb_attr(1),
            ":now": _to_ddb_attr(now_iso),
            ":gsi2pk": _to_ddb_attr("RECONCILE#OPEN"),
            ":gsi2sk": _to_ddb_attr(f"{epoch_12d(next_poll_at_epoch)}#{attempt_id}"),
            ":awaiting": _to_ddb_attr(AttemptStatus.AWAITING_PAYMENT.value),
            ":unknown": _to_ddb_attr(AttemptStatus.OUTCOME_UNKNOWN.value),
            ":expected_v": _to_ddb_attr(expected_version),
        }
        if reconcile_schedule_name is not None:
            set_clauses.append("reconcile_schedule_name = :sched_name")
            expr_values[":sched_name"] = _to_ddb_attr(reconcile_schedule_name)

        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression="SET " + ", ".join(set_clauses),
                ConditionExpression="#s IN (:awaiting, :unknown) AND #v = :expected_v",
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Attempt poll schedule update conflicted") from exc
            raise

    def update_attempt_schedule_name(
        self,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        schedule_name: str,
        expected_version: int,
        now_iso: str,
    ) -> Attempt:
        """Persist EventBridge Scheduler one-time schedule name on an open Attempt."""
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr(make_attempt_sk(attempt_id)),
                },
                UpdateExpression=(
                    "SET reconcile_schedule_name = :sched_name, #v = #v + :one, updated_at = :now"
                ),
                ConditionExpression="attribute_exists(PK) AND #v = :expected_v",
                ExpressionAttributeNames={"#v": "version"},
                ExpressionAttributeValues={
                    ":sched_name": _to_ddb_attr(schedule_name),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                },
                ReturnValues="ALL_NEW",
            )
            return Attempt.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Attempt schedule name update conflicted") from exc
            raise

    def find_attempt_by_payable_id(self, payable_id: str) -> Attempt | None:
        resp = self._client.query(
            TableName=self.table_name,
            IndexName="GSI1",
            KeyConditionExpression="GSI1PK = :pk",
            ExpressionAttributeValues={":pk": _to_ddb_attr(make_payable_gsi1pk(payable_id))},
            Limit=1,
        )
        items = resp.get("Items", [])
        if not items:
            return None
        return Attempt.model_validate(_from_ddb_item(items[0]))

    def find_attempt_by_tx_id(self, transaction_id: str) -> Attempt | None:
        resp = self._client.query(
            TableName=self.table_name,
            IndexName="GSI1",
            KeyConditionExpression="GSI1PK = :pk",
            ExpressionAttributeValues={":pk": _to_ddb_attr(make_tx_gsi1pk(transaction_id))},
            Limit=1,
        )
        items = resp.get("Items", [])
        if not items:
            return None
        return Attempt.model_validate(_from_ddb_item(items[0]))

    def find_attempt_by_payment_link_id(self, payment_link_id: str) -> Attempt | None:
        resp = self._client.query(
            TableName=self.table_name,
            IndexName="GSI1",
            KeyConditionExpression="GSI1PK = :pk",
            ExpressionAttributeValues={
                ":pk": _to_ddb_attr(make_payment_link_gsi1pk(payment_link_id))
            },
            Limit=1,
        )
        items = resp.get("Items", [])
        if not items:
            return None
        return Attempt.model_validate(_from_ddb_item(items[0]))

    def resolve_attempt_for_webhook(
        self,
        *,
        transaction_id: str | None = None,
        payable_id: str | None = None,
        payment_link_id: str | None = None,
        shop_domain: str | None = None,
        shopify_order_id: str | None = None,
        connector_attempt_ref: str | None = None,
    ) -> Attempt | None:
        """Resolve an Attempt via GSI1 (tx_id, payment_link_id, or payable_id) with PK/SK fallback."""
        if transaction_id:
            found = self.find_attempt_by_tx_id(transaction_id)
            if found is not None:
                return found
        if payment_link_id:
            found = self.find_attempt_by_payment_link_id(payment_link_id)
            if found is not None:
                return found
        if payable_id:
            found = self.find_attempt_by_payable_id(payable_id)
            if found is not None:
                return found
        if shop_domain and shopify_order_id and connector_attempt_ref:
            return self.get_attempt(shop_domain, shopify_order_id, connector_attempt_ref)
        return None

    # ------------------------------------------------------------------
    # Atomic payment application & ledger
    # ------------------------------------------------------------------

    def get_pey_transaction(self, transaction_id: str) -> PeyTransactionLedger | None:
        resp = self._client.get_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_tx_ledger_pk(transaction_id)),
                "SK": _to_ddb_attr("LEDGER"),
            },
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not item:
            return None
        return PeyTransactionLedger.model_validate(_from_ddb_item(item))

    def apply_verified_payment(
        self,
        *,
        shop_domain: str,
        shopify_order_id: str,
        attempt_id: str,
        transaction_id: str,
        amount_centavos: int,
        channel: Channel,
        payable_id: str,
        source: Literal["webhook", "poll"],
        now_epoch: int,
        now_iso: str,
        tip_amount_centavos: int = 0,
        overpayment_tolerance_centavos: int = 0,
        forced_review_reason: str | None = None,
        max_retries: int = 3,
    ) -> ApplyPaymentResult:
        """Atomically record PEY_TX ledger, update Order, and update Attempt via TransactWriteItems."""
        for _ in range(max_retries):
            order = self.get_order(shop_domain, shopify_order_id)
            attempt = self.get_attempt(shop_domain, shopify_order_id, attempt_id)
            if order is None or attempt is None:
                raise StateConflictError("Order or Attempt missing for payment application")

            existing_ledger = self.get_pey_transaction(transaction_id)
            if existing_ledger is not None:
                return ApplyPaymentResult(
                    order=order,
                    attempt=attempt,
                    ledger=existing_ledger,
                    is_duplicate=True,
                )

            review_reason = forced_review_reason
            if review_reason is None:
                if (
                    attempt.status
                    in {
                        AttemptStatus.EXPIRED,
                        AttemptStatus.SUPERSEDED,
                        AttemptStatus.FAILED_PRE_SEND,
                    }
                    or order.status in {OrderStatus.EXPIRED, OrderStatus.CANCELLED}
                ):
                    review_reason = "LATE_PAYMENT_AFTER_EXPIRY"
                elif attempt.status == AttemptStatus.PAID:
                    review_reason = "OVERPAYMENT"
                elif (order.paid_amount_centavos + amount_centavos) > (
                    order.expected_amount_centavos + overpayment_tolerance_centavos
                ):
                    review_reason = "OVERPAYMENT"

            new_paid = order.paid_amount_centavos + amount_centavos
            payment_record = PaymentRecord(
                transaction_id=transaction_id,
                amount_centavos=amount_centavos,
                tip_amount_centavos=tip_amount_centavos,
                channel=channel,
                payable_id=payable_id,
                source=source,
                applied_at=now_iso,
            )
            new_payments = [p.model_dump(mode="json") for p in order.payments] + [
                payment_record.model_dump(mode="json")
            ]

            keep_attempt_open = False
            if review_reason is not None:
                ledger_status = LedgerStatus.IN_REVIEW
                new_order_status = OrderStatus.NEEDS_REVIEW
                set_pending_sync = False
                if attempt.status in {
                    AttemptStatus.RESERVED,
                    AttemptStatus.IN_FLIGHT,
                    AttemptStatus.AWAITING_PAYMENT,
                    AttemptStatus.OUTCOME_UNKNOWN,
                }:
                    new_attempt_status = (
                        AttemptStatus.EXPIRED
                        if review_reason == "LATE_PAYMENT_AFTER_EXPIRY"
                        else AttemptStatus.PAID
                    )
                else:
                    new_attempt_status = attempt.status
            elif order.status == OrderStatus.NEEDS_REVIEW:
                ledger_status = LedgerStatus.APPLIED
                new_order_status = OrderStatus.NEEDS_REVIEW
                set_pending_sync = False
                new_attempt_status = AttemptStatus.PAID
            else:
                ledger_status = LedgerStatus.APPLIED
                new_order_status = (
                    OrderStatus.PAID
                    if new_paid >= order.expected_amount_centavos
                    else OrderStatus.PARTIALLY_PAID
                )
                set_pending_sync = (
                    new_order_status == OrderStatus.PAID
                    and not order.shopify_marked_paid
                    and order.shopify_sync_status != ShopifySyncStatus.SYNCED
                )
                if attempt.is_multiple_payments and new_paid < order.expected_amount_centavos:
                    keep_attempt_open = True
                    new_attempt_status = AttemptStatus.AWAITING_PAYMENT
                else:
                    new_attempt_status = AttemptStatus.PAID

            ledger = PeyTransactionLedger(
                transaction_id=transaction_id,
                shop_domain=shop_domain,
                shopify_order_id=shopify_order_id,
                attempt_id=attempt_id,
                payable_id=payable_id,
                amount_centavos=amount_centavos,
                currency="MXN",
                ledger_status=ledger_status,
                review_reason=review_reason,
                first_seen_source=source,
                created_at=now_iso,
            )

            order_set_clauses = [
                "#v = #v + :one",
                "payments = :payments",
                "paid_amount_centavos = :paid_amount",
                "#s = :order_status",
                "updated_at = :now",
            ]
            order_expr_values: dict[str, dict[str, Any]] = {
                ":one": _to_ddb_attr(1),
                ":payments": _to_ddb_attr(new_payments),
                ":paid_amount": _to_ddb_attr(new_paid),
                ":order_status": _to_ddb_attr(new_order_status.value),
                ":now": _to_ddb_attr(now_iso),
                ":expected_order_v": _to_ddb_attr(order.version),
            }
            if review_reason is not None:
                order_set_clauses.append("review_reason = :review_reason")
                order_expr_values[":review_reason"] = _to_ddb_attr(review_reason)
            if set_pending_sync:
                order_set_clauses.extend(
                    [
                        "shopify_sync_status = :pending_sync",
                        "GSI2PK = :sync_gsi2pk",
                        "GSI2SK = :sync_gsi2sk",
                    ]
                )
                order_expr_values[":pending_sync"] = _to_ddb_attr(
                    ShopifySyncStatus.PENDING_SYNC.value
                )
                order_expr_values[":sync_gsi2pk"] = _to_ddb_attr("RECONCILE#SHOPIFY_SYNC")
                order_expr_values[":sync_gsi2sk"] = _to_ddb_attr(
                    f"{epoch_12d(now_epoch)}#{shop_domain}#{shopify_order_id}"
                )

            order_remove_clauses: list[str] = []
            if review_reason is not None or order.status == OrderStatus.NEEDS_REVIEW:
                order_remove_clauses.extend(["GSI2PK", "GSI2SK"])
                if not order.shopify_marked_paid:
                    order_set_clauses.append("shopify_sync_status = :not_ready")
                    order_expr_values[":not_ready"] = _to_ddb_attr(
                        ShopifySyncStatus.NOT_READY.value
                    )
                    order_remove_clauses.append("shopify_sync_lease_until_epoch")
            if (
                order.status == OrderStatus.EXPIRED
                and order.shopify_restock_status == "PENDING_RESTOCK"
            ):
                order_set_clauses.append("shopify_restock_status = :restock_none")
                order_expr_values[":restock_none"] = _to_ddb_attr("NONE")

            order_update_expr = "SET " + ", ".join(order_set_clauses)
            if order_remove_clauses:
                order_update_expr += " REMOVE " + ", ".join(order_remove_clauses)

            attempt_set_clauses = [
                "#s = :attempt_status",
                "#v = #v + :one",
                "updated_at = :now",
                "pey_transaction_id = :tx_id",
            ]
            attempt_expr_values: dict[str, dict[str, Any]] = {
                ":attempt_status": _to_ddb_attr(new_attempt_status.value),
                ":one": _to_ddb_attr(1),
                ":now": _to_ddb_attr(now_iso),
                ":tx_id": _to_ddb_attr(transaction_id),
                ":expected_attempt_v": _to_ddb_attr(attempt.version),
            }
            if not attempt.pey_payable_id and payable_id:
                attempt_set_clauses.append("pey_payable_id = :payable_id")
                attempt_expr_values[":payable_id"] = _to_ddb_attr(payable_id)
                if (
                    not attempt.pey_qr_id
                    and not attempt.pey_transaction_id
                    and not attempt.pey_payment_link_id
                ):
                    attempt_set_clauses.append("GSI1PK = :gsi1pk")
                    attempt_set_clauses.append("GSI1SK = :gsi1sk")
                    attempt_expr_values[":gsi1pk"] = _to_ddb_attr(make_payable_gsi1pk(payable_id))
                    attempt_expr_values[":gsi1sk"] = _to_ddb_attr(attempt.sk)

            if keep_attempt_open:
                poll_epoch = attempt.next_poll_at_epoch or attempt.expires_at_epoch
                attempt_set_clauses.extend(["GSI2PK = :att_gsi2pk", "GSI2SK = :att_gsi2sk"])
                attempt_expr_values[":att_gsi2pk"] = _to_ddb_attr("RECONCILE#OPEN")
                attempt_expr_values[":att_gsi2sk"] = _to_ddb_attr(
                    f"{epoch_12d(poll_epoch)}#{attempt.attempt_id}"
                )
                attempt_update_expr = "SET " + ", ".join(attempt_set_clauses)
            else:
                attempt_update_expr = (
                    "SET " + ", ".join(attempt_set_clauses) + " REMOVE GSI2PK, GSI2SK"
                )

            transact_items = [
                {
                    "Put": {
                        "TableName": self.table_name,
                        "Item": self._ledger_to_item(ledger),
                        "ConditionExpression": "attribute_not_exists(PK)",
                    }
                },
                {
                    "Update": {
                        "TableName": self.table_name,
                        "Key": {
                            "PK": _to_ddb_attr(order.pk),
                            "SK": _to_ddb_attr("META"),
                        },
                        "UpdateExpression": order_update_expr,
                        "ConditionExpression": "attribute_exists(PK) AND #v = :expected_order_v",
                        "ExpressionAttributeNames": {"#v": "version", "#s": "status"},
                        "ExpressionAttributeValues": order_expr_values,
                    }
                },
                {
                    "Update": {
                        "TableName": self.table_name,
                        "Key": {
                            "PK": _to_ddb_attr(attempt.pk),
                            "SK": _to_ddb_attr(attempt.sk),
                        },
                        "UpdateExpression": attempt_update_expr,
                        "ConditionExpression": "attribute_exists(PK) AND #v = :expected_attempt_v",
                        "ExpressionAttributeNames": {"#v": "version", "#s": "status"},
                        "ExpressionAttributeValues": attempt_expr_values,
                    }
                },
            ]

            try:
                self._client.transact_write_items(TransactItems=transact_items)
                reloaded_order = self.get_order(shop_domain, shopify_order_id)
                reloaded_attempt = self.get_attempt(shop_domain, shopify_order_id, attempt_id)
                if reloaded_order is None or reloaded_attempt is None:
                    raise StateConflictError("Applied payment entities could not be reloaded")
                return ApplyPaymentResult(
                    order=reloaded_order,
                    attempt=reloaded_attempt,
                    ledger=ledger,
                    is_duplicate=False,
                )
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code not in {"TransactionCanceledException", "ConditionalCheckFailedException"}:
                    raise
                existing_after = self.get_pey_transaction(transaction_id)
                if existing_after is not None:
                    reloaded_order = self.get_order(shop_domain, shopify_order_id) or order
                    reloaded_attempt = (
                        self.get_attempt(shop_domain, shopify_order_id, attempt_id) or attempt
                    )
                    return ApplyPaymentResult(
                        order=reloaded_order,
                        attempt=reloaded_attempt,
                        ledger=existing_after,
                        is_duplicate=True,
                    )
                reasons = exc.response.get("CancellationReasons", [])
                if reasons and reasons[0].get("Code") == "ConditionalCheckFailed":
                    existing_after = self.get_pey_transaction(transaction_id)
                    if existing_after is not None:
                        reloaded_order = self.get_order(shop_domain, shopify_order_id) or order
                        reloaded_attempt = (
                            self.get_attempt(shop_domain, shopify_order_id, attempt_id) or attempt
                        )
                        return ApplyPaymentResult(
                            order=reloaded_order,
                            attempt=reloaded_attempt,
                            ledger=existing_after,
                            is_duplicate=True,
                        )
                continue

        raise StateConflictError(
            "Exceeded max retries applying verified payment due to concurrent modifications"
        )

    # ------------------------------------------------------------------
    # Webhook inbox operations
    # ------------------------------------------------------------------

    def get_webhook_inbox(
        self, provider: WebhookProvider | str, delivery_id: str
    ) -> WebhookInbox | None:
        resp = self._client.get_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_webhook_pk(provider, delivery_id)),
                "SK": _to_ddb_attr("INBOX"),
            },
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not item:
            return None
        return WebhookInbox.model_validate(_from_ddb_item(item))

    def claim_webhook_delivery(
        self,
        *,
        provider: WebhookProvider,
        delivery_id: str,
        payload_sha256: str,
        event_type: str,
        now_epoch: int,
        now_iso: str,
        lease_seconds: int = 30,
        ttl_seconds: int = 2592000,
    ) -> tuple[WebhookInbox, bool]:
        """Claim a webhook delivery lease atomically, reclaiming expired or failed leases."""
        inbox = WebhookInbox(
            provider=provider,
            delivery_id=delivery_id,
            payload_sha256=payload_sha256,
            event_type=event_type,
            processing_status=WebhookProcessingStatus.RECEIVED,
            locked_until_epoch=now_epoch + lease_seconds,
            received_at=now_iso,
            ttl_epoch=now_epoch + ttl_seconds,
        )
        try:
            self._client.put_item(
                TableName=self.table_name,
                Item=self._inbox_to_item(inbox),
                ConditionExpression="attribute_not_exists(PK)",
            )
            return inbox, True
        except ClientError as exc:
            if not _is_conditional_check_failed(exc):
                raise

        existing = self.get_webhook_inbox(provider, delivery_id)
        if existing is None:
            raise StateConflictError("Webhook inbox collision occurred but record disappeared")
        if existing.payload_sha256 != payload_sha256:
            raise WebhookConflictError(
                "Webhook delivery_id reused with different payload digest",
                delivery_id=delivery_id,
            )
        if existing.processing_status == WebhookProcessingStatus.PROCESSED:
            return existing, False

        if existing.processing_status == WebhookProcessingStatus.FAILED or (
            existing.processing_status == WebhookProcessingStatus.RECEIVED
            and existing.locked_until_epoch <= now_epoch
        ):
            try:
                resp = self._client.update_item(
                    TableName=self.table_name,
                    Key={
                        "PK": _to_ddb_attr(make_webhook_pk(provider, delivery_id)),
                        "SK": _to_ddb_attr("INBOX"),
                    },
                    UpdateExpression=(
                        "SET processing_status = :received, locked_until_epoch = :new_lock, "
                        "received_at = :now_iso, ttl_epoch = :new_ttl REMOVE error_message"
                    ),
                    ConditionExpression=(
                        "processing_status = :failed OR "
                        "(processing_status = :received AND locked_until_epoch <= :now_epoch)"
                    ),
                    ExpressionAttributeValues={
                        ":received": _to_ddb_attr(WebhookProcessingStatus.RECEIVED.value),
                        ":failed": _to_ddb_attr(WebhookProcessingStatus.FAILED.value),
                        ":new_lock": _to_ddb_attr(now_epoch + lease_seconds),
                        ":now_iso": _to_ddb_attr(now_iso),
                        ":new_ttl": _to_ddb_attr(now_epoch + ttl_seconds),
                        ":now_epoch": _to_ddb_attr(now_epoch),
                    },
                    ReturnValues="ALL_NEW",
                )
                return WebhookInbox.model_validate(_from_ddb_item(resp["Attributes"])), True
            except ClientError as exc:
                if _is_conditional_check_failed(exc):
                    reloaded = self.get_webhook_inbox(provider, delivery_id) or existing
                    return reloaded, False
                raise

        return existing, False

    def complete_webhook_delivery(
        self, provider: WebhookProvider, delivery_id: str
    ) -> WebhookInbox:
        resp = self._client.update_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_webhook_pk(provider, delivery_id)),
                "SK": _to_ddb_attr("INBOX"),
            },
            UpdateExpression="SET processing_status = :processed REMOVE error_message",
            ConditionExpression="attribute_exists(PK)",
            ExpressionAttributeValues={
                ":processed": _to_ddb_attr(WebhookProcessingStatus.PROCESSED.value),
            },
            ReturnValues="ALL_NEW",
        )
        return WebhookInbox.model_validate(_from_ddb_item(resp["Attributes"]))

    def fail_webhook_delivery(
        self, provider: WebhookProvider, delivery_id: str, error_message: str
    ) -> WebhookInbox:
        resp = self._client.update_item(
            TableName=self.table_name,
            Key={
                "PK": _to_ddb_attr(make_webhook_pk(provider, delivery_id)),
                "SK": _to_ddb_attr("INBOX"),
            },
            UpdateExpression="SET processing_status = :failed, error_message = :err",
            ConditionExpression="attribute_exists(PK)",
            ExpressionAttributeValues={
                ":failed": _to_ddb_attr(WebhookProcessingStatus.FAILED.value),
                ":err": _to_ddb_attr(error_message[:500]),
            },
            ReturnValues="ALL_NEW",
        )
        return WebhookInbox.model_validate(_from_ddb_item(resp["Attributes"]))

    # ------------------------------------------------------------------
    # GSI2 reconciliation & Shopify sync outbox operations
    # ------------------------------------------------------------------

    def query_open_reconciliation_attempts(
        self, now_epoch: int, *, limit: int = 50
    ) -> list[Attempt]:
        resp = self._client.query(
            TableName=self.table_name,
            IndexName="GSI2",
            KeyConditionExpression="GSI2PK = :pk AND GSI2SK <= :sk_upper",
            ExpressionAttributeValues={
                ":pk": _to_ddb_attr("RECONCILE#OPEN"),
                ":sk_upper": _to_ddb_attr(f"{epoch_12d(now_epoch)}#~"),
            },
            Limit=limit,
        )
        return [Attempt.model_validate(_from_ddb_item(i)) for i in resp.get("Items", [])]

    def query_pending_shopify_syncs(self, now_epoch: int, *, limit: int = 50) -> list[Order]:
        resp = self._client.query(
            TableName=self.table_name,
            IndexName="GSI2",
            KeyConditionExpression="GSI2PK = :pk AND GSI2SK <= :sk_upper",
            ExpressionAttributeValues={
                ":pk": _to_ddb_attr("RECONCILE#SHOPIFY_SYNC"),
                ":sk_upper": _to_ddb_attr(f"{epoch_12d(now_epoch)}#~"),
            },
            Limit=limit,
        )
        return [Order.model_validate(_from_ddb_item(i)) for i in resp.get("Items", [])]

    def claim_shopify_sync(
        self,
        shop_domain: str,
        shopify_order_id: str,
        expected_version: int,
        now_epoch: int,
        now_iso: str,
        *,
        lease_seconds: int = 60,
    ) -> Order:
        lease_until = now_epoch + lease_seconds
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_sync_status = :syncing, "
                    "shopify_sync_attempts = shopify_sync_attempts + :one, "
                    "shopify_sync_lease_until_epoch = :lease_until, "
                    "#v = #v + :one, updated_at = :now, "
                    "GSI2PK = :gsi2pk, GSI2SK = :gsi2sk"
                ),
                ConditionExpression=(
                    "attribute_exists(PK) AND #v = :expected_v AND #s = :paid AND "
                    "shopify_marked_paid = :false AND "
                    "(shopify_sync_status IN (:pending, :failed) OR "
                    "(shopify_sync_status = :syncing AND shopify_sync_lease_until_epoch <= :now_epoch))"
                ),
                ExpressionAttributeNames={"#v": "version", "#s": "status"},
                ExpressionAttributeValues={
                    ":syncing": _to_ddb_attr(ShopifySyncStatus.SYNCING.value),
                    ":pending": _to_ddb_attr(ShopifySyncStatus.PENDING_SYNC.value),
                    ":failed": _to_ddb_attr(ShopifySyncStatus.SYNC_FAILED.value),
                    ":paid": _to_ddb_attr(OrderStatus.PAID.value),
                    ":false": _to_ddb_attr(False),
                    ":one": _to_ddb_attr(1),
                    ":lease_until": _to_ddb_attr(lease_until),
                    ":now": _to_ddb_attr(now_iso),
                    ":now_epoch": _to_ddb_attr(now_epoch),
                    ":expected_v": _to_ddb_attr(expected_version),
                    ":gsi2pk": _to_ddb_attr("RECONCILE#SHOPIFY_SYNC"),
                    ":gsi2sk": _to_ddb_attr(
                        f"{epoch_12d(lease_until)}#{shop_domain}#{shopify_order_id}"
                    ),
                },
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Could not claim Shopify sync lease") from exc
            raise

    def complete_shopify_sync(
        self,
        shop_domain: str,
        shopify_order_id: str,
        shopify_order_gid: str,
        now_iso: str,
        expected_version: int | None = None,
    ) -> Order:
        cond_expr = "attribute_exists(PK) AND #s = :paid AND shopify_sync_status = :syncing"
        expr_values: dict[str, dict[str, Any]] = {
            ":paid": _to_ddb_attr(OrderStatus.PAID.value),
            ":synced": _to_ddb_attr(ShopifySyncStatus.SYNCED.value),
            ":syncing": _to_ddb_attr(ShopifySyncStatus.SYNCING.value),
            ":true": _to_ddb_attr(True),
            ":gid": _to_ddb_attr(shopify_order_gid),
            ":now": _to_ddb_attr(now_iso),
            ":one": _to_ddb_attr(1),
        }
        if expected_version is not None:
            cond_expr += " AND #v = :expected_v"
            expr_values[":expected_v"] = _to_ddb_attr(expected_version)
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_sync_status = :synced, shopify_marked_paid = :true, "
                    "shopify_mark_paid_at = :now, shopify_order_gid = :gid, "
                    "#v = #v + :one, updated_at = :now "
                    "REMOVE GSI2PK, GSI2SK, shopify_sync_lease_until_epoch"
                ),
                ConditionExpression=cond_expr,
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Could not complete Shopify sync") from exc
            raise

    def fail_shopify_sync(
        self,
        shop_domain: str,
        shopify_order_id: str,
        next_retry_epoch: int,
        now_iso: str,
        expected_version: int | None = None,
    ) -> Order:
        cond_expr = "attribute_exists(PK) AND #s = :paid AND shopify_sync_status = :syncing"
        expr_values: dict[str, dict[str, Any]] = {
            ":paid": _to_ddb_attr(OrderStatus.PAID.value),
            ":failed": _to_ddb_attr(ShopifySyncStatus.SYNC_FAILED.value),
            ":syncing": _to_ddb_attr(ShopifySyncStatus.SYNCING.value),
            ":one": _to_ddb_attr(1),
            ":now": _to_ddb_attr(now_iso),
            ":gsi2pk": _to_ddb_attr("RECONCILE#SHOPIFY_SYNC"),
            ":gsi2sk": _to_ddb_attr(
                f"{epoch_12d(next_retry_epoch)}#{shop_domain}#{shopify_order_id}"
            ),
        }
        if expected_version is not None:
            cond_expr += " AND #v = :expected_v"
            expr_values[":expected_v"] = _to_ddb_attr(expected_version)
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_sync_status = :failed, #v = #v + :one, updated_at = :now, "
                    "GSI2PK = :gsi2pk, GSI2SK = :gsi2sk "
                    "REMOVE shopify_sync_lease_until_epoch"
                ),
                ConditionExpression=cond_expr,
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Could not mark Shopify sync as failed") from exc
            raise

    # ------------------------------------------------------------------
    # Expired order cancellation / restock & receipt notification state
    # ------------------------------------------------------------------

    def mark_order_expired_if_unpaid(
        self,
        shop_domain: str,
        shopify_order_id: str,
        expected_version: int,
        now_iso: str,
    ) -> Order:
        """Expire an unpaid PENDING_PAYMENT/CODI_ISSUED order; set PENDING_RESTOCK for Orders."""
        order = self.get_order(shop_domain, shopify_order_id)
        if order is None:
            raise StateConflictError("Order not found for expiry")
        restock_status = (
            "PENDING_RESTOCK"
            if (order.shopify_order_gid or "").startswith("gid://shopify/Order/")
            else "NONE"
        )
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET #s = :expired, shopify_restock_status = :restock_status, "
                    "#v = #v + :one, updated_at = :now"
                ),
                ConditionExpression=(
                    "attribute_exists(PK) AND #v = :expected_v AND #s IN (:pending, :issued) "
                    "AND paid_amount_centavos = :zero AND shopify_marked_paid = :false"
                ),
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues={
                    ":expired": _to_ddb_attr(OrderStatus.EXPIRED.value),
                    ":restock_status": _to_ddb_attr(restock_status),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                    ":expected_v": _to_ddb_attr(expected_version),
                    ":pending": _to_ddb_attr(OrderStatus.PENDING_PAYMENT.value),
                    ":issued": _to_ddb_attr(OrderStatus.CODI_ISSUED.value),
                    ":zero": _to_ddb_attr(0),
                    ":false": _to_ddb_attr(False),
                },
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Could not expire unpaid order") from exc
            raise

    def complete_shopify_restock(
        self,
        shop_domain: str,
        shopify_order_id: str,
        now_iso: str,
        expected_version: int | None = None,
    ) -> Order:
        """Mark an EXPIRED order as RESTOCKED after `orderCancel(restock: true)`."""
        cond_expr = (
            "attribute_exists(PK) AND #s = :expired AND paid_amount_centavos = :zero "
            "AND shopify_restock_status IN (:pending_restock, :restock_failed)"
        )
        expr_values: dict[str, dict[str, Any]] = {
            ":restocked": _to_ddb_attr("RESTOCKED"),
            ":expired": _to_ddb_attr(OrderStatus.EXPIRED.value),
            ":zero": _to_ddb_attr(0),
            ":pending_restock": _to_ddb_attr("PENDING_RESTOCK"),
            ":restock_failed": _to_ddb_attr("RESTOCK_FAILED"),
            ":one": _to_ddb_attr(1),
            ":now": _to_ddb_attr(now_iso),
        }
        if expected_version is not None:
            cond_expr += " AND #v = :expected_v"
            expr_values[":expected_v"] = _to_ddb_attr(expected_version)
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_restock_status = :restocked, #v = #v + :one, updated_at = :now"
                ),
                ConditionExpression=cond_expr,
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Could not complete Shopify restock") from exc
            raise

    def fail_shopify_restock(
        self,
        shop_domain: str,
        shopify_order_id: str,
        now_iso: str,
        expected_version: int | None = None,
    ) -> Order:
        """Mark an EXPIRED order's restock attempt as RESTOCK_FAILED."""
        cond_expr = (
            "attribute_exists(PK) AND #s = :expired AND paid_amount_centavos = :zero "
            "AND shopify_restock_status = :pending_restock"
        )
        expr_values: dict[str, dict[str, Any]] = {
            ":restock_failed": _to_ddb_attr("RESTOCK_FAILED"),
            ":expired": _to_ddb_attr(OrderStatus.EXPIRED.value),
            ":zero": _to_ddb_attr(0),
            ":pending_restock": _to_ddb_attr("PENDING_RESTOCK"),
            ":one": _to_ddb_attr(1),
            ":now": _to_ddb_attr(now_iso),
        }
        if expected_version is not None:
            cond_expr += " AND #v = :expected_v"
            expr_values[":expected_v"] = _to_ddb_attr(expected_version)
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression=(
                    "SET shopify_restock_status = :restock_failed, "
                    "#v = #v + :one, updated_at = :now"
                ),
                ConditionExpression=cond_expr,
                ExpressionAttributeNames={"#s": "status", "#v": "version"},
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Could not mark Shopify restock as failed") from exc
            raise

    def mark_receipt_notified(
        self,
        shop_domain: str,
        shopify_order_id: str,
        now_iso: str,
    ) -> Order:
        """Atomically record receipt_notified=True at most once per Order."""
        try:
            resp = self._client.update_item(
                TableName=self.table_name,
                Key={
                    "PK": _to_ddb_attr(make_order_pk(shop_domain, shopify_order_id)),
                    "SK": _to_ddb_attr("META"),
                },
                UpdateExpression="SET receipt_notified = :true, #v = #v + :one, updated_at = :now",
                ConditionExpression=(
                    "attribute_exists(PK) AND "
                    "(attribute_not_exists(receipt_notified) OR receipt_notified = :false)"
                ),
                ExpressionAttributeNames={"#v": "version"},
                ExpressionAttributeValues={
                    ":true": _to_ddb_attr(True),
                    ":false": _to_ddb_attr(False),
                    ":one": _to_ddb_attr(1),
                    ":now": _to_ddb_attr(now_iso),
                },
                ReturnValues="ALL_NEW",
            )
            return Order.model_validate(_from_ddb_item(resp["Attributes"]))
        except ClientError as exc:
            if _is_conditional_check_failed(exc):
                raise StateConflictError("Receipt already notified or order missing") from exc
            raise
