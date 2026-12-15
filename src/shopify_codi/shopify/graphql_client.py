"""Shopify Admin GraphQL client for DraftOrder completion, orderMarkAsPaid, and orderCancel."""

from __future__ import annotations

import re
from typing import Any

import httpx

from shopify_codi.domain.exceptions import ShopifyApiError

_SAFE_SHOP_DOMAIN_RE = re.compile(r"^[a-z0-9][a-z0-9\-]*(\.[a-z0-9\-]+)+$")

_DRAFT_ORDER_COMPLETE_MUTATION = """
mutation draftOrderComplete($id: ID!) {
  draftOrderComplete(id: $id) {
    draftOrder {
      id
      order {
        id
      }
    }
    userErrors {
      field
      message
    }
  }
}
""".strip()

_ORDER_MARK_AS_PAID_MUTATION = """
mutation orderMarkAsPaid($input: OrderMarkAsPaidInput!) {
  orderMarkAsPaid(input: $input) {
    order {
      id
      displayFinancialStatus
    }
    userErrors {
      field
      message
    }
  }
}
""".strip()

_ORDER_CANCEL_MUTATION = """
mutation orderCancel(
  $orderId: ID!,
  $reason: OrderCancelReason!,
  $restock: Boolean!,
  $notifyCustomer: Boolean!,
  $staffNote: String
) {
  orderCancel(
    orderId: $orderId,
    reason: $reason,
    restock: $restock,
    notifyCustomer: $notifyCustomer,
    staffNote: $staffNote
  ) {
    job {
      id
      done
    }
    orderCancelUserErrors {
      field
      message
      code
    }
  }
}
""".strip()


def _validate_shop_domain(shop_domain: str) -> str:
    cleaned = (shop_domain or "").strip().lower()
    if not _SAFE_SHOP_DOMAIN_RE.match(cleaned):
        raise ShopifyApiError(f"Invalid shop_domain for GraphQL request: {shop_domain!r}")
    return cleaned


def _is_already_paid_user_error(user_errors: list[dict[str, Any]]) -> bool:
    for err in user_errors:
        msg = str(err.get("message") or "").lower()
        if "already" in msg and "paid" in msg:
            return True
        if "cannot be marked as paid" in msg and "paid" in msg:
            return True
    return False


def _is_already_cancelled_user_error(user_errors: list[dict[str, Any]]) -> bool:
    for err in user_errors:
        code = str(err.get("code") or "").strip().upper()
        msg = str(err.get("message") or "").lower()
        if code in {"ALREADY_CANCELLED", "ALREADY_CANCELED"}:
            return True
        if "already" in msg and ("cancel" in msg):
            return True
    return False


class ShopifyAdminGraphQLClient:
    """Thin Shopify Admin GraphQL client with injectable httpx.BaseTransport."""

    def __init__(
        self,
        *,
        admin_token: str,
        api_version: str = "2026-10",
        timeout_seconds: float = 8.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._admin_token = admin_token
        self._api_version = api_version
        self._client = httpx.Client(timeout=timeout_seconds, transport=transport)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> ShopifyAdminGraphQLClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _execute(
        self,
        shop_domain: str,
        query: str,
        variables: dict[str, Any],
    ) -> dict[str, Any]:
        safe_domain = _validate_shop_domain(shop_domain)
        if not self._admin_token:
            raise ShopifyApiError("Missing Shopify Admin API access token", retryable=False)

        url = f"https://{safe_domain}/admin/api/{self._api_version}/graphql.json"
        headers = {
            "X-Shopify-Access-Token": self._admin_token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        try:
            resp = self._client.post(
                url,
                headers=headers,
                json={"query": query, "variables": variables},
            )
        except httpx.TimeoutException as exc:
            raise ShopifyApiError("Shopify GraphQL request timed out", retryable=True) from exc
        except httpx.RequestError as exc:
            raise ShopifyApiError(f"Shopify GraphQL transport error: {exc}", retryable=True) from exc

        if resp.status_code == 429 or resp.status_code >= 500:
            raise ShopifyApiError(
                f"Shopify GraphQL transient HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=True,
            )
        if resp.status_code >= 400:
            raise ShopifyApiError(
                f"Shopify GraphQL rejected request with HTTP {resp.status_code}",
                status_code=resp.status_code,
                retryable=False,
            )

        try:
            body = resp.json()
        except ValueError as exc:
            raise ShopifyApiError(
                "Shopify GraphQL returned invalid JSON",
                status_code=resp.status_code,
                retryable=True,
            ) from exc

        errors = body.get("errors")
        if errors:
            raise ShopifyApiError(
                f"Shopify GraphQL top-level errors: {errors}",
                status_code=resp.status_code,
                retryable=False,
            )

        data = body.get("data")
        if not isinstance(data, dict):
            raise ShopifyApiError(
                "Shopify GraphQL response missing data object",
                status_code=resp.status_code,
                retryable=False,
            )
        return data

    def draft_order_complete(self, shop_domain: str, draft_order_gid: str) -> str:
        """Complete a Shopify DraftOrder and return the resulting Order GID."""
        if not draft_order_gid.startswith("gid://shopify/DraftOrder/"):
            raise ShopifyApiError(
                f"draft_order_complete requires a DraftOrder GID, got {draft_order_gid!r}"
            )

        data = self._execute(
            shop_domain,
            _DRAFT_ORDER_COMPLETE_MUTATION,
            {"id": draft_order_gid},
        )
        payload = data.get("draftOrderComplete")
        if not isinstance(payload, dict):
            raise ShopifyApiError("Shopify draftOrderComplete payload missing")

        user_errors = payload.get("userErrors") or []
        draft_order = payload.get("draftOrder") or {}
        order = draft_order.get("order") or {}
        order_gid = order.get("id")

        if user_errors:
            if isinstance(order_gid, str) and order_gid.startswith("gid://shopify/Order/"):
                return order_gid
            raise ShopifyApiError(
                "Shopify draftOrderComplete returned userErrors",
                user_errors=user_errors,
            )

        if not isinstance(order_gid, str) or not order_gid.startswith("gid://shopify/Order/"):
            raise ShopifyApiError("Shopify draftOrderComplete did not return an Order GID")
        return order_gid

    def order_mark_as_paid(self, shop_domain: str, order_gid: str) -> dict[str, Any]:
        """Mark a Shopify Order as paid via Admin GraphQL `orderMarkAsPaid`."""
        if not order_gid.startswith("gid://shopify/Order/"):
            raise ShopifyApiError(
                f"orderMarkAsPaid requires an Order GID, got {order_gid!r}"
            )

        data = self._execute(
            shop_domain,
            _ORDER_MARK_AS_PAID_MUTATION,
            {"input": {"id": order_gid}},
        )
        payload = data.get("orderMarkAsPaid")
        if not isinstance(payload, dict):
            raise ShopifyApiError("Shopify orderMarkAsPaid payload missing")

        user_errors = payload.get("userErrors") or []
        order_obj = payload.get("order")
        if user_errors:
            display_status = (
                str(order_obj.get("displayFinancialStatus") or "").upper()
                if isinstance(order_obj, dict)
                else ""
            )
            if display_status == "PAID" or _is_already_paid_user_error(user_errors):
                return {
                    "order": order_obj or {"id": order_gid, "displayFinancialStatus": "PAID"},
                    "already_paid": True,
                    "userErrors": user_errors,
                }
            raise ShopifyApiError(
                "Shopify orderMarkAsPaid returned userErrors",
                user_errors=user_errors,
            )

        return {
            "order": order_obj or {"id": order_gid, "displayFinancialStatus": "PAID"},
            "already_paid": False,
            "userErrors": [],
        }

    def order_cancel(
        self,
        shop_domain: str,
        order_gid: str,
        *,
        reason: str = "DECLINED",
        restock: bool = True,
        notify_customer: bool = False,
        staff_note: str = "CoDi payment expired",
    ) -> dict[str, Any]:
        """Cancel an unpaid Shopify Order and optionally restock inventory via `orderCancel`."""
        if not order_gid.startswith("gid://shopify/Order/"):
            raise ShopifyApiError(
                f"orderCancel requires an Order GID, got {order_gid!r}"
            )
        clean_reason = (reason or "DECLINED").strip().upper()
        if not clean_reason:
            clean_reason = "DECLINED"

        data = self._execute(
            shop_domain,
            _ORDER_CANCEL_MUTATION,
            {
                "orderId": order_gid,
                "reason": clean_reason,
                "restock": bool(restock),
                "notifyCustomer": bool(notify_customer),
                "staffNote": staff_note,
            },
        )
        payload = data.get("orderCancel")
        if not isinstance(payload, dict):
            raise ShopifyApiError("Shopify orderCancel payload missing")

        user_errors = (
            payload.get("orderCancelUserErrors") or payload.get("userErrors") or []
        )
        job_obj = payload.get("job")
        if user_errors:
            if _is_already_cancelled_user_error(user_errors):
                return {
                    "job": job_obj,
                    "already_cancelled": True,
                    "orderCancelUserErrors": user_errors,
                }
            raise ShopifyApiError(
                "Shopify orderCancel returned userErrors",
                user_errors=user_errors,
            )

        return {
            "job": job_obj,
            "already_cancelled": False,
            "orderCancelUserErrors": [],
        }
