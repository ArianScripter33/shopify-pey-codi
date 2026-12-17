"""Explicit typed domain and integration exceptions."""

from __future__ import annotations

from typing import Any


class ShopifyCodiError(Exception):
    """Base exception for the Shopify CoDi-via-Pey connector."""


class DuplicateIdempotencyError(ShopifyCodiError):
    """Raised when an idempotency key collides with conflicting business attributes."""

    def __init__(self, message: str, *, existing_id: str | None = None) -> None:
        super().__init__(message)
        self.existing_id = existing_id


class WebhookConflictError(ShopifyCodiError):
    """Raised when a duplicate webhook delivery ID carries a different payload digest."""

    def __init__(self, message: str, *, delivery_id: str | None = None) -> None:
        super().__init__(message)
        self.delivery_id = delivery_id


class InvalidWebhookSignatureError(ShopifyCodiError):
    """Raised when webhook HMAC or Standard Webhooks signature verification fails."""


class InvalidSessionTokenError(ShopifyCodiError):
    """Raised when a Shopify UI Extension session token is missing, malformed, or fails verification."""


class SessionTokenForbiddenError(ShopifyCodiError):
    """Raised when a verified Shopify session token is not authorized for the requested shop or order."""


class StateConflictError(ShopifyCodiError):
    """Raised when a conditional transition fails due to invalid state or version."""


class ValidationError(ShopifyCodiError):
    """Raised when an external input or monetary/phone invariant is invalid."""


class PeyApiError(ShopifyCodiError):
    """Raised when the Pey HTTP API fails or returns an invalid payload."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        error_code: str | None = None,
        is_timeout: bool = False,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable
        self.error_code = error_code
        self.is_timeout = is_timeout


class ShopifyApiError(ShopifyCodiError):
    """Raised when the Shopify Admin GraphQL API returns an error or userErrors."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        user_errors: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable
        self.user_errors = user_errors or []
