"""AWS Lambda handlers matching infra/stack.py entrypoints with multitenant KMS & DI."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import boto3
import httpx
from pydantic import ValidationError as PydanticValidationError

from shopify_codi.config import Settings
from shopify_codi.domain.exceptions import (
    DuplicateIdempotencyError,
    InvalidSessionTokenError,
    InvalidWebhookSignatureError,
    PeyApiError,
    SessionTokenForbiddenError,
    ShopifyApiError,
    StateConflictError,
    ValidationError,
    WebhookConflictError,
)
from shopify_codi.domain.models import MerchantSecrets, redact_phone
from shopify_codi.domain.policy_interface import CodiPolicyProtocol
from shopify_codi.optimizer.policy import AdaptiveCodiPolicy
from shopify_codi.pey.client import PeyCoDiClient
from shopify_codi.services.checkout_service import CheckoutService
from shopify_codi.services.receipt_notifier import ReceiptNotifierProtocol
from shopify_codi.services.reconciliation_service import (
    ReconciliationService,
    TenantClientResolver,
)
from shopify_codi.services.scheduler_client import (
    EventBridgeSchedulerClient,
    ReconcileSchedulerProtocol,
)
from shopify_codi.shopify.graphql_client import ShopifyAdminGraphQLClient
from shopify_codi.shopify.session_token import verify_shopify_session_token
from shopify_codi.shopify.webhooks import extract_raw_body_and_headers
from shopify_codi.storage.dynamo_repo import DynamoRepository
from shopify_codi.storage.kms_envelope import KmsEnvelopeProvider

logger = logging.getLogger(__name__)

_SECRET_CACHE: dict[str, str] = {}
_BOTO_CLIENTS: dict[tuple[str, str], Any] = {}
_KMS_PROVIDERS: dict[tuple[str, int], KmsEnvelopeProvider] = {}


def _get_boto_client(service_name: str, region_name: str) -> Any:
    key = (service_name, region_name)
    client = _BOTO_CLIENTS.get(key)
    if client is None:
        client = boto3.client(service_name, region_name=region_name)
        _BOTO_CLIENTS[key] = client
    return client


def _get_kms_provider(region_name: str, cache_ttl_seconds: int) -> KmsEnvelopeProvider:
    key = (region_name, int(cache_ttl_seconds))
    provider = _KMS_PROVIDERS.get(key)
    if provider is None:
        provider = KmsEnvelopeProvider(
            kms_client=_get_boto_client("kms", region_name),
            region_name=region_name,
            cache_ttl_seconds=cache_ttl_seconds,
        )
        _KMS_PROVIDERS[key] = provider
    return provider


def _unwrap_secret_value(raw_secret: str) -> str:
    cleaned = raw_secret.strip()
    if cleaned.startswith("{") and cleaned.endswith("}"):
        try:
            parsed = json.loads(cleaned)
        except ValueError:
            return cleaned
        if isinstance(parsed, dict):
            for key in ("secret", "api_key", "apiKey", "token", "access_token", "value"):
                val = parsed.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
            if len(parsed) == 1:
                only_val = next(iter(parsed.values()))
                if isinstance(only_val, str):
                    return only_val.strip()
    return cleaned


def _fetch_secret(secret_arn: str, region_name: str) -> str:
    if not secret_arn:
        return ""
    cached = _SECRET_CACHE.get(secret_arn)
    if cached is not None:
        return cached
    sm_client = _get_boto_client("secretsmanager", region_name)
    resp = sm_client.get_secret_value(SecretId=secret_arn)
    secret_str = resp.get("SecretString") or ""
    unwrapped = _unwrap_secret_value(secret_str)
    _SECRET_CACHE[secret_arn] = unwrapped
    return unwrapped


@dataclass
class HandlerDependencies:
    """Injectable dependency container for Lambda handlers and offline tests."""

    settings: Settings
    repo: DynamoRepository
    pey_client: PeyCoDiClient | None = None
    shopify_client: ShopifyAdminGraphQLClient | None = None
    policy: CodiPolicyProtocol | None = None
    checkout_service: CheckoutService | None = None
    reconciliation_service: ReconciliationService | None = None
    shopify_webhook_secret: str | None = None
    pey_webhook_secret: str | None = None
    shopify_app_client_id: str | None = None
    shopify_app_client_secret: str | None = None
    kms_provider: KmsEnvelopeProvider | None = None
    scheduler_client: ReconcileSchedulerProtocol | None = None
    receipt_notifier: ReceiptNotifierProtocol | None = None
    pey_transport: httpx.BaseTransport | None = None
    shopify_transport: httpx.BaseTransport | None = None
    now_epoch_fn: Callable[[], int] | None = None

    def build_tenant_client_resolver(self) -> TenantClientResolver | None:
        if self.kms_provider is None:
            return None

        kms = self.kms_provider
        repo = self.repo
        settings = self.settings
        pey_transport = self.pey_transport
        shopify_transport = self.shopify_transport
        fallback_pey = self.pey_client
        fallback_shopify = self.shopify_client

        def _resolve(
            shop_domain: str,
        ) -> tuple[PeyCoDiClient, ShopifyAdminGraphQLClient, MerchantSecrets]:
            secrets = kms.get_merchant_secrets_cached(repo, shop_domain)
            if secrets is None:
                raise StateConflictError(f"Unconfigured merchant credentials for {shop_domain}")
            pey_c = fallback_pey or PeyCoDiClient(
                base_url=settings.pey_base_url,
                api_key=secrets.pey_api_key,
                bank_account_id=secrets.pey_bank_account_id,
                timeout_seconds=settings.pey_api_timeout_seconds,
                transport=pey_transport,
            )
            shopify_c = fallback_shopify or ShopifyAdminGraphQLClient(
                admin_token=secrets.shopify_admin_token,
                api_version=settings.shopify_api_version,
                timeout_seconds=settings.shopify_api_timeout_seconds,
                transport=shopify_transport,
            )
            return pey_c, shopify_c, secrets

        return _resolve

    def get_checkout_service(
        self,
        *,
        pey_client_override: PeyCoDiClient | None = None,
        settings_override: Settings | None = None,
    ) -> CheckoutService:
        if (
            self.checkout_service is not None
            and pey_client_override is None
            and settings_override is None
        ):
            return self.checkout_service
        effective_settings = settings_override or self.settings
        policy = self.policy
        if isinstance(policy, AdaptiveCodiPolicy):
            policy = policy.with_settings(effective_settings)
        return CheckoutService(
            repo=self.repo,
            pey_client=pey_client_override or self.pey_client,
            settings=effective_settings,
            policy=policy,
            scheduler_client=self.scheduler_client,
            now_epoch_fn=self.now_epoch_fn,
        )

    def get_reconciliation_service(self) -> ReconciliationService:
        if self.reconciliation_service is not None:
            return self.reconciliation_service
        resolver = self.build_tenant_client_resolver()
        if (self.pey_client is None or self.shopify_client is None) and resolver is None:
            raise RuntimeError("pey_client and shopify_client are required for reconciliation")
        policy = self.policy
        if isinstance(policy, AdaptiveCodiPolicy):
            policy = policy.with_settings(self.settings)
        return ReconciliationService(
            repo=self.repo,
            pey_client=self.pey_client,
            shopify_client=self.shopify_client,
            settings=self.settings,
            policy=policy,
            scheduler_client=self.scheduler_client,
            receipt_notifier=self.receipt_notifier,
            tenant_client_resolver=resolver,
            now_epoch_fn=self.now_epoch_fn,
        )


def _build_runtime_deps(
    *,
    need_pey_client: bool = False,
    need_shopify_client: bool = False,
    need_shopify_webhook_secret: bool = False,
    need_pey_webhook_secret: bool = False,
    need_shopify_session_secret: bool = False,
    need_scheduler: bool = False,
    invoked_function_arn: str = "",
) -> HandlerDependencies:
    settings = Settings.from_env()
    ddb_client = _get_boto_client("dynamodb", settings.aws_region)
    repo = DynamoRepository(
        settings.dynamodb_table_name,
        client=ddb_client,
        region_name=settings.aws_region,
    )

    kms_provider: KmsEnvelopeProvider | None = None
    if settings.kms_key_arn:
        kms_provider = _get_kms_provider(settings.aws_region, settings.secret_cache_ttl_seconds)

    scheduler_client: ReconcileSchedulerProtocol | None = None
    target_arn = (invoked_function_arn or settings.scheduler_target_lambda_arn).strip()
    if need_scheduler and settings.scheduler_group_name and settings.scheduler_role_arn and target_arn:
        scheduler_client = EventBridgeSchedulerClient(
            group_name=settings.scheduler_group_name,
            target_lambda_arn=target_arn,
            role_arn=settings.scheduler_role_arn,
            scheduler_client=_get_boto_client("scheduler", settings.aws_region),
            region_name=settings.aws_region,
        )

    pey_client: PeyCoDiClient | None = None
    if need_pey_client and settings.pey_api_key_secret_arn and kms_provider is None:
        pey_api_key = _fetch_secret(settings.pey_api_key_secret_arn, settings.aws_region)
        pey_client = PeyCoDiClient(
            base_url=settings.pey_base_url,
            api_key=pey_api_key,
            bank_account_id=settings.effective_bank_account_id,
            timeout_seconds=settings.pey_api_timeout_seconds,
        )

    shopify_client: ShopifyAdminGraphQLClient | None = None
    if need_shopify_client and settings.shopify_admin_token_secret_arn and kms_provider is None:
        shopify_token = _fetch_secret(settings.shopify_admin_token_secret_arn, settings.aws_region)
        shopify_client = ShopifyAdminGraphQLClient(
            admin_token=shopify_token,
            api_version=settings.shopify_api_version,
            timeout_seconds=settings.shopify_api_timeout_seconds,
        )

    shopify_wh_secret = (
        _fetch_secret(settings.shopify_webhook_secret_arn, settings.aws_region)
        if (need_shopify_webhook_secret and settings.shopify_webhook_secret_arn and kms_provider is None)
        else None
    )
    pey_wh_secret = (
        _fetch_secret(settings.pey_webhook_secret_arn, settings.aws_region)
        if (need_pey_webhook_secret and settings.pey_webhook_secret_arn and kms_provider is None)
        else None
    )
    shopify_session_secret = (
        _fetch_secret(settings.shopify_app_client_secret_arn, settings.aws_region)
        if (
            need_shopify_session_secret
            and settings.shopify_app_client_secret_arn
            and kms_provider is None
        )
        else None
    )

    return HandlerDependencies(
        settings=settings,
        repo=repo,
        pey_client=pey_client,
        shopify_client=shopify_client,
        shopify_webhook_secret=shopify_wh_secret,
        pey_webhook_secret=pey_wh_secret,
        shopify_app_client_id=settings.shopify_app_client_id or None,
        shopify_app_client_secret=shopify_session_secret,
        kms_provider=kms_provider,
        scheduler_client=scheduler_client,
    )


def _json_response(status_code: int, payload: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(dict(payload)),
    }


def _error_response(status_code: int, error_code: str, message: str) -> dict[str, Any]:
    return _json_response(
        status_code,
        {
            "error": error_code,
            "message": redact_phone(message),
        },
    )


def _extract_method_and_path(event: Mapping[str, Any]) -> tuple[str, str]:
    req_ctx = event.get("requestContext")
    http_ctx = req_ctx.get("http") if isinstance(req_ctx, Mapping) else None
    method = str(
        event.get("httpMethod")
        or (http_ctx.get("method") if isinstance(http_ctx, Mapping) else None)
        or "GET"
    ).upper()
    path = str(
        event.get("rawPath")
        or event.get("path")
        or (http_ctx.get("path") if isinstance(http_ctx, Mapping) else None)
        or event.get("resource")
        or ""
    )
    return method, path


def _extract_query_params(event: Mapping[str, Any]) -> dict[str, str]:
    raw_qs = event.get("queryStringParameters")
    if not isinstance(raw_qs, Mapping):
        return {}
    return {
        str(k).strip().lower(): str(v).strip()
        for k, v in raw_qs.items()
        if k is not None and v is not None
    }


def _extract_order_token(event: Mapping[str, Any], path: str) -> str:
    path_params = event.get("pathParameters")
    if isinstance(path_params, Mapping):
        token = path_params.get("order_token")
        if isinstance(token, str) and token.strip():
            return token.strip()

    parts = [segment for segment in path.split("/") if segment]
    if "session" in parts:
        idx = parts.index("session")
        if idx + 1 < len(parts):
            return parts[idx + 1]
    return ""


def _extract_by_order_id(event: Mapping[str, Any], path: str) -> str | None:
    path_params = event.get("pathParameters")
    if isinstance(path_params, Mapping):
        order_id = path_params.get("shopify_order_id")
        if isinstance(order_id, str) and order_id.strip():
            return order_id.strip()

    parts = [segment for segment in path.rstrip("/").split("/") if segment]
    if "by-order" in parts:
        idx = parts.index("by-order")
        if idx + 1 < len(parts):
            return parts[idx + 1].strip()
        return ""
    return None


def _resolve_pey_webhook_shop_domain(
    event: Mapping[str, Any],
    path: str,
    raw_body: bytes,
    repo: DynamoRepository,
) -> str | None:
    """Locate merchant shop_domain BEFORE signature verification purely to select KMS secret."""
    path_params = event.get("pathParameters")
    if isinstance(path_params, Mapping):
        raw_shop = path_params.get("shop_domain")
        if isinstance(raw_shop, str) and raw_shop.strip():
            return raw_shop.strip().lower()

    parts = [segment for segment in path.rstrip("/").split("/") if segment]
    if "pey" in parts:
        idx = parts.index("pey")
        if idx + 1 < len(parts) and parts[idx + 1].strip():
            return parts[idx + 1].strip().lower()

    try:
        parsed = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(parsed, Mapping):
        return None

    data = parsed.get("data")
    body: Mapping[str, Any] = data if isinstance(data, Mapping) else parsed
    for container in (body, parsed):
        for ext_holder in (container.get("metadata"), container):
            if isinstance(ext_holder, Mapping):
                ext = ext_holder.get("externalMetadata")
                if isinstance(ext, Mapping) and ext.get("shop_domain"):
                    return str(ext["shop_domain"]).strip().lower()

    tx_id = str(body.get("transactionId") or body.get("id") or "").strip() or None
    payment_link_id = (
        str(
            body.get("paymentLinkId")
            or body.get("payment_link_id")
            or (body.get("id") if str(parsed.get("type") or "") == "payment_link.status_updated" else "")
            or ""
        ).strip()
        or None
    )
    payable_id = (
        str(
            body.get("codiQrId")
            or body.get("qrId")
            or body.get("codiId")
            or body.get("codiPnId")
            or body.get("pushNotificationId")
            or body.get("payableId")
            or ""
        ).strip()
        or None
    )
    attempt = repo.resolve_attempt_for_webhook(
        transaction_id=tx_id,
        payment_link_id=payment_link_id,
        payable_id=payable_id,
    )
    return attempt.shop_domain if attempt is not None else None


def _tenant_settings_from_secrets(base: Settings, secrets: MerchantSecrets) -> Settings:
    return base.model_copy(
        update={
            "pey_bank_account_id": secrets.pey_bank_account_id,
            "allow_test_account_null_id": secrets.allow_test_account_null_id,
            "receipt_webhook_url": secrets.receipt_webhook_url or base.receipt_webhook_url,
            "fallback_spei_clabe": secrets.spei_clabe or base.fallback_spei_clabe,
        }
    )


def orders_create_handler(
    event: Mapping[str, Any],
    context: Any,
    *,
    deps: HandlerDependencies | None = None,
) -> dict[str, Any]:
    """Lambda entrypoint for Shopify webhooks (`orders/create`, `draft_orders/create`, `orders/cancelled`)."""
    del context
    resolved = deps or _build_runtime_deps(need_shopify_webhook_secret=True)
    service = resolved.get_checkout_service()

    try:
        raw_body, headers = extract_raw_body_and_headers(event)
        secret = resolved.shopify_webhook_secret
        if secret is None:
            if resolved.kms_provider is not None:
                shop_domain = (headers.get("x-shopify-shop-domain") or "").strip().lower()
                if not shop_domain:
                    raise InvalidWebhookSignatureError("Missing X-Shopify-Shop-Domain header")
                secrets = resolved.kms_provider.get_merchant_secrets_cached(
                    resolved.repo, shop_domain
                )
                if secrets is None or not secrets.shopify_webhook_secret:
                    raise InvalidWebhookSignatureError(
                        f"Unconfigured Shopify webhook secret for {shop_domain}"
                    )
                secret = secrets.shopify_webhook_secret
            else:
                secret = ""

        result = service.ingest_shopify_webhook(
            raw_body=raw_body,
            headers=headers,
            shopify_webhook_secret=secret,
        )
        return _json_response(200, result)
    except InvalidWebhookSignatureError as exc:
        logger.warning("Shopify webhook rejected: %s", redact_phone(str(exc)))
        return _error_response(401, "invalid_signature", "Invalid webhook signature")
    except (WebhookConflictError, DuplicateIdempotencyError, StateConflictError) as exc:
        return _error_response(409, "conflict", str(exc))
    except (ValidationError, PydanticValidationError) as exc:
        return _error_response(422, "validation_error", str(exc))


def checkout_session_handler(
    event: Mapping[str, Any],
    context: Any,
    *,
    deps: HandlerDependencies | None = None,
) -> dict[str, Any]:
    """Lambda entrypoint for GET session / by-order, POST issue, and GET status endpoints."""
    del context
    method, path = _extract_method_and_path(event)
    by_order_id = _extract_by_order_id(event, path)
    resolved = deps or _build_runtime_deps(
        need_pey_client=(method == "POST"),
        need_shopify_session_secret=(by_order_id is not None and method == "GET"),
        need_scheduler=(method == "POST"),
    )

    if by_order_id is not None:
        if method != "GET":
            return _error_response(
                405, "method_not_allowed", f"Unsupported route {method} {path}"
            )
        if not by_order_id:
            return _error_response(404, "not_found", "Missing shopify_order_id")

        _, headers = extract_raw_body_and_headers(event)
        query_params = _extract_query_params(event)
        shop_domain = (
            query_params.get("shop_domain") or headers.get("x-shopify-shop-domain") or ""
        ).strip().lower()
        if not shop_domain:
            return _error_response(
                422, "validation_error", "Missing shop_domain query parameter or header"
            )

        secrets: MerchantSecrets | None = None
        if resolved.kms_provider is not None:
            secrets = resolved.kms_provider.get_merchant_secrets_cached(resolved.repo, shop_domain)

        client_id = (
            resolved.shopify_app_client_id
            or (secrets.shopify_app_client_id if secrets is not None else "")
            or resolved.settings.shopify_app_client_id
            or ""
        )
        client_secret = (
            resolved.shopify_app_client_secret
            or (secrets.shopify_app_client_secret if secrets is not None else "")
            or ""
        )
        now_epoch = resolved.now_epoch_fn() if resolved.now_epoch_fn is not None else int(time.time())

        try:
            verify_shopify_session_token(
                authorization_header=headers.get("authorization"),
                client_secret=client_secret,
                client_id=client_id,
                expected_shop_domain=shop_domain,
                expected_order_id=by_order_id,
                now_epoch=now_epoch,
                clock_skew_seconds=resolved.settings.session_token_clock_skew_seconds,
            )
        except InvalidSessionTokenError as exc:
            logger.warning("Shopify session token rejected: %s", redact_phone(str(exc)))
            return _error_response(401, "unauthorized", "Invalid or missing Shopify session token")
        except SessionTokenForbiddenError as exc:
            logger.warning("Shopify session token forbidden: %s", redact_phone(str(exc)))
            return _error_response(
                403, "forbidden", "Session token does not authorize this shop or order"
            )

        settings_override: Settings | None = None
        if resolved.kms_provider is not None and resolved.checkout_service is None and secrets is not None:
            settings_override = _tenant_settings_from_secrets(resolved.settings, secrets)
        service = resolved.get_checkout_service(settings_override=settings_override)
        session_payload = service.get_session_by_order(shop_domain, by_order_id)
        if session_payload is None:
            return _error_response(404, "not_found", "Checkout session not found")
        return _json_response(200, session_payload)

    order_token = _extract_order_token(event, path)
    if not order_token:
        return _error_response(404, "not_found", "Missing order_token")

    clean_path = path.rstrip("/")
    parts = [segment for segment in clean_path.split("/") if segment]
    last_seg = parts[-1] if parts else ""

    if method == "GET":
        if last_seg == "status":
            settings_override = None
            if resolved.kms_provider is not None and resolved.checkout_service is None:
                order = resolved.repo.get_order_by_token(order_token)
                if order is not None:
                    secrets = resolved.kms_provider.get_merchant_secrets_cached(
                        resolved.repo, order.shop_domain
                    )
                    if secrets is not None:
                        settings_override = _tenant_settings_from_secrets(
                            resolved.settings, secrets
                        )
            service = resolved.get_checkout_service(settings_override=settings_override)
            status_payload = service.get_status(order_token)
            if status_payload is None:
                return _error_response(404, "not_found", "Checkout session not found")
            return _json_response(200, status_payload)
        if not parts or last_seg in {order_token, "{order_token}"}:
            settings_override = None
            if resolved.kms_provider is not None and resolved.checkout_service is None:
                order = resolved.repo.get_order_by_token(order_token)
                if order is not None:
                    secrets = resolved.kms_provider.get_merchant_secrets_cached(
                        resolved.repo, order.shop_domain
                    )
                    if secrets is not None:
                        settings_override = _tenant_settings_from_secrets(
                            resolved.settings, secrets
                        )
            service = resolved.get_checkout_service(settings_override=settings_override)
            session_payload = service.get_session(order_token)
            if session_payload is None:
                return _error_response(404, "not_found", "Checkout session not found")
            return _json_response(200, session_payload)
        return _error_response(405, "method_not_allowed", f"Unsupported route {method} {path}")

    if method == "POST" and last_seg == "issue":
        try:
            raw_body, _ = extract_raw_body_and_headers(event)
            if raw_body.strip():
                body = json.loads(raw_body.decode("utf-8"))
                if not isinstance(body, dict):
                    raise ValidationError("Request body must be a JSON object")
            else:
                body = {}
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return _error_response(422, "validation_error", f"Invalid JSON body: {exc}")
        except ValidationError as exc:
            return _error_response(422, "validation_error", str(exc))

        pey_override: PeyCoDiClient | None = None
        settings_override = None
        if (
            resolved.checkout_service is None
            and resolved.pey_client is None
            and resolved.kms_provider is not None
        ):
            order = resolved.repo.get_order_by_token(order_token)
            if order is None:
                return _error_response(404, "not_found", f"Unknown order_token: {order_token}")
            secrets = resolved.kms_provider.get_merchant_secrets_cached(
                resolved.repo, order.shop_domain
            )
            if secrets is None or not secrets.pey_api_key:
                return _error_response(
                    422,
                    "merchant_unconfigured",
                    f"Merchant Pey credentials not configured for {order.shop_domain}",
                )
            settings_override = _tenant_settings_from_secrets(resolved.settings, secrets)
            pey_override = PeyCoDiClient(
                base_url=settings_override.pey_base_url,
                api_key=secrets.pey_api_key,
                bank_account_id=settings_override.effective_bank_account_id,
                timeout_seconds=settings_override.pey_api_timeout_seconds,
                transport=resolved.pey_transport,
            )

        service = resolved.get_checkout_service(
            pey_client_override=pey_override,
            settings_override=settings_override,
        )
        try:
            result = service.issue_codi_attempt(
                order_token=order_token,
                amount_centavos=body.get("amount_centavos"),
                channel_override=body.get("channel_override"),
                phone_number=body.get("phone_number"),
                device_surface=body.get("device_surface"),
                is_multiple_payments=body.get("is_multiple_payments"),
                has_tip=bool(body.get("has_tip", False)),
            )
            if result.get("outcome_unknown"):
                status_code = 202
            elif result.get("idempotent_reuse") or result.get("fallback_rail") == "SPEI_CLABE":
                status_code = 200
            else:
                status_code = 201
            return _json_response(status_code, result)
        except LookupError as exc:
            return _error_response(404, "not_found", str(exc))
        except StateConflictError as exc:
            return _error_response(409, "conflict", str(exc))
        except ValidationError as exc:
            return _error_response(422, "validation_error", str(exc))
        except PeyApiError as exc:
            code = 504 if exc.is_timeout else (502 if exc.retryable else 422)
            return _error_response(code, "pey_api_error", str(exc))
        finally:
            if pey_override is not None:
                pey_override.close()

    return _error_response(405, "method_not_allowed", f"Unsupported route {method} {path}")


def pey_webhook_handler(
    event: Mapping[str, Any],
    context: Any,
    *,
    deps: HandlerDependencies | None = None,
) -> dict[str, Any]:
    """Lambda entrypoint for Pey Standard Webhooks (`POST /webhooks/pey[/{shop_domain}]`)."""
    del context
    resolved = deps or _build_runtime_deps(
        need_pey_client=True,
        need_shopify_client=True,
        need_pey_webhook_secret=True,
        need_scheduler=True,
    )
    _, path = _extract_method_and_path(event)

    try:
        raw_body, headers = extract_raw_body_and_headers(event)
        secret = resolved.pey_webhook_secret
        resolved_shop_domain: str | None = None
        if secret is None:
            if resolved.kms_provider is not None:
                resolved_shop_domain = _resolve_pey_webhook_shop_domain(
                    event, path, raw_body, resolved.repo
                )
                if not resolved_shop_domain:
                    raise InvalidWebhookSignatureError(
                        "Unable to resolve merchant shop_domain for Pey webhook"
                    )
                secrets = resolved.kms_provider.get_merchant_secrets_cached(
                    resolved.repo, resolved_shop_domain
                )
                if secrets is None or not secrets.pey_webhook_secret:
                    raise InvalidWebhookSignatureError(
                        f"Unconfigured Pey webhook secret for {resolved_shop_domain}"
                    )
                secret = secrets.pey_webhook_secret
            else:
                secret = ""

        service = resolved.get_reconciliation_service()
        result = service.process_pey_webhook(
            raw_body=raw_body,
            headers=headers,
            pey_webhook_secret=secret,
            expected_shop_domain=resolved_shop_domain,
        )
        return _json_response(200, result)
    except InvalidWebhookSignatureError as exc:
        logger.warning("Pey webhook rejected: %s", redact_phone(str(exc)))
        return _error_response(401, "invalid_signature", "Invalid webhook signature")
    except (WebhookConflictError, StateConflictError) as exc:
        return _error_response(409, "conflict", str(exc))
    except (ValidationError, PydanticValidationError) as exc:
        return _error_response(422, "validation_error", str(exc))
    except PeyApiError as exc:
        status_code = 503 if exc.retryable else 422
        return _error_response(status_code, "pey_verification_error", str(exc))
    except ShopifyApiError as exc:
        return _error_response(502, "shopify_sync_error", str(exc))


def reconcile_worker_handler(
    event: Mapping[str, Any],
    context: Any,
    *,
    deps: HandlerDependencies | None = None,
) -> dict[str, Any]:
    """Lambda entrypoint for EventBridge Scheduler ticks, bulk sweep, and `POST /reconcile/run`."""
    invoked_arn = str(getattr(context, "invoked_function_arn", "") or "")
    resolved = deps or _build_runtime_deps(
        need_pey_client=True,
        need_shopify_client=True,
        need_scheduler=True,
        invoked_function_arn=invoked_arn,
    )
    if (
        resolved.scheduler_client is None
        and resolved.settings.scheduler_group_name
        and resolved.settings.scheduler_role_arn
    ):
        target_arn = (invoked_arn or resolved.settings.scheduler_target_lambda_arn).strip()
        if target_arn:
            resolved.scheduler_client = EventBridgeSchedulerClient(
                group_name=resolved.settings.scheduler_group_name,
                target_lambda_arn=target_arn,
                role_arn=resolved.settings.scheduler_role_arn,
                scheduler_client=_get_boto_client("scheduler", resolved.settings.aws_region),
                region_name=resolved.settings.aws_region,
            )

    service = resolved.get_reconciliation_service()

    is_http = "httpMethod" in event or (
        isinstance(event.get("requestContext"), Mapping)
        and "http" in event["requestContext"]
    )
    payload: Mapping[str, Any] = event
    if is_http:
        try:
            raw_body, _ = extract_raw_body_and_headers(event)
            if raw_body.strip():
                parsed_body = json.loads(raw_body.decode("utf-8"))
                if not isinstance(parsed_body, Mapping):
                    return _error_response(422, "validation_error", "Request body must be a JSON object")
                payload = parsed_body
            else:
                payload = {}
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
            return _error_response(422, "validation_error", f"Invalid JSON body: {exc}")

    mode = str(payload.get("mode") or "").strip().lower()
    if mode == "bulk_sweep":
        raw_max_pages = payload.get("max_pages", 10)
        raw_page_size = payload.get("page_size", 80)
        raw_shop_domain = payload.get("shop_domain")
        clean_shop = (
            str(raw_shop_domain).strip().lower()
            if isinstance(raw_shop_domain, str) and raw_shop_domain.strip()
            else None
        )
        try:
            if (
                resolved.kms_provider is not None
                and resolved.pey_client is None
                and clean_shop is None
            ):
                raise ValidationError("shop_domain is required for multitenant bulk_sweep")
            if isinstance(raw_max_pages, bool) or not isinstance(raw_max_pages, int):
                raise ValidationError("max_pages must be an integer")
            if isinstance(raw_page_size, bool) or not isinstance(raw_page_size, int):
                raise ValidationError("page_size must be an integer")
            summary = service.sweep_bulk_transactions(
                bank_account_id=payload.get("bank_account_id"),
                shop_domain=clean_shop,
                max_pages=raw_max_pages,
                page_size=raw_page_size,
            )
        except (ValidationError, PeyApiError) as exc:
            if is_http:
                return _error_response(422, "validation_error", str(exc))
            raise
    elif mode == "attempt_reconcile":
        summary = service.reconcile_open_attempts_and_syncs(limit=1, target_attempt=payload)
    else:
        raw_limit = payload.get("limit", 50)
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or raw_limit <= 0:
            if is_http:
                return _error_response(422, "validation_error", "limit must be a positive integer")
            raise ValidationError("limit must be a positive integer")
        raw_window = payload.get("window_seconds")
        window_seconds: int | None = None
        if raw_window is not None:
            if isinstance(raw_window, bool) or not isinstance(raw_window, int) or raw_window < 0:
                if is_http:
                    return _error_response(
                        422,
                        "validation_error",
                        "window_seconds must be a non-negative integer",
                    )
                raise ValidationError("window_seconds must be a non-negative integer")
            window_seconds = raw_window
        summary = service.reconcile_open_attempts_and_syncs(
            limit=raw_limit,
            coalesce_window_seconds=window_seconds,
        )

    if is_http:
        return _json_response(200, summary)
    return summary
