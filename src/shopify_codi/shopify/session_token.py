"""HS256 JWT verification for Shopify UI Extension session tokens."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import time
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from shopify_codi.domain.exceptions import (
    InvalidSessionTokenError,
    SessionTokenForbiddenError,
)

DEFAULT_CLOCK_SKEW_SECONDS = 30
_ORDER_GID_PREFIX = "gid://shopify/Order/"


def _b64url_decode(segment: str) -> bytes:
    if not segment or not segment.isascii():
        raise InvalidSessionTokenError("Malformed JWT segment")
    if any(ch.isspace() for ch in segment):
        raise InvalidSessionTokenError("Malformed JWT segment")
    padding = "=" * ((4 - (len(segment) % 4)) % 4)
    try:
        return base64.urlsafe_b64decode(segment + padding)
    except (binascii.Error, ValueError) as exc:
        raise InvalidSessionTokenError("Invalid base64url encoding in JWT") from exc


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _normalize_hostname(raw: str) -> str:
    cleaned = raw.strip()
    if not cleaned:
        return ""
    candidate = cleaned if "://" in cleaned else f"https://{cleaned}"
    parsed = urlsplit(candidate)
    if parsed.username or parsed.password:
        return ""
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    return host


def _normalize_order_id(raw: Any) -> str:
    if raw is None or isinstance(raw, bool):
        return ""
    if isinstance(raw, Mapping):
        raw = raw.get("id")
        if raw is None or isinstance(raw, bool):
            return ""
    text = str(raw).strip()
    if not text:
        return ""
    if text.startswith(_ORDER_GID_PREFIX):
        return text[len(_ORDER_GID_PREFIX) :].split("?", 1)[0].strip()
    return text


def _extract_bearer_token(authorization_header: str | None) -> str:
    if not authorization_header or not authorization_header.strip():
        raise InvalidSessionTokenError("Missing Authorization header")
    parts = authorization_header.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise InvalidSessionTokenError("Authorization header must use Bearer scheme")
    token = parts[1].strip()
    if not token:
        raise InvalidSessionTokenError("Empty Bearer token")
    return token


def _validate_numeric_timestamp(claims: Mapping[str, Any], key: str, *, required: bool) -> float | None:
    if key not in claims or claims[key] is None:
        if required:
            raise InvalidSessionTokenError(f"Missing required JWT claim: {key}")
        return None
    val = claims[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise InvalidSessionTokenError(f"Invalid numeric JWT claim: {key}")
    return float(val)


def _verify_order_binding(claims: Mapping[str, Any], expected_order_id: str) -> None:
    expected_norm = _normalize_order_id(expected_order_id)
    if not expected_norm:
        raise SessionTokenForbiddenError("Missing expected order identifier")

    explicit_order_claims: list[str] = []
    for key in ("order_id", "shopify_order_id", "order"):
        if key in claims and claims[key] is not None:
            norm = _normalize_order_id(claims[key])
            if not norm or norm != expected_norm:
                raise SessionTokenForbiddenError("Session token order claim does not match requested order")
            explicit_order_claims.append(norm)

    raw_sub = claims.get("sub")
    sub_str = str(raw_sub).strip() if (raw_sub is not None and not isinstance(raw_sub, bool)) else ""

    if explicit_order_claims:
        # If sub is also an Order GID, ensure it does not conflict with the requested order.
        if sub_str.startswith(_ORDER_GID_PREFIX):
            if _normalize_order_id(sub_str) != expected_norm:
                raise SessionTokenForbiddenError("Session token sub does not match requested order")
        return

    # Without an explicit order claim, sub must directly bind to the requested order.
    if not sub_str:
        raise SessionTokenForbiddenError("Session token does not bind to an order")
    if _normalize_order_id(sub_str) != expected_norm:
        raise SessionTokenForbiddenError("Session token subject does not match requested order")


def verify_shopify_session_token(
    *,
    authorization_header: str | None,
    client_secret: str,
    client_id: str,
    expected_shop_domain: str,
    expected_order_id: str,
    now_epoch: int | None = None,
    clock_skew_seconds: int = DEFAULT_CLOCK_SKEW_SECONDS,
) -> dict[str, Any]:
    """Verify a Shopify UI Extension HS256 session token JWT and return its validated claims.

    Raises:
        InvalidSessionTokenError: Missing/malformed token, bad signature, expired/not-yet-valid,
            wrong `aud`, or unconfigured app credentials (HTTP 401).
        SessionTokenForbiddenError: Valid token whose `dest`/`iss` or order claim does not bind
            to `expected_shop_domain` and `expected_order_id` (HTTP 403).
    """
    token = _extract_bearer_token(authorization_header)

    if not client_secret or not client_secret.strip():
        raise InvalidSessionTokenError("Shopify app client secret is not configured")
    if not client_id or not client_id.strip():
        raise InvalidSessionTokenError("Shopify app client ID is not configured")

    segments = token.split(".")
    if len(segments) != 3:
        raise InvalidSessionTokenError("Malformed JWT structure")
    header_b64, payload_b64, sig_b64 = segments

    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
        claims = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidSessionTokenError("Invalid JWT JSON encoding") from exc

    if not isinstance(header, Mapping) or not isinstance(claims, Mapping):
        raise InvalidSessionTokenError("JWT header and payload must be JSON objects")

    alg = header.get("alg")
    if alg != "HS256":
        raise InvalidSessionTokenError(f"Unsupported JWT algorithm: {alg!r}")

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(
        client_secret.encode("utf-8"),
        signing_input,
        hashlib.sha256,
    ).digest()
    expected_sig_b64 = _b64url_encode(expected_sig)
    if not hmac.compare_digest(expected_sig_b64, sig_b64):
        raise InvalidSessionTokenError("Invalid JWT signature")

    current_ts = float(int(time.time()) if now_epoch is None else now_epoch)
    skew = max(0, int(clock_skew_seconds))

    exp = _validate_numeric_timestamp(claims, "exp", required=True)
    assert exp is not None
    if current_ts > exp + skew:
        raise InvalidSessionTokenError("Session token has expired")

    nbf = _validate_numeric_timestamp(claims, "nbf", required=False)
    if nbf is not None and current_ts + skew < nbf:
        raise InvalidSessionTokenError("Session token is not yet valid")

    _validate_numeric_timestamp(claims, "iat", required=False)

    aud = claims.get("aud")
    if not isinstance(aud, str) or not hmac.compare_digest(aud.strip(), client_id.strip()):
        raise InvalidSessionTokenError("Session token audience mismatch")

    raw_dest = claims.get("dest")
    if not isinstance(raw_dest, str) or not raw_dest.strip():
        raise InvalidSessionTokenError("Missing dest claim in session token")

    expected_shop_host = _normalize_hostname(expected_shop_domain)
    dest_host = _normalize_hostname(raw_dest)
    if not expected_shop_host or not dest_host or dest_host != expected_shop_host:
        raise SessionTokenForbiddenError("Session token dest does not match shop_domain")

    raw_iss = claims.get("iss")
    if raw_iss is not None:
        if not isinstance(raw_iss, str) or not raw_iss.strip():
            raise InvalidSessionTokenError("Invalid iss claim in session token")
        iss_host = _normalize_hostname(raw_iss)
        is_shop_issuer = bool(iss_host) and iss_host == expected_shop_host
        is_customer_account_issuer = bool(iss_host) and (
            iss_host == "shopify.com" or iss_host.endswith(".shopify.com")
        )
        if not (is_shop_issuer or is_customer_account_issuer):
            raise SessionTokenForbiddenError("Session token iss does not match shop_domain")

    _verify_order_binding(claims, expected_order_id)

    return dict(claims)
