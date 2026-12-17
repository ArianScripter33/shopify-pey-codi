"""Compliance & static verification tests for extensions/codi-thank-you Shopify UI Extension."""

from __future__ import annotations

import json
import re
from pathlib import Path

EXT_ROOT = Path(__file__).resolve().parent.parent / "extensions" / "codi-thank-you"
MAX_EXTENSION_BYTES = 65_536


def test_thank_you_extension_toml_targets_capabilities_and_settings() -> None:
    toml_path = EXT_ROOT / "shopify.extension.toml"
    pkg_path = EXT_ROOT / "package.json"
    assert toml_path.is_file()
    assert pkg_path.is_file()

    toml_text = toml_path.read_text(encoding="utf-8")
    assert 'type = "ui_extension"' in toml_text
    assert 'handle = "codi-thank-you"' in toml_text
    assert 'target = "purchase.thank-you.block.render"' in toml_text
    assert 'target = "customer-account.order-status.block.render"' in toml_text
    assert "network_access = true" in toml_text
    assert 'key = "connector_api_base_url"' in toml_text

    pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
    assert "@shopify/ui-extensions" in pkg["dependencies"]


def test_thank_you_extension_jsx_uses_s_qr_code_by_order_and_no_forbidden_patterns() -> None:
    jsx_path = EXT_ROOT / "src" / "ThankYouCodi.jsx"
    assert jsx_path.is_file()
    jsx = jsx_path.read_text(encoding="utf-8")

    # Required V2/V3 functional elements: Banxico Circular 2/2025 + CNBV MTU advisory.
    assert "<s-qr-code" in jsx
    assert "/checkout/session/by-order/" in jsx
    assert "sessionToken" in jsx
    assert "sessionToken.get()" in jsx
    assert "Authorization: 'Bearer ' + token" in jsx
    assert "/checkout/session/" in jsx
    assert "/issue" in jsx
    assert "formatMxn(" in jsx
    assert "Circular 2/2025" in jsx
    assert "6,000 UDIs" in jsx
    assert "5200000" in jsx
    assert "1,500 UDIs" in jsx
    assert "750 UDIs" in jsx
    assert "1280000" in jsx
    assert "exceeds_mtu_advisory" in jsx
    assert "PAYMENT_LINK" in jsx
    assert "spei_advisory" in jsx
    assert "loaded.fallback_rail !== 'SPEI_CLABE'" in jsx
    assert "!session.exceeds_codi_cap && session.exceeds_mtu_advisory" in jsx
    assert "MXN 8,000.00" not in jsx

    # Strict Shopify Checkout Extensibility compliance: zero ScriptTags, zero auto-redirect.
    lowered = jsx.lower()
    assert "scripttag" not in lowered
    assert "additional_scripts" not in lowered
    assert "window.location" not in lowered
    assert "document.location" not in lowered
    assert "navigation.navigate" not in lowered
    assert not re.search(r"<\s*script\b", lowered)


def test_thank_you_extension_fetch_session_try_catch_finally_and_effect_deps() -> None:
    jsx = (EXT_ROOT / "src" / "ThankYouCodi.jsx").read_text(encoding="utf-8")

    # fetchSession must guard network calls with try / catch / finally (resetting loading).
    fetch_match = re.search(
        r"const fetchSession = useCallback\(async \(\) => \{(?P<body>.*?)\}, \[[^\]]*\]\);",
        jsx,
        re.DOTALL,
    )
    assert fetch_match is not None
    fetch_body = fetch_match.group("body")
    assert "try {" in fetch_body
    assert "catch (" in fetch_body
    assert "finally {" in fetch_body
    assert "setLoading(false)" in fetch_body

    # Initial mount useEffect must depend on fetchSession and MUST NOT re-run on issueAttempt/phoneInput.
    effect_match = re.search(
        r"useEffect\(\(\) => \{\s*let active = true;.*?\}, \[(?P<deps>[^\]]*)\]\);",
        jsx,
        re.DOTALL,
    )
    assert effect_match is not None
    deps = [d.strip() for d in effect_match.group("deps").split(",") if d.strip()]
    assert "fetchSession" in deps
    assert "issueAttempt" not in deps
    assert "phoneInput" not in deps

    # Polling status callback must refresh cap/MTU flags and clear stale SPEI fallback.
    assert "statusData.exceeds_codi_cap" in jsx
    assert "statusData.exceeds_mtu_advisory" in jsx
    assert "statusData.spei_advisory" in jsx
    assert "setSpeiFallback(null)" in jsx


def test_thank_you_extension_total_size_under_64kb_shopify_limit() -> None:
    files = [
        p
        for p in EXT_ROOT.rglob("*")
        if p.is_file() and "node_modules" not in p.parts
    ]
    assert files, "Expected files inside extensions/codi-thank-you/"
    total_bytes = sum(p.stat().st_size for p in files)
    assert total_bytes <= MAX_EXTENSION_BYTES, (
        f"Extension directory size {total_bytes} bytes exceeds Shopify 64 KB ({MAX_EXTENSION_BYTES}) limit"
    )
