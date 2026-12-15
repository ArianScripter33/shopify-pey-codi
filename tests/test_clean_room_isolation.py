"""Static clean-room IP isolation, secret hygiene, and Markdown currency formatting checks."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

_FORBIDDEN_SECRET_PATTERNS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"shpat_[0-9a-fA-F]{20,}"),
    re.compile(r"shpss_[0-9a-fA-F]{20,}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"pey_live_[A-Za-z0-9]{12,}"),
]

# Allowed static endpoint/reference URLs (configuration defaults & public doc references only).
_ALLOWED_URLS = {
    "https://api.pey.mx",
    "https://mock.pey.invalid",
}

_URL_RE = re.compile(r"https?://[^\s'\"`<>)]+")
_CURRENCY_DOLLAR_RE = re.compile(r"\$\s*[0-9]")


def _iter_python_files() -> list[Path]:
    files: list[Path] = []
    for sub in ("src", "infra", "tests"):
        base = ROOT / sub
        if base.is_dir():
            files.extend(sorted(base.rglob("*.py")))
    return files


def test_zero_tavi_imports_in_python_ast() -> None:
    """AST scan of src/, infra/, tests/ confirming zero tavi or tavi.* imports."""
    py_files = _iter_python_files()
    assert py_files, "Expected Python files in src/, infra/, or tests/"

    for path in py_files:
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != "tavi" and not alias.name.startswith("tavi."), (
                        f"Forbidden TAVI import {alias.name!r} in {path}"
                    )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert mod != "tavi" and not mod.startswith("tavi."), (
                    f"Forbidden TAVI from-import {mod!r} in {path}"
                )
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "__import__":
                    if node.args and isinstance(node.args[0], ast.Constant):
                        arg_val = str(node.args[0].value)
                        assert arg_val != "tavi" and not arg_val.startswith("tavi."), (
                            f"Forbidden dynamic TAVI import {arg_val!r} in {path}"
                        )
                elif isinstance(node.func, ast.Attribute) and node.func.attr == "import_module":
                    if node.args and isinstance(node.args[0], ast.Constant):
                        arg_val = str(node.args[0].value)
                        assert arg_val != "tavi" and not arg_val.startswith("tavi."), (
                            f"Forbidden importlib TAVI import {arg_val!r} in {path}"
                        )


def test_zero_env_files_hardcoded_secrets_or_live_urls() -> None:
    """Ensure no .env files, live secrets, or unexpected live URLs exist in the deliverable."""
    env_files = [
        p
        for p in ROOT.rglob("*")
        if ".venv" not in p.parts
        and "cdk.out" not in p.parts
        and p.is_file()
        and (p.name == ".env" or p.name.startswith(".env."))
    ]
    assert env_files == [], f"Forbidden .env files detected: {env_files}"

    for path in _iter_python_files():
        content = path.read_text(encoding="utf-8")
        for pat in _FORBIDDEN_SECRET_PATTERNS:
            assert not pat.search(content), f"Potential hardcoded secret matched in {path}"

        # Ignore this clean-room scanner file's own URL literals when scanning URLs.
        if path.resolve() == Path(__file__).resolve():
            continue

        for match in _URL_RE.findall(content):
            cleaned = match.rstrip(".,;:")
            # Allow parameterized f-string URL templates (e.g. Shopify shop_domain/safe_domain).
            if "{" in cleaned and "}" in cleaned:
                continue
            if "myshopify.com/admin/api/" in cleaned:
                continue
            if cleaned.startswith("https://mock.pey.invalid/"):
                continue
            assert cleaned in _ALLOWED_URLS, f"Unexpected external URL {cleaned!r} in {path}"


def test_markdown_docs_use_no_dollar_before_currency() -> None:
    """Confirm zero '$' currency symbols in any Markdown docs present in shopify_codi_bounty."""
    md_files = sorted(
        p
        for p in ROOT.rglob("*.md")
        if ".venv" not in p.parts and "cdk.out" not in p.parts and p.is_file()
    )
    # Safely passes if M4 docs/README.md have not been created yet; checks all present .md files.
    for md_path in md_files:
        text = md_path.read_text(encoding="utf-8")
        matches = _CURRENCY_DOLLAR_RE.findall(text)
        assert not matches, f"Forbidden '$' currency formatting in {md_path}: {matches}"
