"""Offline AWS CDK synthesis entrypoint for ShopifyCodiStack."""

from __future__ import annotations

from pathlib import Path

from aws_cdk import App

from infra.stack import ShopifyCodiStack


def synthesize(outdir: str | Path | None = None) -> None:
    """Synthesize ShopifyCodiStack into cdk.out/ without network calls."""
    target_outdir = str(outdir or (Path(__file__).resolve().parent.parent / "cdk.out"))
    app = App(outdir=target_outdir)
    ShopifyCodiStack(app, "ShopifyCodiStack")
    app.synth()


if __name__ == "__main__":
    synthesize()
