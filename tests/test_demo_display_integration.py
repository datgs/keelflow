"""Cross-demo display integration validation (U6, scripted subset).

Static tier — no databases, no workers: every demo's display configs
must validate against its own registry at serve startup. This is the
guarantee that `keelflow serve` boots clean for every demo, and it
catches config/registry drift (renamed types, dropped job types) at
test time instead of demo time.

The behavioral tier (seeded series rendering) is verified per demo at
integration time and documented in each README — it needs live workers
and is not reproduced here.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

DEMOS = {
    "invoice_flow": "invoice_flow",
    "financial_approval": "financial_approval",
    "supplier_onboarding": "supplier_onboarding",
    "bulk_import": "bulk_import",
    "rag_demo": "rag_demo",
}


@pytest.mark.parametrize("demo", sorted(DEMOS))
def test_display_configs_validate_against_registry(demo):
    pkg = DEMOS[demo]
    src = ROOT / "examples" / demo / "src"
    definitions = ROOT / "examples" / demo / "definitions"
    if not definitions.is_dir():
        pytest.fail(f"{demo}: definitions/ missing — console integration"
                    f" incomplete for this demo")
    sys.path.insert(0, str(src))
    try:
        import importlib

        reg_mod = importlib.import_module(f"{pkg}.registry")
        registry = reg_mod.build_registry()
        from keelflow.compiler.display_schema import load_display_dir

        cfgs = load_display_dir(definitions, registry)
    finally:
        sys.path.remove(str(src))
        # purge demo modules so the NEXT demo's same-named package
        # (e.g. two demos both having a 'registry') can't shadow
        for mod in [m for m in sys.modules if m.startswith(pkg)]:
            del sys.modules[mod]
    assert cfgs, f"{demo}: no display configs loaded — integration incomplete"
    # every config section passes pipeline consumption shape
    for subject, cfg in cfgs.items():
        for section, body in cfg.items():
            assert isinstance(body, dict), (
                f"{demo}/{subject}.{section}: not a mapping")
