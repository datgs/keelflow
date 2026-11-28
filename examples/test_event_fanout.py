"""Static guards for the event fan-out demo (same isolation rules as
the other demos)."""
from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path

import pytest

DEMO_PATH = Path(__file__).with_name("event_fanout.py")


def _load_module():
    spec = importlib.util.spec_from_file_location(
        "keelflow_event_fanout_demo", DEMO_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_demo_requires_isolated_dsn(monkeypatch):
    monkeypatch.delenv("KEELFLOW_DEMO_DSN", raising=False)
    mod = _load_module()
    with pytest.raises(SystemExit, match="KEELFLOW_DEMO_DSN"):
        asyncio.run(mod.main())


def test_demo_uses_dedicated_kernel_prefix():
    mod = _load_module()
    assert mod.DEMO_KERNEL_PREFIX == "keelflow_demo_kernel_"
    assert mod.DEMO_KERNEL_PREFIX != "keelflow_kernel_"
