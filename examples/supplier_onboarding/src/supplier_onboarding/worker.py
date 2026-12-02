"""Worker process — claims and runs machine jobs (human steps are UI-side).

    uv run python -m supplier_onboarding.worker

The demo app pushes dispatch jobs through chancy with the per-demo
prefix below — the worker must consume the SAME backend (post-kernel-
port regression note: run_worker defaults to native and silently
ignores a bare prefix= argument; explicit kernel construction is the
honest wiring).
"""
from __future__ import annotations

import os

import chancy

from keelflow.engine.chancy_kernel import ChancyKernel
from keelflow.engine.worker import run_worker

from .registry import DSN_ENV, build_registry

PREFIX = os.environ.get("KEELFLOW_KERNEL_PREFIX", "keelflow_kernel_sup_")


def main() -> None:
    client = chancy.Chancy(os.environ[DSN_ENV], prefix=PREFIX)
    run_worker(registry=build_registry(), kernel=ChancyKernel(client))


if __name__ == "__main__":
    main()
