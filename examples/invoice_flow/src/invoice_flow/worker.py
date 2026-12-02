"""Kernel worker for the demo — claims keelflow jobs and dispatches handlers.

    uv run python -m invoice_flow.worker

Demo only: no auth, localhost infrastructure assumed.
"""
from __future__ import annotations

import os

from keelflow.engine.worker import run_worker

from .registry import DSN_ENV, build_registry

if __name__ == "__main__":
    if DSN_ENV not in os.environ:
        os.environ[DSN_ENV] = (
            "postgresql://postgres:postgres@localhost:5544/keelflow")
    # the demo app and seeds push dispatch jobs through chancy — the
    # worker must consume the SAME kernel backend (post-kernel-port
    # regression: run_worker defaults to native, silently ignoring the
    # chancy tables the app writes to).
    import chancy

    from keelflow.engine.chancy_kernel import ChancyKernel

    client = chancy.Chancy(
        os.environ[DSN_ENV],
        prefix=os.environ.get("KEELFLOW_KERNEL_PREFIX",
                              "keelflow_kernel_inv_"))
    run_worker(registry=build_registry(), kernel=ChancyKernel(client))
