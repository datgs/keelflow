"""Worker process — claims and runs machine jobs (human steps are UI-side).

    uv run python -m supplier_onboarding.worker

NativeKernel is the engine default — `run_worker` bootstraps it when no
kernel is passed. Nothing in this demo needs chancy-only features; the
demos deliberately model the recommended backend so adopters copy the
right default. (For a chancy deployment, construct the client and pass
`kernel=ChancyKernel(client)` — see docs/guide.md §16.)
"""
from __future__ import annotations

from keelflow.engine.worker import run_worker

from .registry import build_registry


def main() -> None:
    run_worker(registry=build_registry())


if __name__ == "__main__":
    main()
