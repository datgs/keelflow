"""DTO → JSON-safe dict conversion for the contract boundary.

Dataclasses flatten recursively; tuples become lists; everything else
must already be JSON-shaped (models.py guarantees this by construction —
the conversion here is a mechanical traversal, never a re-shaping).
"""
from __future__ import annotations

import dataclasses
from typing import Any


def to_jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            f.name: to_jsonable(getattr(value, f.name))
            for f in dataclasses.fields(value)
        }
    if isinstance(value, (tuple, list)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {k: to_jsonable(v) for k, v in value.items()}
    return value
