"""Metadata-series merge pipeline — spec/08 §4, implemented ONCE here.

Server-side resolution: the contract service merges data + config and
emits final series. Clients render by `type` and never re-merge.

Pipeline: producer order → hide → entries config → pinned-first reorder.
"""
from __future__ import annotations

import re
from typing import Any

from .models import SeriesEntry

# well-known names (spec/08 §6) — grows only by spec amendment
_RUN_LINK_KEYS = {"run_id"}
_JOB_LINK_KEYS = {"job_id"}
_ENTITY_ID_KEYS = {"entity_id"}


def derive_label(key: str) -> str:
    """`outputs.invoice_amount` → `Invoice amount`."""
    last = key.rsplit(".", 1)[-1] or key
    return last.replace("_", " ").capitalize()


def infer_type(key: str, value: Any) -> tuple[str, dict[str, Any] | None]:
    """Type inference for entries without explicit config (spec/08 §4):
    well-known names first, then JSON value shape. Datetimes are never
    guessed from strings — wrong guesses are worse than raw text."""
    last = key.rsplit(".", 1)[-1]
    if last in _RUN_LINK_KEYS or key in _RUN_LINK_KEYS:
        return "run-link", None
    if last in _JOB_LINK_KEYS or key in _JOB_LINK_KEYS:
        return "job-link", None
    if last in _ENTITY_ID_KEYS or key in _ENTITY_ID_KEYS:
        return "entity-link", None
    if last.endswith("_at"):
        return "datetime", None
    if last == "error":
        return "error", None
    if last.endswith("_url"):
        return "link", None
    if last == "correlation_id":
        return "code", None
    if isinstance(value, bool):
        return "boolean", None
    if isinstance(value, (int, float)):
        return "number", None
    if isinstance(value, str) or value is None:
        return "text", None
    return "json", None


def _flatten(data: dict[str, Any], prefix: str = "") -> list[tuple[str, Any]]:
    """Depth-1 flattening (spec/08 §5): nested dicts expose their direct
    children under dotted keys; arrays never flatten."""
    out: list[tuple[str, Any]] = []
    for k, v in data.items():
        key = f"{prefix}{k}"
        if isinstance(v, dict) and v:
            for ck, cv in v.items():
                out.append((f"{key}.{ck}", cv))
        else:
            out.append((key, v))
    return out


def merge_series(
    data: Any,
    config: dict[str, Any] | None = None,
    *,
    root_label: str = "value",
) -> tuple[SeriesEntry, ...]:
    """Produce the final ordered series for a data object.

    `config` is the resolved section config ({hide, entries, pinned}) or
    None for inference-only. Non-dict data renders as a single root entry.
    The pipeline is total: no input raises, no entry is dropped except
    via explicit hide.
    """
    if not isinstance(data, dict):
        t, params = infer_type("", data)
        return (SeriesEntry(key="", label=root_label, type=t,
                            value=data, params=params),)

    entries_cfg = (config or {}).get("entries") or {}
    hidden = set((config or {}).get("hide") or [])
    pinned_keys = set((config or {}).get("pinned") or [])

    # 1. producer order — alphabetical by key, NOT insertion order:
    # JSONB persistence destroys authoring order (spec/08 §4), so the
    # only deterministic storage-independent baseline is sorted keys.
    flat = sorted(_flatten(data), key=lambda kv: kv[0])

    # 2. hide
    visible = [(k, v) for k, v in flat if k not in hidden]
    visible = [
        (k, v) for k, v in visible
        if not (entries_cfg.get(k) or {}).get("hide")
    ]

    # 3. entries config — wholesale replacement of type/label/params
    entries: list[SeriesEntry] = []
    for key, value in visible:
        ov = entries_cfg.get(key) or {}
        if "type" in ov:
            etype = ov["type"]
            params = ov.get("params")  # replace, never merge
        else:
            etype, params = infer_type(key, value)
        label = ov.get("label") or derive_label(key)
        pinned = bool(ov.get("pinned")) or key in pinned_keys
        entries.append(SeriesEntry(
            key=key, label=label, type=etype, value=value,
            params=params, pinned=pinned,
        ))

    # 4. pinned-first reorder — relative order preserved within groups
    pinned_entries = [e for e in entries if e.pinned]
    rest = [e for e in entries if not e.pinned]
    return tuple(pinned_entries + rest)


def resolve_section_config(
    display_config: dict[str, Any] | None, section: str
) -> dict[str, Any] | None:
    """Pull one section (`input`/`output`/`metadata`) out of a loaded
    display config file. Absent config or absent section → inference."""
    if not display_config:
        return None
    return display_config.get(section)


_CAMEL = re.compile(r"(?<!^)(?=[A-Z])")


def config_registry_key(type_name: str) -> str:
    """Display file name = subject name exactly (spec/09 §1)."""
    return type_name
