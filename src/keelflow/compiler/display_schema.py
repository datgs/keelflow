"""Display config parsing + validation — spec/09.

Load-time validation with machine-actionable errors, same style as
`loader.DefinitionError`: file, dotted key path, expected shape. The
schema is closed by design — anything unknown fails, because display
config is AI-authored and silent drift between config and renderer is
the failure mode this exists to prevent.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

# spec/09 §2 — the closed type vocabulary and per-type closed param sets.
TYPES: dict[str, dict[str, Any]] = {
    "text": {},
    "number": {"decimals": int, "unit": str},
    "currency": {"currency": str},
    "datetime": {"format": str},
    "duration": {"unit": str},
    "boolean": {"labels": list},
    "status": {},
    "badge": {"tone": str, "tones": dict},
    "link": {"label": str},
    "list": {"item_type": str},
    "table": {"columns": list},
    "json": {},
    "error": {},
    "run-link": {},
    "job-link": {},
    "entity-link": {},
    "code": {},
}

_TONES = {"neutral", "info", "success", "warning", "danger"}
_DATETIME_FORMATS = {"iso", "relative", "date", "time"}
_DURATION_UNITS = {"seconds", "milliseconds"}

# types valid as list item_type / table column type — scalars only
_SCALAR_TYPES = {
    "text", "number", "currency", "datetime", "duration", "boolean",
    "status", "badge", "link", "code", "run-link", "job-link",
    "entity-link",
}

# spec/09 §3 — closed keys at every level
_ENTRY_KEYS = {"type", "label", "params", "pinned", "hide"}
_SECTION_KEYS = {"hide", "entries", "pinned"}
_JOB_SECTIONS = {"input", "output"}
_ENTITY_SECTIONS = {"metadata"}


class DisplayConfigError(ValueError):
    """A display config file failed validation at load."""


def _err(path: Path, where: str, msg: str) -> DisplayConfigError:
    return DisplayConfigError(f"{path}: {where}: {msg}")


def _validate_params(
    path: Path, where: str, etype: str, params: Any
) -> None:
    if params is None:
        if etype == "currency":
            raise _err(path, where,
                       "currency type requires params.currency (ISO-4217)")
        return
    if not isinstance(params, dict):
        raise _err(path, where, "params must be a mapping")
    allowed = TYPES[etype]
    for k, v in params.items():
        if k not in allowed:
            raise _err(
                path, where,
                f"type {etype!r} has no param {k!r}"
                f" (allowed: {sorted(allowed) or 'none'})")
        want = allowed[k]
        if not isinstance(v, want):
            raise _err(path, where,
                       f"param {k!r} must be {want.__name__}")
    if etype == "currency" and "currency" not in params:
        raise _err(path, where,
                   "currency type requires params.currency (ISO-4217)")
    if etype == "badge":
        tone = params.get("tone")
        if tone is not None and tone not in _TONES:
            raise _err(path, where,
                       f"tone must be one of {sorted(_TONES)}")
        tones = params.get("tones")
        if tones is not None:
            bad = set(tones.values()) - _TONES
            if bad:
                raise _err(path, where,
                           f"tones values must be in {sorted(_TONES)},"
                           f" got {sorted(bad)}")
    if etype == "datetime":
        fmt = params.get("format")
        if fmt is not None and fmt not in _DATETIME_FORMATS:
            raise _err(path, where,
                       f"format must be one of {sorted(_DATETIME_FORMATS)}")
    if etype == "duration":
        unit = params.get("unit")
        if unit is not None and unit not in _DURATION_UNITS:
            raise _err(path, where,
                       f"unit must be one of {sorted(_DURATION_UNITS)}")
    if etype == "list":
        item = params.get("item_type")
        if item is not None and item not in _SCALAR_TYPES:
            raise _err(path, where,
                       f"item_type must be a scalar type"
                       f" ({sorted(_SCALAR_TYPES)})")
    if etype == "table":
        cols = params.get("columns")
        if cols is None:
            raise _err(path, where,
                       "table type requires params.columns")
        if not isinstance(cols, list) or not cols:
            raise _err(path, where, "columns must be a non-empty list")
        for i, c in enumerate(cols):
            if not isinstance(c, dict) or "key" not in c:
                raise _err(path, where,
                           f"columns[{i}] must be a mapping with 'key'")
            ctype = c.get("type", "text")
            if ctype not in _SCALAR_TYPES:
                raise _err(path, where,
                           f"columns[{i}].type {ctype!r} must be a scalar"
                           f" type ({sorted(_SCALAR_TYPES)})")
            unknown = set(c) - {"key", "label", "type", "params"}
            if unknown:
                raise _err(path, where,
                           f"columns[{i}] unknown keys {sorted(unknown)}")
            if "params" in c:
                _validate_params(path, f"{where}.columns[{i}]",
                                 ctype, c["params"])


def _validate_entry(
    path: Path, where: str, entry: Any
) -> None:
    if not isinstance(entry, dict):
        raise _err(path, where, "entry override must be a mapping")
    unknown = set(entry) - _ENTRY_KEYS
    if unknown:
        raise _err(path, where,
                   f"unknown keys {sorted(unknown)}"
                   f" (allowed: {sorted(_ENTRY_KEYS)})")
    etype = entry.get("type")
    if etype is not None:
        if etype not in TYPES:
            raise _err(path, where,
                       f"unknown type {etype!r}"
                       f" (vocabulary: {sorted(TYPES)})")
        _validate_params(path, where, etype, entry.get("params"))
    elif "params" in entry:
        raise _err(path, where, "params without type is meaningless")
    if "label" in entry and not isinstance(entry["label"], str):
        raise _err(path, where, "label must be a string")
    for flag in ("pinned", "hide"):
        if flag in entry and not isinstance(entry[flag], bool):
            raise _err(path, where, f"{flag} must be a boolean")


def _validate_section(
    path: Path, where: str, section: Any
) -> None:
    if not isinstance(section, dict):
        raise _err(path, where, "section must be a mapping")
    unknown = set(section) - _SECTION_KEYS
    if unknown:
        raise _err(path, where,
                   f"unknown keys {sorted(unknown)}"
                   f" (allowed: {sorted(_SECTION_KEYS)})")
    for lst in ("hide", "pinned"):
        if lst in section:
            v = section[lst]
            if not isinstance(v, list) or not all(
                    isinstance(x, str) for x in v):
                raise _err(path, where, f"{lst} must be a list of strings")
    entries = section.get("entries")
    if entries is not None:
        if not isinstance(entries, dict):
            raise _err(path, where, "entries must be a mapping")
        for key, entry in entries.items():
            _validate_entry(path, f"{where}.entries.{key}", entry)


def validate_display_config(
    path: str | Path, data: Any, *, kind: str
) -> dict[str, Any]:
    """Validate one parsed display config. `kind` is 'job' (sections
    input/output) or 'entity' (section metadata). Returns the data
    unchanged on success — validation is pure, no normalization."""
    path = Path(path)
    if not isinstance(data, dict):
        raise _err(path, "$", "expected a mapping")
    allowed = _JOB_SECTIONS if kind == "job" else _ENTITY_SECTIONS
    unknown = set(data) - allowed
    if unknown:
        raise _err(path, "$",
                   f"unknown sections {sorted(unknown)}"
                   f" (a {kind} type allows: {sorted(allowed)})")
    for section, body in data.items():
        _validate_section(path, section, body)
    return data


def load_display_file(path: str | Path, registry) -> tuple[str, dict[str, Any]]:
    """Load one display file. Returns (subject, config). The file name
    IS the subject (spec/09 §1): a job-type name (`x.y@vN.yaml`) or an
    entity type (`invoice.yaml`). Unknown subjects fail at load."""
    path = Path(path)
    subject = path.stem
    data = yaml.safe_load(path.read_text())
    if "@" in subject:
        # job type — must be registered
        try:
            registry.job_type(subject)
        except KeyError as exc:
            raise _err(path, "$",
                       f"display config targets unregistered job type"
                       f" {subject!r} — a display config that drifts from"
                       f" its definition is a deployment error") from exc
        kind = "job"
    else:
        # entity type — some registered state machine must own it
        entities = set()
        for name in getattr(registry, "list_state_machines", lambda: ())():
            entities.add(registry.state_machine(name).entity)
        if subject not in entities:
            raise _err(path, "$",
                       f"display config targets entity type {subject!r}"
                       f" but no registered state machine owns it")
        kind = "entity"
    return subject, validate_display_config(path, data, kind=kind)


def load_display_dir(dir_: str | Path, registry) -> dict[str, dict[str, Any]]:
    """Load every *.yaml under `display/` inside a definitions directory.
    Missing directory → empty (display config is strictly additive)."""
    dir_ = Path(dir_)
    out: dict[str, dict[str, Any]] = {}
    disp = dir_ / "display"
    if not disp.is_dir():
        # also accept being pointed at the display dir itself
        disp = dir_ if dir_.name == "display" else disp
    if not disp.is_dir():
        return out
    for f in sorted(disp.glob("*.yaml")):
        subject, cfg = load_display_file(f, registry)
        if subject in out:
            raise DisplayConfigError(
                f"{f}: duplicate display config for {subject!r}")
        out[subject] = cfg
    return out
