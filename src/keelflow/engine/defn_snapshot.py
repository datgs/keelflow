"""Canonical definition snapshot + semantic drift hash.

One serializer serves two consumers (plan: definition-snapshot):

- the per-run JSONB snapshot stored at `start()` — the structure an
  operator (or any UI) reconstructs a run from, even after the registry
  definition is edited or removed;
- the drift hash compared on every advance — any change to the authored
  definition document terminalizes the run instead of silently executing
  hybrid logic.

Pinned semantics:

- Scope is exactly what `WorkflowDefinition` owns as plain data: `name`,
  `steps` (id, type, input, needs, if_expr), and
  `validation_grace_seconds`. Runtime objects (`inputs_schema`,
  `validation_hook`) are code — excluded by design, never serialized.
- Job-type configuration (retry, timeout) and state-machine triggers are
  outside the snapshot — the unit of drift is the unit of authorship.
- The hash input is the canonical serialization of the definition DATA
  ONLY; envelope metadata (`format_version`) is never hashed, so future
  envelope changes cannot invalidate in-flight hashes.
- `steps` keep authoring order (any document change is drift — fail-fast
  philosophy); each step's `needs` is sorted because it is semantically
  a set and ordering carries no meaning.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any

from ..sdk.specs import WorkflowDefinition
from ..sdk.storage import json_default

SNAPSHOT_FORMAT_VERSION = 1


def project_definition(defn: WorkflowDefinition) -> dict[str, Any]:
    """Plain-data projection of a workflow definition.

    Contains ONLY portable data fields — no Python objects. This is the
    unit the hash covers and the snapshot embeds.
    """
    return {
        "name": defn.name,
        "validation_grace_seconds": defn.validation_grace_seconds,
        "steps": [
            {
                "id": s.id,
                "type": s.type,
                "input": s.input,
                # needs is semantically a set — sort so ordering noise
                # never false-positives as drift.
                "needs": sorted(s.needs),
                "if_expr": s.if_expr,
            }
            for s in defn.steps
        ],
    }


def canonical_json(data: dict[str, Any]) -> str:
    """Byte-stable JSON: sorted keys, tight separators, no ASCII escapes.

    Same input must produce byte-identical output — the drift hash is
    only as trustworthy as this property.
    """
    return json.dumps(
        data, default=json_default, sort_keys=True,
        separators=(",", ":"), ensure_ascii=False, allow_nan=False,
    )


def definition_hash(defn: WorkflowDefinition) -> str:
    """sha256 hex over the canonical serialization of the data projection."""
    return hashlib.sha256(
        canonical_json(project_definition(defn)).encode("utf-8")
    ).hexdigest()


def snapshot_definition(defn: WorkflowDefinition) -> dict[str, Any]:
    """JSONB-storable envelope: format metadata + canonical data projection."""
    return {
        "format_version": SNAPSHOT_FORMAT_VERSION,
        "definition": project_definition(defn),
    }


def roundtrip_equal(defn: WorkflowDefinition) -> bool:
    """Gate test helper: project → canonical JSON → reparse → equality.

    True when the projection survives a JSON round-trip unchanged —
    proving no field is lost or mutated by serialization. Runtime
    objects are excluded by projection, so equality is over data only.
    """
    projected = project_definition(defn)
    return json.loads(canonical_json(projected)) == projected


def resolve_structure(
    run_row: dict[str, Any], registry
) -> tuple[dict[str, Any] | None, str]:
    """Structure sourcing for run-detail responses (plan decision 13).

    Returns (definition_data, structure_source) where the source is:
    - "as-run" — the run carries a snapshot: the exact structure it was
      started with, immune to later registry edits;
    - "current-fallback" — legacy run (NULL snapshot): the CURRENT
      registry definition, explicitly not the as-run structure;
    - "unavailable" — legacy run whose definition is ALSO gone from the
      registry; callers must not raise, just report the gap.
    """
    snapshot = run_row.get("definition_snapshot")
    if isinstance(snapshot, str):
        # psycopg variants may hand JSONB back undecoded depending on
        # loader registration — accept both forms.
        snapshot = json.loads(snapshot)
    if snapshot and isinstance(snapshot, dict):
        data = snapshot.get("definition")
        if isinstance(data, dict):
            return data, "as-run"
    if registry is None:
        return None, "unavailable"
    try:
        defn = registry.workflow(run_row["workflow"])
    except (KeyError, TypeError):
        return None, "unavailable"
    return project_definition(defn), "current-fallback"
