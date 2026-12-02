"""Contract DTOs — the shapes every operator console consumes.

Plain dataclasses, JSON-serializable by construction (str/int/float/
bool/None/list/dict leaves only). No engine internals leak: enums are
flattened to their string values, datetimes to ISO-8601 strings, UUIDs
to str. Clients never reverse-engineer engine row shapes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# ── normalized graph model ─────────────────────────────────────────────


@dataclass(frozen=True)
class Node:
    """A vertex in any operator graph (workflow step or SM state).

    `kind` drives the client's shape/style mapping:
    - workflow graphs: "step" (machine), "human-step", "wait-step";
    - state-machine graphs: "state", "initial-state", "terminal-state"
      (a state with no outgoing transition is marked terminal purely
      for rendering emphasis — state machines are cyclic in general).
    `status` is present ONLY on run-instance overlays, never on
    definition graphs — definitions are timeless.
    """
    id: str
    kind: str
    label: str
    meta: dict[str, Any] = field(default_factory=dict)
    status: str | None = None


@dataclass(frozen=True)
class Edge:
    id: str
    source: str
    target: str
    label: str | None = None      # guard text / action name
    kind: str = "dependency"      # dependency | transition
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class GraphModel:
    """Renderer-independent graph. Layout is a client concern; the
    contract guarantees only determinism: same input → same nodes/edges
    in the same order."""
    kind: str                     # workflow | state-machine
    name: str
    nodes: tuple[Node, ...]
    edges: tuple[Edge, ...]


# ── definitions ────────────────────────────────────────────────────────


@dataclass(frozen=True)
class DefinitionView:
    kind: str                     # workflow | state-machine
    name: str
    summary: dict[str, Any]       # kind-specific counts/facts
    graph: GraphModel | None = None


# ── metadata series (spec/08) ─────────────────────────────────────────


@dataclass(frozen=True)
class SeriesEntry:
    key: str
    label: str
    type: str
    value: Any
    params: dict[str, Any] | None = None
    pinned: bool = False


# ── runs ───────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class RunListItem:
    id: str
    workflow: str
    status: str
    terminal_outcome: str | None
    failure_reason: str | None
    triggered_by_entity_type: str | None
    triggered_by_entity_id: str | None
    created_at: str | None
    updated_at: str | None


@dataclass(frozen=True)
class StepDetail:
    step_id: str
    type: str
    status: str
    job_id: str | None
    attempts: int
    needs: tuple[str, ...]
    input_series: tuple[SeriesEntry, ...]
    output_series: tuple[SeriesEntry, ...]


@dataclass(frozen=True)
class RunDetail:
    id: str
    workflow: str
    status: str
    terminal_outcome: str | None
    failure_reason: str | None
    structure_source: str         # as-run | current-fallback | unavailable
    inputs_series: tuple[SeriesEntry, ...]
    graph: GraphModel             # definition structure + status overlay
    steps: tuple[StepDetail, ...]
    created_at: str | None
    updated_at: str | None


# ── entities ───────────────────────────────────────────────────────────


@dataclass(frozen=True)
class EntityDetail:
    entity_type: str
    entity_id: str
    state: str
    state_machine: str | None
    graph: GraphModel | None      # SM structure, current state highlighted
    allowed_actions: tuple[str, ...]
    metadata_series: tuple[SeriesEntry, ...]
    # bounded operational context — audit pages fetch further via API
    history: tuple[dict[str, Any], ...] = ()
    history_cursor: Any | None = None
    runs: tuple[dict[str, Any], ...] = ()
