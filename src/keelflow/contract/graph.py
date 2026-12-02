"""Normalized graph model builder.

Definitions (workflow DAGs, state machines) and run overlays compile to
the same renderer-independent GraphModel. Deterministic by construction:
nodes follow authoring order, edges follow declaration order — layout is
the client's problem, identity is ours.
"""
from __future__ import annotations

from typing import Any

from .models import Edge, GraphModel, Node


def step_kind(step_type: str) -> str:
    if step_type.startswith("human."):
        return "human-step"
    if step_type.startswith("wait."):
        return "wait-step"
    return "step"


def workflow_graph(
    definition_data: dict[str, Any],
    *,
    step_statuses: dict[str, str] | None = None,
    extra_steps: list[dict[str, Any]] | None = None,
) -> GraphModel:
    """Build the workflow DAG model from definition DATA (the snapshot
    projection shape: steps carry id/type/input/needs/if_expr as plain
    data — never the runtime WorkflowDefinition object).

    `step_statuses` overlays execution state for run detail; absent → a
    timeless definition graph. `extra_steps` are step_runs whose ids no
    longer exist in the structure (possible only in current-fallback
    rendering after drift) — appended so execution truth is never hidden.
    """
    nodes: list[Node] = []
    edges: list[Edge] = []
    seen: set[str] = set()
    for s in definition_data.get("steps", []):
        sid = s["id"]
        seen.add(sid)
        nodes.append(Node(
            id=sid,
            kind=step_kind(s.get("type") or ""),
            label=sid,
            meta={"type": s.get("type"), "if_expr": s.get("if_expr")},
            status=(step_statuses or {}).get(sid),
        ))
        for dep in s.get("needs") or []:
            edges.append(Edge(
                id=f"{dep}->{sid}",
                source=dep,
                target=sid,
                label=s.get("if_expr"),
                kind="dependency",
            ))
    # an edge's guard label belongs to the TARGET step's if_expr — repeat
    # per edge since multiple in-edges share it; that's correct visually:
    # the guard gates entry into the step regardless of which dependency.
    for ex in extra_steps or []:
        if ex["step_id"] in seen:
            continue
        nodes.append(Node(
            id=ex["step_id"],
            kind=step_kind(ex.get("type") or ""),
            label=ex["step_id"],
            meta={"type": ex.get("type"),
                  "orphan": True,
                  "note": "step exists in execution but not in the"
                          " rendered structure (drift)"},
            status=(step_statuses or {}).get(ex["step_id"]),
        ))
    return GraphModel(
        kind="workflow",
        name=definition_data.get("name", ""),
        nodes=tuple(nodes),
        edges=tuple(edges),
    )


def state_machine_graph(
    defn: Any,
    *,
    current_state: str | None = None,
) -> GraphModel:
    """Build the SM graph from a StateMachineDefinition (state machines
    are registry-owned and small — no snapshot semantics needed; the
    graph renders the CURRENT registered definition).

    `current_state` highlights the active state for entity detail.
    Multiple transitions between the same state pair collapse into one
    edge with combined action labels — parallel edges break most layered
    renderers and carry no extra information.
    """
    outgoing: dict[str, int] = {}
    for t in defn.transitions:
        outgoing[t.from_state] = outgoing.get(t.from_state, 0) + 1
    nodes = []
    for st in defn.states:
        kind = "state"
        if st == defn.initial:
            kind = "initial-state"
        elif st not in outgoing:
            kind = "terminal-state"
        nodes.append(Node(
            id=st, kind=kind, label=st,
            meta={"current": st == current_state} if current_state else {},
        ))
    edges: list[Edge] = []
    pair_index: dict[tuple[str, str], list[str]] = {}
    pair_meta: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for t in defn.transitions:
        key = (t.from_state, t.to_state)
        pair_index.setdefault(key, []).append(t.action)
        pair_meta.setdefault(key, []).append({
            "action": t.action,
            "guard": dict(t.guard or {}),
            "creates_job": t.creates_job,
            "triggers_workflow": (
                t.triggers_workflow.workflow
                if t.triggers_workflow else None),
        })
    for (src, dst), actions in pair_index.items():
        edges.append(Edge(
            id=f"{src}->{dst}",
            source=src, target=dst,
            label=" / ".join(actions),
            kind="transition",
            meta={"transitions": pair_meta[(src, dst)]},
        ))
    return GraphModel(
        kind="state-machine",
        name=defn.name,
        nodes=tuple(nodes),
        edges=tuple(edges),
    )
