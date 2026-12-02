"""UiContractService — the single entry point for operator consoles.

Composes MonitoringService (run reads), storage (filtered lists),
registry (definitions), and the display merge pipeline into DTOs the
JSON API serializes verbatim. No HTTP knowledge here; no rendering
knowledge either — series are typed data, not pre-formatted strings.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from ..sdk import Storage
from .display import merge_series, resolve_section_config
from .graph import state_machine_graph, workflow_graph
from .models import (
    DefinitionView,
    EntityDetail,
    RunDetail,
    RunListItem,
    StepDetail,
)


def _iso(v: Any) -> str | None:
    if isinstance(v, datetime):
        return v.isoformat()
    return str(v) if v is not None else None


class UiContractService:
    def __init__(
        self,
        registry,
        storage: Storage,
        monitoring=None,
        display_configs: dict[str, dict[str, Any]] | None = None,
        jobs=None,
    ) -> None:
        self._registry = registry
        self._storage = storage
        self._monitoring = monitoring
        self._jobs = jobs
        # subject name → parsed display config (spec/09); validated at
        # load time by the compiler, consumed here read-only.
        self._display = display_configs or {}

    # ── actions ──────────────────────────────────────────────────

    async def resume_run(self, uow, run_id: str, ctx) -> None:
        """Operator action: resume a failed/rejected run. The contract
        layer routes writes through the same engine services as every
        other caller — no private paths, no raw SQL here."""
        if self._jobs is None:
            raise RuntimeError(
                "resume requires UiContractService(jobs=JobService(...))")
        from ..engine.workflow import WorkflowService

        await WorkflowService(self._registry, self._jobs).resume_run(
            uow, run_id, ctx)

    async def resume_step(self, uow, run_id: str, step_id: str, ctx) -> None:
        if self._jobs is None:
            raise RuntimeError(
                "resume requires UiContractService(jobs=JobService(...))")
        from ..engine.workflow import WorkflowService

        await WorkflowService(self._registry, self._jobs).resume_step(
            uow, run_id, step_id, ctx)

    # ── definitions ──────────────────────────────────────────────

    def list_definitions(self, kind: str | None = None) -> list[DefinitionView]:
        out: list[DefinitionView] = []
        if kind in (None, "workflow"):
            for name in self._registry.list_workflows():
                defn = self._registry.workflow(name)
                out.append(DefinitionView(
                    kind="workflow", name=name,
                    summary={
                        "steps": len(defn.steps),
                        "human_steps": sum(
                            1 for s in defn.steps
                            if s.type.startswith("human.")),
                        "wait_steps": sum(
                            1 for s in defn.steps
                            if s.type.startswith("wait.")),
                    }))
        if kind in (None, "state-machine"):
            for name in self._registry.list_state_machines():
                defn = self._registry.state_machine(name)
                out.append(DefinitionView(
                    kind="state-machine", name=name,
                    summary={
                        "entity": defn.entity,
                        "states": len(defn.states),
                        "transitions": len(defn.transitions),
                    }))
        return out

    def get_definition(self, kind: str, name: str) -> DefinitionView | None:
        try:
            if kind == "workflow":
                defn = self._registry.workflow(name)
                from ..engine.defn_snapshot import project_definition

                return DefinitionView(
                    kind="workflow", name=name,
                    summary={"steps": len(defn.steps)},
                    graph=workflow_graph(project_definition(defn)))
            if kind == "state-machine":
                defn = self._registry.state_machine(name)
                return DefinitionView(
                    kind="state-machine", name=name,
                    summary={"entity": defn.entity},
                    graph=state_machine_graph(defn))
        except KeyError:
            return None
        return None

    # ── runs ─────────────────────────────────────────────────────

    async def list_runs(
        self,
        uow,
        *,
        workflows: list[str] | None = None,
        statuses: list[str] | None = None,
        outcomes: list[str] | None = None,
        search: str | None = None,
        created_after: Any | None = None,
        created_before: Any | None = None,
        limit: int = 50,
        cursor: tuple[Any, Any] | None = None,
    ) -> dict[str, Any]:
        page = await self._storage.ops_runs_filtered(
            uow, workflows=workflows, statuses=statuses, outcomes=outcomes,
            search=search, created_after=created_after,
            created_before=created_before, limit=limit, cursor=cursor)
        items = [
            RunListItem(
                id=str(r["id"]), workflow=r["workflow"], status=r["status"],
                terminal_outcome=r.get("terminal_outcome"),
                failure_reason=r.get("failure_reason"),
                triggered_by_entity_type=r.get("triggered_by_entity_type"),
                triggered_by_entity_id=r.get("triggered_by_entity_id"),
                created_at=_iso(r.get("created_at")),
                updated_at=_iso(r.get("updated_at")),
            )
            for r in page["items"]
        ]
        return {"items": items, "next_cursor": page["next_cursor"]}

    async def get_run_detail(self, uow, run_id: str) -> RunDetail | None:
        storage = self._storage
        row = await storage.run_get(uow, run_id)
        if row is None:
            return None
        step_rows = await storage.steps_get(uow, run_id)
        from ..engine.defn_snapshot import resolve_structure

        structure, source = resolve_structure(row, self._registry)
        step_statuses = {s["step_id"]: s["status"] for s in step_rows}
        if structure:
            needs_by_id = {
                s["id"]: tuple(s["needs"]) for s in structure.get("steps", [])
            }
            graph = workflow_graph(
                structure, step_statuses=step_statuses,
                extra_steps=[{"step_id": s["step_id"], "type": s["type"]}
                             for s in step_rows])
        else:
            # unavailable structure: render execution truth alone —
            # nodes without edges beat an empty screen.
            needs_by_id = {}
            graph = workflow_graph(
                {"name": row["workflow"], "steps": []},
                step_statuses=step_statuses,
                extra_steps=[{"step_id": s["step_id"], "type": s["type"]}
                             for s in step_rows])
        steps = []
        for s in step_rows:
            cfg = self._display.get(s["type"])
            # step input = the dispatched job's payload (inputs are not
            # stored on step_runs; the payload is the only record of
            # what interpolation produced at enqueue time). Steps not
            # yet dispatched have no input to show.
            payload: dict[str, Any] = {}
            if s["job_id"]:
                job = await storage.job_load(uow, str(s["job_id"]))
                if job and isinstance(job.get("payload"), dict):
                    payload = job["payload"]
            steps.append(StepDetail(
                step_id=s["step_id"], type=s["type"], status=s["status"],
                job_id=str(s["job_id"]) if s["job_id"] else None,
                attempts=s.get("attempts") or 0,
                needs=needs_by_id.get(s["step_id"], ()),
                input_series=merge_series(
                    payload, resolve_section_config(cfg, "input")),
                output_series=merge_series(
                    s.get("outputs") or {},
                    resolve_section_config(cfg, "output")),
            ))
        return RunDetail(
            id=str(row["id"]), workflow=row["workflow"],
            status=row["status"],
            terminal_outcome=row.get("terminal_outcome"),
            failure_reason=row.get("failure_reason"),
            structure_source=source,
            inputs_series=merge_series(row.get("inputs") or {}, None),
            graph=graph,
            steps=tuple(steps),
            created_at=_iso(row.get("created_at")),
            updated_at=_iso(row.get("updated_at")),
        )

    # ── entities ─────────────────────────────────────────────────

    async def search_entities(
        self, uow, *, entity_type: str | None = None,
        search: str | None = None, limit: int = 20,
    ) -> list[dict[str, Any]]:
        rows = await self._storage.ops_entity_search(
            uow, entity_type=entity_type, search=search, limit=limit)
        return [
            {"entity_type": r["entity_type"], "entity_id": r["entity_id"],
             "state": r["state"], "updated_at": _iso(r.get("updated_at"))}
            for r in rows
        ]

    async def get_entity_detail(
        self, uow, entity_type: str, entity_id: str
    ) -> EntityDetail | None:
        state = await self._storage.entity_state(uow, entity_type, entity_id)
        if state is None:
            return None
        # the state machine owning this entity type (first registered
        # match — multiple SMs per entity type is not a supported V1
        # shape; the registry has no such index and neither do we)
        sm_defn = None
        for name in self._registry.list_state_machines():
            cand = self._registry.state_machine(name)
            if cand.entity == entity_type:
                sm_defn = cand
                break
        graph = (state_machine_graph(sm_defn, current_state=state)
                 if sm_defn else None)
        allowed: list[str] = []
        if sm_defn:
            allowed = sorted({
                t.action for t in sm_defn.transitions if t.from_state == state
            })
        cfg = self._display.get(entity_type)
        hist_page = await self._storage.audit_trace_page(
            uow, entity_type, entity_id, limit=50)
        runs = await self._storage.ops_runs_for_entity(
            uow, entity_type, entity_id)
        return EntityDetail(
            entity_type=entity_type, entity_id=entity_id,
            state=state,
            state_machine=sm_defn.name if sm_defn else None,
            graph=graph,
            allowed_actions=tuple(allowed),
            metadata_series=merge_series(
                {}, resolve_section_config(cfg, "metadata")),
            history=tuple({
                "id": h["id"],
                "occurred_at": _iso(h.get("occurred_at")),
                "action": h["action"],
                "actor": h.get("actor"),
                "changes": h.get("changes"),
                "correlation_id": h.get("correlation_id"),
            } for h in hist_page["items"]),
            history_cursor=hist_page["next_cursor"],
            runs=tuple({
                "id": str(r["id"]), "workflow": r["workflow"],
                "status": r["status"],
                "terminal_outcome": r.get("terminal_outcome"),
                "created_at": _iso(r.get("created_at")),
            } for r in runs),
        )

    async def entity_history_page(
        self, uow, entity_type: str, entity_id: str, *,
        limit: int = 50, after_id: int | None = None,
    ) -> dict[str, Any]:
        page = await self._storage.audit_trace_page(
            uow, entity_type, entity_id, limit=limit, after_id=after_id)
        return {
            "items": [{
                "id": h["id"],
                "occurred_at": _iso(h.get("occurred_at")),
                "action": h["action"],
                "actor": h.get("actor"),
                "changes": h.get("changes"),
                "correlation_id": h.get("correlation_id"),
            } for h in page["items"]],
            "next_cursor": page["next_cursor"],
        }
