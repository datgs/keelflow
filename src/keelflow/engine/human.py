"""Human task layer (T11) — Inbox data API over the jobs store.

Human jobs (`human.*`) live in the same store as machine jobs but are
claimed/completed by people instead of workers. `assignee` is `user:<id>`
or `role:<name>`; `claimed_by` records the first user to open the task
(first claim wins, guarded by the job row lock).

`complete` writes the result and, if the job came from a workflow step,
unblocks the run via `workflow.on_job_finished`.
"""
from __future__ import annotations

from typing import Any

from ..sdk import Actor, JobStatus, Storage, validate_outputs
from ..sdk.uow import nested_scope
from .workflow import on_job_finished


def _check_human_job(type_name: str) -> None:
    if not type_name.startswith("human."):
        raise ValueError(f"job type {type_name} is not a human task")


def _check_assignee(assignee: str | None, actor: Actor,
                    roles: list[str]) -> None:
    who = f"user:{actor.id}"
    if assignee and assignee.startswith("user:") and assignee != who:
        raise PermissionError(f"task assigned to {assignee}, not {who}")
    if (assignee and assignee.startswith("role:")
            and assignee not in {f"role:{role}" for role in roles}):
        raise PermissionError(
            f"task requires role {assignee}; actor has {roles}")


class HumanTaskService:
    """Inbox queries + claim/complete.

    `complete` handles two task kinds:
    - workflow-step tasks (`human.*` inside a DAG): completing advances
      the run via `workflow.on_job_finished`.
    - SM-created tasks (`creates_job` on a transition): payload carries
      `sm_actions` → `complete_and_transition` completes the task *and*
      applies the mapped SM transition in the same UoW.
    """

    def __init__(self, registry, kernel=None, sm=None,
                 storage: Storage | None = None) -> None:
        from .kernel import as_kernel

        self._registry = registry
        self._kernel = as_kernel(kernel) if kernel is not None else None
        self._sm = sm  # EngineStateMachineService, for complete_and_transition
        self._storage = storage

    def _store(self) -> Storage:
        if self._storage is None:
            from .worker import _get_storage

            self._storage = _get_storage()
        return self._storage

    async def my_tasks(self, uow, actor: Actor,
                       roles: list[str] | None = None) -> list[dict[str, Any]]:
        """Open tasks assigned to this user or any of their roles."""
        return await self._store().tasks_open_for(
            uow, actor.id, roles or [])

    async def claim(
        self, uow, job_id: str, actor: Actor,
        roles: list[str] | None = None,
    ) -> None:
        """First claim wins, subject to the task's assignee.

        `assignee=user:X` → only X may claim; `assignee=role:R` → the
        actor must hold role R (pass `roles`); unassigned tasks are
        claimable by anyone. Raises PermissionError on a role mismatch
        or when already claimed by someone else. Writes join the
        caller's unit of work.
        """
        roles = roles or []
        storage = self._store()
        async with nested_scope(uow) as nuow:
            row = await storage.job_lock(nuow, job_id)
            if row is None:
                raise KeyError(f"job {job_id} not found")
            _check_human_job(row["type"])
            who = f"user:{actor.id}"
            # Accept `waiting` (first claim wins) — and `claimed` as an
            # idempotent no-op when the actor already owns the task: the
            # one-click client pattern re-claims inside the Complete
            # action without knowing whether it already holds the claim.
            if row["status"] not in ("waiting", "claimed"):
                raise ValueError(f"task is not open (status={row['status']})")
            if row["claimed_by"] and row["claimed_by"] != who:
                raise PermissionError(
                    f"task already claimed by {row['claimed_by']}")
            if row["status"] == "claimed" and row["claimed_by"] == who:
                return  # already owned by this actor — idempotent re-claim
            _check_assignee(row["assignee"], actor, roles)
            await storage.task_update(
                nuow, job_id, status="claimed", claimed_by=who)

    async def complete(
        self, uow, job_id: str, actor: Actor,
        result: dict[str, Any] | None = None, *,
        roles: list[str] | None = None,
    ) -> None:
        """Complete a workflow-step human task; unblocks the owning run.

        Strict ownership contract: the task must be `claimed` BY THIS
        actor. Completing an unclaimed (`waiting`) task raises even
        when the actor is the correct assignee — ownership is only
        ever established by a claim action (first-claim-wins is the
        contention gate, and `claimed_by` is the audit record of who
        did the work). `cancel_requested` is never checked here: once
        claimed, completion wins unconditionally — the human work
        happened in the real world.

        The job update and the run advance commit together in the
        caller's unit of work.
        """
        storage = self._store()
        async with nested_scope(uow) as nuow:
            row = await storage.job_lock(nuow, job_id)
            if row is None:
                raise KeyError(f"job {job_id} not found")
            _check_human_job(row["type"])
            if row["status"] not in ("waiting", "claimed"):
                raise ValueError(f"task is not open (status={row['status']})")
            who = f"user:{actor.id}"
            if row["claimed_by"] and row["claimed_by"] != who:
                raise PermissionError(
                    f"task claimed by {row['claimed_by']}, cannot complete as {who}"
                )
            _check_assignee(row["assignee"], actor, roles or [])
            if row["status"] != "claimed":
                raise ValueError(
                    f"task is not claimed (status={row['status']}) — "
                    "claim it first; completion requires claimed-by-owner")
            # output contract at the human boundary: a malformed payload
            # raises here — nothing is written — so the caller fixes the
            # form instead of debugging broken downstream wiring later.
            # Best-effort for unregistered types (synthetic/test rows
            # inserted outside the canonical workflow path carry no
            # registration) — enforcement applies where a schema exists.
            try:
                _spec = self._registry.job_type(row["type"])
            except KeyError:
                _spec = None
            if _spec is not None:
                validate_outputs(_spec, result or {})
            await storage.task_update(
                nuow, job_id, status="done", result=result or {})
            # link back to the workflow step, if any — inside the UoW so
            # task completion + run advance commit together
            step = await storage.step_run_by_job(nuow, job_id)
            if step and self._kernel is not None:
                await on_job_finished(
                    nuow, storage, self._kernel, self._registry, job_id,
                    step, JobStatus.DONE, result or {},
                )

    async def complete_and_transition(
        self,
        uow,
        job_id: str,
        actor: Actor,
        decision: str,
        ctx,
        note: str | None = None,
        *,
        roles: list[str] | None = None,
    ) -> None:
        """Complete an SM-created human task and apply the mapped transition.

        The task's payload `sm_actions` maps decisions to SM actions, e.g.
        `{"approve": "approve", "reject": "reject"}`. The task completes
        and the transition applies in one UoW: a rejection can't leave the
        task 'done' while the entity stays in its old state. `roles` must
        come from the application's trusted actor-to-role mapping.
        """
        import json

        storage = self._store()
        async with nested_scope(uow) as nuow:
            row = await storage.job_lock(nuow, job_id)
            if row is None:
                raise KeyError(f"job {job_id} not found")
            _check_human_job(row["type"])
            if row["status"] not in ("waiting", "claimed"):
                raise ValueError(f"task is not open (status={row['status']})")
            who = f"user:{actor.id}"
            if row["claimed_by"] and row["claimed_by"] != who:
                raise PermissionError(
                    f"task claimed by {row['claimed_by']}, cannot complete as {who}"
                )
            _check_assignee(row["assignee"], actor, roles or [])
            if row["status"] != "claimed":
                raise ValueError(
                    f"task is not claimed (status={row['status']}) — "
                    "claim it first; completion requires claimed-by-owner")
            payload = row["payload"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            sm_actions = (payload or {}).get("sm_actions") or {}
            action = sm_actions.get(decision)
            if action is None:
                raise ValueError(
                    f"decision {decision!r} not allowed; valid: {sorted(sm_actions)}"
                )
            try:
                _spec = self._registry.job_type(row["type"])
            except KeyError:
                _spec = None
            if _spec is not None:
                validate_outputs(_spec, {"decision": decision, "note": note})
            await storage.task_update(
                nuow, job_id, status="done",
                result={"decision": decision, "note": note})
            from ..sdk import EntityRef
            entity = EntityRef(
                type=payload["entity_type"], id=payload["entity_id"])
            if self._sm is None:
                from .statemachine import EngineStateMachineService

                self._sm = EngineStateMachineService(
                    self._registry, self._kernel, storage=storage)
            await self._sm.transition(entity, action, ctx, nuow)

    async def release(
        self, uow, job_id: str, actor: Actor,
        roles: list[str] | None = None,
    ) -> None:
        """Release a claimed task back to `waiting` (claimer went away).

        Only the current claimer may release their own claim; operator
        intervention uses `release_as_admin`/`reassign`. Raises
        PermissionError on a claim-owner mismatch.

        Loss-of-ownership boundary: when `cancel_requested` is set the
        task terminalizes `cancelled` (advancing its owning step in the
        same UoW) instead of returning to the pool.
        """
        storage = self._store()
        async with nested_scope(uow) as nuow:
            row = await storage.job_lock(nuow, job_id)
            if row is None:
                raise KeyError(f"job {job_id} not found")
            _check_human_job(row["type"])
            if row["status"] != "claimed":
                raise ValueError(f"task is not claimed (status={row['status']})")
            who = f"user:{actor.id}"
            if row["claimed_by"] != who:
                raise PermissionError(
                    f"task claimed by {row['claimed_by']}, cannot release as {who}"
                )
            await self._lose_ownership(nuow, storage, row)

    async def release_as_admin(self, uow, job_id: str, ctx) -> None:
        """Operator intervention: force-release a task back to `waiting`.

        Requires `human.release` — bare/`:all` unrestricted, `:own`
        only with a direct ownership link (claimer, or personally
        assigned user). Loss-of-ownership boundary: a set
        `cancel_requested` terminalizes `cancelled` instead.
        """
        await self._admin_intervene(uow, job_id, ctx, new_assignee=None)

    async def reassign(
        self, uow, job_id: str, ctx, *, assignee: str
    ) -> None:
        """Operator intervention: re-point an open task at a new assignee.

        The task returns to `waiting` with `claimed_by` cleared — the
        new assignee must claim it like any pooled task. Direct
        ownership transfer is deliberately impossible: ownership only
        ever comes from a claim action. Permission and cancel-flag
        handling as in `release_as_admin`.
        """
        if not assignee.startswith(("user:", "role:")):
            raise ValueError(
                f"assignee must be user:<id> or role:<name>, got {assignee!r}")
        await self._admin_intervene(uow, job_id, ctx, new_assignee=assignee)

    async def _admin_intervene(
        self, uow, job_id: str, ctx, *, new_assignee: str | None
    ) -> None:
        from .permissions import DefaultPermissionService, _effective_actor

        perms = DefaultPermissionService()
        perms.require(ctx, "human.release")
        storage = self._store()
        async with nested_scope(uow) as nuow:
            row = await storage.job_lock(nuow, job_id)
            if row is None:
                raise KeyError(f"job {job_id} not found")
            _check_human_job(row["type"])
            if row["status"] not in ("waiting", "claimed"):
                raise ValueError(f"task is not open (status={row['status']})")
            scope = perms.scope_filter(ctx, "human.release")
            if scope.scope == "own":
                actor = _effective_actor(ctx.actor)
                who = f"user:{actor.id}"
                if row["claimed_by"] != who and row["assignee"] != who:
                    raise PermissionError(
                        f"human.release:own requires a direct ownership link;"
                        f" actor {who} neither claims nor is personally"
                        f" assigned task {job_id}")
            await self._lose_ownership(
                nuow, storage, row, new_assignee=new_assignee)

    async def _lose_ownership(
        self, nuow, storage, row, *, new_assignee: str | None = None
    ) -> str:
        """Loss-of-ownership boundary, shared by release/escalate/admin.

        The cancel flag wins over returning to the pool: when set, the
        job terminalizes `cancelled` and its owning step advances in
        the same transaction. Otherwise the task returns to `waiting`
        with `claimed_by` cleared (and optionally a new assignee).
        """
        job_id = str(row["id"])
        if row["cancel_requested"]:
            await storage.task_update(
                nuow, job_id, status="cancelled", clear_claim=True)
            step = await storage.step_run_by_job(nuow, job_id)
            if step and self._kernel is not None:
                await on_job_finished(
                    nuow, storage, self._kernel, self._registry, job_id,
                    step, JobStatus.CANCELLED, {},
                )
            return "cancelled"
        await storage.task_update(
            nuow, job_id, status="waiting", clear_claim=True,
            assignee=new_assignee)
        return "waiting"

    async def escalate_overdue(
        self, uow, *, older_than_days: int, to_role: str
    ) -> int:
        """Reassign overdue open human tasks to a manager role.

        Unflagged tasks move to `waiting` under `role:<to_role>`.
        Tasks carrying `cancel_requested` hit the loss-of-ownership
        boundary instead: they terminalize `cancelled` and advance
        their owning step in the same transaction. Returns the number
        of affected tasks (reassigned + cancelled).
        """
        storage = self._store()
        async with nested_scope(uow) as nuow:
            rows = await storage.tasks_overdue_open(nuow, older_than_days)
            if not rows:
                return 0
            reassigned = await storage.tasks_escalate_overdue(
                nuow, older_than_days, to_role)
            cancelled = 0
            for row in rows:
                if row["cancel_requested"]:
                    await self._lose_ownership(nuow, storage, row)
                    cancelled += 1
            return reassigned + cancelled
