"""In-memory Registry implementation.

Full schema validation at enqueue/execution time lives with the builder
(validate on `enqueue`) and worker (validate before `run`).
"""
from __future__ import annotations

from ..sdk import (
    JobTypeSpec,
    Registry,
    StateMachineDefinition,
    WorkflowDefinition,
)


class InMemoryRegistry(Registry):
    #: Permissions the engine itself requires at runtime; pre-registered
    #: so applications don't have to declare them. `human.release`
    #: governs the admin release/reassign intervention primitive
    #: (spec/05) — deliberately distinct from completion permissions.
    ENGINE_PERMISSIONS: frozenset[str] = frozenset(
        {"job.cancel", "job.signal", "human.release"})

    def __init__(self) -> None:
        self._job_types: dict[str, JobTypeSpec] = {}
        self._workflows: dict[str, WorkflowDefinition] = {}
        self._state_machines: dict[str, StateMachineDefinition] = {}
        self._permissions: set[str] = set(self.ENGINE_PERMISSIONS)
        self._event_fanout: dict[str, tuple[str, ...]] = {}

    def register_permission(self, permission: str) -> None:
        """Declare a permission string that specs may reference.

        Call before registering definitions that reference it — a
        `guard.permission` naming an unregistered permission fails at
        registration, not later as a silent 403.
        """
        if not permission or not isinstance(permission, str):
            raise ValueError("permission must be a non-empty string")
        self._permissions.add(permission)

    def permissions(self) -> frozenset[str]:
        """All registered permission strings (engine + application)."""
        return frozenset(self._permissions)

    def register_job_type(self, spec: JobTypeSpec) -> None:
        if (spec.progress_report_timeout_seconds is not None
                and spec.progress_report_timeout_seconds <= 0):
            raise ValueError(
                f"{spec.type!r}: progress_report_timeout_seconds "
                "must be positive")
        if spec.concurrency.max_workers is not None:
            raise ValueError(
                f"{spec.type!r}: concurrency.max_workers is declared "
                "but not enforced by any kernel — refusing to register "
                "a silent no-op limit. Remove the field or wait for "
                "per-type concurrency support.")
        if spec.is_external_wait and not spec.type.startswith("wait."):
            raise ValueError(
                f"is_external_wait type {spec.type!r} must use the 'wait.' namespace")
        if spec.is_external_wait and spec.is_human:
            raise ValueError(
                f"type {spec.type!r} cannot be both is_external_wait and is_human")
        if spec.is_external_wait and spec.handler is not None:
            raise ValueError(
                f"is_external_wait type {spec.type!r} must not declare a handler"
                " — it is resolved by signal, not dispatched")
        self._job_types[spec.type] = spec

    def register_workflow(self, defn: WorkflowDefinition) -> None:
        self._workflows[defn.name] = defn

    def register_event_fanout(
        self, event_type: str, job_types: tuple[str, ...] | list[str]
    ) -> None:
        """Declare the publish-time fan-out mapping (decision 0002):
        publishing `event_type` creates one job per listed job type in
        the same transaction. `"*"` entries apply to every event type.

        Every referenced job type must already be registered — an
        unknown reference is a deployment error that must fail here,
        not silently produce missing reactions at publish time.
        """
        for t in job_types:
            if t not in self._job_types:
                raise ValueError(
                    f"event fanout for {event_type!r} references"
                    f" unregistered job type {t!r}")
        self._event_fanout[event_type] = tuple(job_types)

    def event_fanout(self, event_type: str) -> tuple[str, ...]:
        """Job types declared for this event (specific + wildcard)."""
        return (self._event_fanout.get(event_type, ())
                + self._event_fanout.get("*", ()))

    def register_state_machine(self, defn: StateMachineDefinition) -> None:
        for t in defn.transitions:
            perm = (t.guard or {}).get("permission")
            if not perm:
                continue
            base = perm.split(":", 1)[0]
            if base not in self._permissions:
                raise ValueError(
                    f"state machine {defn.name!r} transition"
                    f" {t.action!r} references unregistered permission"
                    f" {perm!r} — call register_permission({base!r})"
                    " first")
        self._state_machines[defn.name] = defn

    def job_type(self, name: str) -> JobTypeSpec:
        return self._job_types[name]

    def workflow(self, name: str) -> WorkflowDefinition:
        return self._workflows[name]

    def state_machine(self, name: str) -> StateMachineDefinition:
        return self._state_machines[name]

    def list_workflows(self) -> tuple[str, ...]:
        return tuple(sorted(self._workflows))

    def list_state_machines(self) -> tuple[str, ...]:
        return tuple(sorted(self._state_machines))

    def entity_types(self) -> tuple[str, ...]:
        """Distinct entity types across registered state machines —
        the combobox filter domain for entity lookup."""
        return tuple(sorted({d.entity for d in self._state_machines.values()}))
