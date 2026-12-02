# API stability and deprecation policy

This policy governs what adopters can rely on. It takes effect at the
first beta release (`0.1.0b1`).

## Current phase: alpha

While the version is `0.x.yaN` the API can change in **any** release
without deprecation, including removal of documented parameters. We
still document every breaking change in the CHANGELOG (see the
`run_worker` prefix removal in `0.1.0a4`) — but alpha adopters must
read the changelog before upgrading. Alpha exists to finish the
contract with real adopters, not to be stable.

## Beta and beyond

From the first beta:

1. **Documented public API is stable within the 0.x line.** Breaking
   changes require a deprecation cycle: the old behavior keeps working
   for at least **two minor releases** with a visible warning
   (Python `DeprecationWarning` for callables; a loud log line for
   configuration), and removal is noted in the changelog under
   "Removed".
2. **The wire/persistence contract is more stable than the Python
   API.** Engine tables (`keelflow_*`) are versioned by migrations;
   any schema change ships as an additive-or-migrating alembic
   revision with a documented upgrade path. In-place destructive
   rewrites require a major version bump.
3. **Job type and workflow definition semantics are the strongest
   contract.** A workflow definition that compiles today must compile
   and execute with the same meaning in every later 0.x release. If
   semantics must change, the change ships behind a new definition
   version — existing definitions keep their behavior (the per-run
   snapshot mechanism exists precisely to make this enforceable).

## What counts as public API

Stable surface (breaking changes need the deprecation cycle):

- `keelflow.engine.enqueue.JobService` — `enqueue`, `signal`,
  `progress`, `cancel`, `on_job_finished`
- `keelflow.engine.workflow.WorkflowService` — `start`, `retry_run`,
  `resume_run`, `advance`, `list_running_inbox`
- `keelflow.engine.human.HumanTaskService` — `inbox`, `complete`,
  `escalate_overdue`
- `keelflow.engine.monitoring.MonitoringService` — read APIs,
  `dlq_replay`
- `keelflow.engine.statemachine.EngineStateMachineService` — transition APIs
- `keelflow.engine.worker.run_worker`, `keelflow engine` CLI commands
- `keelflow.engine.registry` — `Registry`, `InMemoryRegistry`, and the
  spec types (`JobTypeSpec`, `WorkflowDefinition`, `StepSpec`,
  `StateMachineDefinition`, `JobHandler`, `JobResult`, `RetryPolicy`,
  `HumanTaskOptions`)
- `keelflow.sdk.context.JobContext` — fields documented in the
  adoption reference
- The YAML compiler surface: definition file formats documented in
  spec/01–spec/03
- Display config schema (spec/09) and the console read API (spec/08)
- `keelflow bulk` helper module documented contract

Explicitly **not** public API (may change without deprecation):

- Anything under `keelflow.postgres.storage` internals — use service
  objects, not storage internals
- Underscore-prefixed names anywhere
- The console UI's React internals — the API responses are the
  contract, not the component structure
- Test helpers and example/demo application code

## How breaking changes are communicated

1. CHANGELOG entry under "Deprecated" (behavior kept) or "Removed".
2. Migration notes in the entry when action is required.
3. The validator/compiler warns at compile time for definition-level
   deprecations where feasible — documentation is the fallback, not
   the primary channel.

## Versioning

`0.MINOR.PATCH` + stability suffix. MINOR bumps may add features and
deprecations; PATCH is fixes only. 1.0 is planned when the contract
above has survived at least one real adopter deployment per archetype
in docs/use-cases.md — the readiness criteria, not a date.
