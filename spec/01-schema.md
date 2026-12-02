# keelflow spec — schema contract

Reference DDL: `src/keelflow/postgres/schema.sql`. Column names are
normative; types adapt per DB (`jsonb`→`json`/`nvarchar(max)`…).

## Tables

| Table | Purpose | Key invariants |
|---|---|---|
| `keelflow_jobs` | One row per job (durable intent + mirror of kernel job) | `status` enum; `context` JSONB snapshot at enqueue; `concurrency_key` serializes execution; `parent_job_id` for bulk children; `assignee`/`claimed_by`/`due_at` for human jobs; `cancel_requested` cooperative cancel flag |
| `keelflow_workflow_runs` | One run of a workflow definition | `inputs` JSONB; `status` stays `running` while any step is non-terminal (including steps parked on human/external input); trigger columns `triggered_by_entity_type/_id`, `trigger_config`, `trigger_ctx`, `terminal_outcome` (`succeeded|rejected|failed|cancelled|stalled`); protection-key columns `protection_key`, `dormant_since`, `activated_at` — shell runs start `dormant` (decision 0004), `callback_state` (`none|pending|done|failed`); definition-drift columns `definition_snapshot` JSONB (as-loaded definition data projection, format_version envelope), `definition_hash` TEXT (canonical semantic hash), `failure_reason` TEXT (durable diagnostic for terminal failures that mark no step, e.g. drift) — see `03-workflow.md` |
| `keelflow_step_runs` | Per-step state within a run | `job_id` links to the executing job; `outputs` JSONB feeds `${{ }}` refs |
| `keelflow_chunks` | Bulk scheduling unit | `parent_job_id`; `status`; lease fields for reclaim |
| `keelflow_row_status` | Per-row outcome for bulk jobs | `(job_id, row_key)` unique-ish; `status` queued/running/done/failed; `chunk_id` links row→chunk; `error` for error queue |
| `keelflow_outbox` | Event facts (publish-time fan-out, decision 0002) | written in caller TX, born `published` in the same transaction as the reaction jobs; no dispatcher, no delivery tracking |
| `keelflow_entity_state` | State-machine current state | PK `(entity_type, entity_id)`; `version` for optimistic checks |
| `keelflow_intent_dedup` | Durable relay idempotency (decision 0003) | `intent_id` pk; written in the same engine transaction as the fact + fan-out jobs; survives jobs' terminal transition |
| `keelflow_audit` | Append-only audit | actor JSONB incl. `via` chain; `changes` JSONB `{k:{before,after}}`; `correlation_id` |
| `keelflow_dlq` | Execution failures after retry exhaustion | requeue with edited payload |
| `keelflow_row_archive` | Cold store for completed bulk rows (`row_disposition='archive'`) | no FKs — survives job deletion |

## Retention

`MonitoringService.purge_expired_records` — **caller-invoked** (ops command or cron job),
batched, idempotent; never implicit:

- terminal `keelflow_workflow_runs` and `keelflow_jobs` past cutoff
  (runs → step_runs cascade frees job links; `chunks`/`row_status`
  cascade with jobs — failed rows share the parent's lifetime);
- `keelflow_outbox` `status='published'` past cutoff;
- `keelflow_row_archive` and `keelflow_dlq` past their own cutoffs.
- never: non-terminal rows, queued/failed outbox, `keelflow_audit`,
  `keelflow_entity_state`. `None` disables a category; per-table `batch`
  bounds each call — callers repeat until counts reach 0.

## Status vocabulary (normative)

Every `(entity, status)` pair carries exactly one meaning. Non-terminal
statuses split into two groups:

- **Waiting states** answer "will it progress by itself?": `queued` =
  yes — an internal condition unblocks it (worker pickup, upstream
  steps completing); `waiting` = no — it requires an event from outside
  the engine (a person acting, an external callback, activation).
- **Active states** answer "who is working on it?": `claimed` = an
  owner/dispatch exists but is not finished; `running` = executing.

Terminal statuses (same meaning everywhere): `done | failed |
cancelled | stalled`. `skipped` is a step-only final status (evaluated,
deliberately not executed); `dormant` is a run-only status for shell
runs (decision 0004) — a structural state, not waiting for a business
event.

`claimed` carries two load-bearing meanings at different layers —
documented per entity, NOT unified into one definition:

- **job-level** — an owner exists (worker/kernel claim fencing, or a
  human assignee picked up the task).
- **step-level** — the step has been dispatched: a job exists and the
  machine is expected to produce an outcome. It says nothing about
  whether anyone owns the job yet.

### Status enum — `keelflow_jobs`

`queued | waiting | claimed | running | done | failed | cancelled | stalled`

| Status | Meaning at this entity | Who sets it | Self-progressing? |
|---|---|---|---|
| `queued` | waiting for a worker to pick it up | enqueue / retry / rescue | YES — kernel claims it |
| `waiting` | waiting for a person (`human.*`) or an external callback (`wait.*`); inserted in this state, no kernel claim exists | step enqueue (human/wait types) | NO — never dispatched |
| `claimed` | an owner exists, not finished: worker/kernel claim fencing token minted, or human first-claim-wins | kernel claim / `HumanTaskService.claim` | owner-driven |
| `running` | a handler is actively executing it | dispatch (`job_mark_running`) | YES — executing now |
| `done`/`failed`/`cancelled`/`stalled` | terminal | dispatch / signal / cancel / validation | — |

Human/wait jobs are INSERTED as `waiting` — never `queued`: nothing
automatic will ever pick them up. Machine jobs are inserted `queued`.
The word `blocked` does not exist on jobs (it was never reachable).

### Status enum — `keelflow_step_runs`

`queued | waiting | claimed | running | done | failed | cancelled | skipped | stalled`

| Status | Meaning at this entity | Self-progressing? |
|---|---|---|
| `queued` | waiting for upstream `needs` steps to finish | YES — the engine advances it |
| `waiting` | its job exists and waits for an outside event: human step (a person must complete it) or external-wait step (application signal) | NO |
| `claimed` | dispatched: a machine job exists and the machine is expected to produce an outcome (whether or not a worker owns it yet) | YES |
| `running` | the step's job is executing right now | YES |
| `done`/`failed`/`cancelled`/`stalled` | terminal | — |
| `skipped` | final: guard evaluated false — deliberately not executed | — |

### Status enum — `keelflow_workflow_runs`

`dormant | running | done | failed | cancelled | stalled`

- `running` means **active, not terminal** — the run has live steps.
  It says nothing about whether any step is executing right now: a run
  whose steps all wait on humans is still `running`.
- `dormant`: shell run (decision 0004) — created, holding a protection
  key, never yet activated. Structural, not waiting on a business event.
- Terminal: `done | failed | cancelled | stalled`.
- `terminal_outcome`: `succeeded | rejected | failed | cancelled | stalled`.
- `callback_state`: `none | pending | done | failed` — the trigger
  callback lifecycle, a separate enum from run status.

### Status enum — `keelflow_chunks`

`queued | running | done | failed | cancelled`

- `queued`: waiting for a chunk worker; `running`: actively processed.
- No `claimed` state exists: claiming flips straight to `running`.

### Status enum — `keelflow_row_status`

`queued | running | done | failed`

- `queued`: staged, not yet processed; `running`: actively processed by
  a chunk worker (reset to `queued` on kill-resume).

### Status enum — `keelflow_outbox`

`pending | published | failed` — the event-publication lifecycle,
separate from every work-item status above. `pending` here means
"not yet published", unrelated to job queuing. Rows are born
`published` under publish-time fan-out (decision 0002).
