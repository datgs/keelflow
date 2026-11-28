# keelflow spec — schema contract

Reference DDL: `src/keelflow/postgres/schema.sql`. Column names are
normative; types adapt per DB (`jsonb`→`json`/`nvarchar(max)`…).

## Tables

| Table | Purpose | Key invariants |
|---|---|---|
| `keelflow_jobs` | One row per job (durable intent + mirror of kernel job) | `status` enum; `context` JSONB snapshot at enqueue; `concurrency_key` serializes execution; `parent_job_id` for bulk children; `assignee`/`claimed_by`/`due_at` for human jobs; `cancel_requested` cooperative cancel flag |
| `keelflow_workflow_runs` | One run of a workflow definition | `inputs` JSONB; `status` incl. `blocked` while a human step waits; trigger columns `triggered_by_entity_type/_id`, `trigger_config`, `trigger_ctx`, `terminal_outcome` (`succeeded|rejected|failed|cancelled|stalled`); protection-key columns `protection_key`, `dormant_since`, `activated_at` — shell runs start `dormant` (decision 0004), `callback_state` (`none|pending|done|failed`) — see `03-workflow.md` |
| `keelflow_step_runs` | Per-step state within a run | `job_id` links to the executing job; `outputs` JSONB feeds `${{ }}` refs |
| `keelflow_chunks` | Bulk scheduling unit | `parent_job_id`; `status`; lease fields for reclaim |
| `keelflow_row_status` | Per-row outcome for bulk jobs | `(job_id, row_key)` unique-ish; `status` pending/processing/done/failed; `chunk_id` links row→chunk; `error` for error queue |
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
- never: non-terminal rows, pending/failed outbox, `keelflow_audit`,
  `keelflow_entity_state`. `None` disables a category; per-table `batch`
  bounds each call — callers repeat until counts reach 0.

## Status enums (normative)

- jobs / step_runs / workflow_runs / chunks:
  `pending | claimed | running | blocked | done | failed | cancelled | stalled`
- workflow_runs.terminal_outcome: `succeeded | rejected | failed`
- workflow_runs.callback_state: `none | pending | done | failed`
- row_status: `pending | processing | done | failed`
- outbox: presence in table = pending; `published_at NOT NULL` = delivered
