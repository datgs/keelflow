# Use-case decision guide — choose before you build

Every row maps an application need to the keelflow primitive that
supports it. Use exactly one primitive per row — combining them is
normal (a DAG step can be a job type of any flavor), but each cell in
the "primitive" column is supported, tested, and has a linked example.
If your need does not match any row, it is **not supported** — do not
improvise.

## 1. Core execution patterns

| Application need | Primitive | API surface | Config essentials | Best example | Trade-offs / NOT for |
|---|---|---|---|---|---|
| One background action committed atomically with a business write | **Job** | `JobService.enqueue(...)` inside your transaction (`docs/guide.md` §5) | `JobTypeSpec(type=..., input_schema=..., handler=..., retry=RetryPolicy(...))` | `examples/order_flow.py` | Not for multi-step flows — use a workflow. Handler may re-execute; external side effects need provider idempotency |
| Multi-step flow with dependencies, branches, parallelism, resume | **Workflow DAG** | `WorkflowService.start(name, inputs, ctx, tx)` (`docs/guide.md` §6) | `WorkflowDefinition(name, steps=(StepSpec(id, type, input=..., needs=..., if_expr=...)))` or YAML `definitions/workflows/*.yaml` | `examples/financial_approval` (23-step fan-out) | Not for simple one-shots — overhead is real. Editing a definition terminalizes in-flight runs (definition drift) — treat definitions as versioned artifacts |
| A step must wait for a human decision | **`human.*` step** | `HumanTaskService.claim/complete` in YOUR app surface (`docs/guide.md` §8) | `JobTypeSpec(type="human.x@v1", is_human=True, human_task=HumanTaskOptions(assignee_role=...), handler=_NoopH)`; completion `{"decision": "reject"}` terminalizes the run `rejected` | `examples/invoice_flow` (inbox UI) | Not for machine timeouts — a human step parks indefinitely. Inbox UX, roles, and permissions are application-owned |
| A step must wait for an external system callback | **`wait.*` step** | `JobService.signal(uow, job_id, result)` / `signal_failure` from YOUR callback route (`docs/guide.md` §6 external-wait) | `JobTypeSpec(type="wait.x@v1", input_schema=..., is_external_wait=True)` — NO handler; correlation table is yours | `examples/financial_approval` (bank preverify + fx quote) | Not for timeouts — no built-in wait timeout in V1. Provider auth, callback routing, and correlation are application-owned |
| Long-running machine step in a flow | machine job step | registered handler runs in worker (`docs/guide.md` §3-4) | `timeout_seconds`, `retry`, `progress_report_timeout_seconds` for heartbeats | `examples/rag_demo` (LLM-like flaky step) | DB writes inside `ctx.uow` roll back on failure — keep them there. External effects do not roll back |
| Execute same work over many rows with partial failure tolerance | **Bulk job** | `BulkJobPayload` + `process_row`/`process_batch` (`docs/guide.md` §10) | `atomic='chunk'\|'row'`, `chunk_size`, error queue is automatic | `examples/bulk_import` | Not for heterogeneous steps — bulk is one operation over many rows. Per-row errors surface in the error queue, not as job failure |

## 2. Flow composition patterns

| Application need | Primitive | Notes | Example |
|---|---|---|---|
| Entity with a lifecycle (draft → review → posted) driving workflows | **Entity state machine** | `StateMachineDefinition` or YAML `definitions/state_machines/*.yaml`; transitions can `triggers_workflow` with `on_succeeded/on_rejected/on_failed` mapping back to states | `examples/invoice_flow` (the canonical SM+workflow composition) |
| Parallel independent checks that fan back in | parallel steps + `needs` | steps with identical `needs` run in parallel; fan-in step lists all of them in `needs` | `examples/financial_approval` (risk fan-out) |
| Conditional branches | `if_expr` guard | whitelist grammar: `${{ steps.x.outputs.y }}` comparisons only — NO arbitrary expressions; skipped steps render as `skipped` | `examples/financial_approval` |
| One business event → several independent reactions | **outbox event fan-out** | `EventBus.publish` writes one event + one job per declared reaction, atomically (`docs/guide.md` §11) | `examples/event_fanout.py` |
| Keelflow lives in a different database than the app | **cross-database relay** or **protection key** | relay: app outbox table + framework relay forwards intents (use case 4); protection key: shell run first, business commit carries the key (use case 5) — read `docs/use-cases.md` before choosing | `examples/relay_crossdb.py`, `examples/protection_key_crossdb.py` |
| Recurring execution | **cron scheduling** | `CronSpec` on the job type; scheduler runs in ONE process | — |

## 3. Configuration essentials you must get right

These are the settings AI adopters most often invent or misconfigure.
The valid forms:

- **Type names**: `"domain.action@vN"` — versioned, e.g. `mail.send@v1`.
  Human steps MUST use the `human.` prefix; external waits the `wait.`
  prefix. Other prefixes have no magic.
- **Retry**: `RetryPolicy(max_attempts=N, base_seconds=..., backoff=...,
  jitter=...)`. `JobResult(status="failed")` is a DECLARED failure —
  instant terminal, no retry burn. A raised exception burns retries.
  Choose deliberately: business rejection → declared failure;
  transient infra error → raise.
- **Input wiring**: `"${{ inputs.x }}"` for run inputs,
  `"${{ steps.STEPID.outputs.KEY }}"` for step outputs. Bare attribute
  access is REJECTED by the compiler — interpolation form only.
- **Concurrency serialization**: `ConcurrencySpec(key="payload.field")`
  serializes same-key executions via advisory lock.
- **Human completion result**: `{"decision": "approve"|"reject", ...}` —
  `reject` makes the run outcome `rejected` (a business outcome, NOT a
  failure); anything else is success.

## 4. Explicitly NOT supported in V1 — do not improvise

- No workflow-level timeout/deadline, no wait-step timeout. Design
  around it with application-level sweeps if needed.
- No automatic revival of stalled runs — operator-driven by design.
- No dynamic subscription for events — reaction mapping is static at
  registration.
- No multi-tenant isolation inside one database — separate deployments.
- No broker-backed delivery (Kafka/SQS) — Postgres is the transport.
- No run-level idempotency key in V1 — `wf.start` does not dedupe;
  two starts of the same inputs create two runs. If double-submission
  is possible, gate it in your app (unique constraint on a business
  key, or `unique_key` on the enclosing job). Roadmap item.
- Display types are a closed vocabulary (`spec/09`): no html, no
  markdown, no charts, no expressions in the operator console.

## 5. YAML or code for definitions?

Both are supported. Prefer **YAML** (`definitions/workflows/*.yaml`,
`definitions/state_machines/*.yaml`) when definitions are authored or
edited by AI or non-engineers: the loader validates everything at load
with machine-actionable errors. Prefer **code** (`register_workflow`,
`register_job_type`) when definitions need computation or reuse of
Python constants. Handlers, retry policies, and input schemas are
ALWAYS code — YAML only carries the wiring.
