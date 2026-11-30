# Traceability matrix — principles ↔ use cases ↔ demos

This page is a navigation artifact, not a policy source. It maps the
numbered principles, use cases, and demo applications onto each other so
a reader can answer three questions quickly:

- *Where is this principle demonstrated?*
- *Which principles does this use case exercise?*
- *What is this demo actually proving?*

Authority stays with the referenced documents: [`principles.md`](principles.md)
(indexes the principles and their normative sources),
[`use-cases.md`](use-cases.md) (the flows), and the demos under
`../examples/`. When the matrix and a source disagree, the source wins —
fix the matrix.

## Numbered index

### Principles

| # | Principle | One-line meaning |
|---|---|---|
| P1 | Transactional intent | The caller's transaction owns durable intent; rollback leaves no phantom job or event |
| P2 | Caller-owned transaction handle | APIs accept the caller's transaction; engine-owned connections only serve already-committed work |
| P3 | One relational database per UoW | Atomicity is one backend transaction; cross-database atomicity is never promised |
| P4 | Strict lifecycle state | Engine states are controlled enums; business state lives in payload/result |
| P5 | No silent loss | Every failure is visible, queryable, countable — the central invariant |
| P6 | At-least-once execution | Handlers may re-execute; idempotency is a required contract |
| P7 | Unsupported capabilities fail loudly | A kernel that cannot honor priority or rate limits must raise, never ignore silently |
| P8 | Human action is first-class | Operators settle/replay/resume through an audited surface |
| P9 | Recovery loops self-heal | A recovery loop that cannot recover its own session is not recovery — scheduler, reconcile, rescue all reconnect |
| P10 | Manual revival is operator-driven | Stalled work revives through conscious `resume_step`, never automatic magic |

### Use cases

| # | Use case | Status |
|---|---|---|
| UC1 | Enqueue a job in the business transaction | Implemented |
| UC2 | External effects and the crash window | Pattern documented — the application owns idempotency keys |
| UC3 | One business event, multiple independent reactions | Implemented (decision 0002) |
| UC4 | Job Manager uses a separate database: application outbox + relay | Implemented (decision 0003) |
| UC5 | Job-first integration with a protection key | Implemented (decision 0004) |
| UC6 | React to an event after it commits, without silent loss | Implemented (decision 0002) |
| UC7 | Publish events to an external broker | Application-owned — outside the framework's scope |

### Demos

| # | Demo | Kind |
|---|---|---|
| D1 | `examples/order_flow.py` | Single-file walkthrough |
| D2 | `examples/invoice_flow/` | Full application (FastAPI + human inbox UI) |
| D3 | `examples/supplier_onboarding/` | Full application |
| D4 | `examples/financial_approval/` | Full application |
| D5 | `examples/bulk_import/` | Full application |
| D6 | `examples/rag_demo/` | Full application |
| D7 | `examples/event_fanout.py` | Feature proof |
| D8 | `examples/relay_crossdb.py` | Feature proof (two real databases) |
| D9 | `examples/protection_key_crossdb.py` | Feature proof (four scenarios, two databases) |
| D10 | `examples/progress_heartbeat.py` | Feature proof |
| D11 | `examples/resilience_drill/` | Failure-and-recovery drill |

## Principles → where they are demonstrated

| Principle | Exercised by use cases | Watch it in demos |
|---|---|---|
| P1 Transactional intent | UC1, UC3, UC4, UC6 | D1, D2, D8 |
| P2 Caller-owned transaction handle | UC1, UC4, UC5 | D1, D8, D9 |
| P3 One relational database per UoW | UC4, UC5 (the reason relay and protection keys exist) | D8, D9 |
| P4 Strict lifecycle state | UC5 (`stalled` is a distinct terminal state) | D3, D4, D9 |
| P5 No silent loss | UC3, UC4, UC5, UC6 + resilience | D5 (error queue), D7 (DLQ isolation), D8 (redelivery), D9 (stalled is countable), D11 (oracle) |
| P6 At-least-once execution | UC2 + resilience | D6 (retry/timeout/DLQ replay), D11 (rescued jobs re-execute) |
| P7 Fail loudly on unsupported capabilities | — (enforced by kernel contract tests, not user-visible behavior) | — |
| P8 Human action first-class | UC1 (human tasks inside flows) | D2 (inbox), D4 (multi-level approval chain), D5 (map/approve) |
| P9 Recovery loops self-heal | resilience (cross-cutting) | D10 (heartbeats keep live work visible), D11 (blackout/outage recovery) |
| P10 Manual revival operator-driven | UC5 | D9 (`resume_step` revives the stalled run) |

## Use cases → principles they exercise

| Use case | Principles | Demo |
|---|---|---|
| UC1 | P1, P2, P3, P8 | D1, D2, D3, D4, D5 |
| UC2 | P6 | D6 |
| UC3 | P1, P5 | D7 |
| UC4 | P1, P2, P3, P5 | D8 |
| UC5 | P2, P4, P5, P10 | D9 |
| UC6 | P1, P5 | D7 |
| UC7 | — | — (no demo; the framework does not own broker delivery) |

## Demos → what they prove

| Demo | Use case | Principles on display |
|---|---|---|
| D1 `order_flow` | UC1 | P1, P2 — domain write, job, and run advance commit atomically |
| D2 `invoice_flow` | UC1, UC2 | P1 — GL posting atomic with job finish; P8 — real human inbox with i18n |
| D3 `supplier_onboarding` | UC1 | P4 — ~20-step conditional DAG with parallel checks |
| D4 `financial_approval` | UC1 | P4 — parallel risk fan-out DAG; P8 — sequential multi-level approvals |
| D5 `bulk_import` | UC1 | P5 — per-row errors are a visible queue; P8 — human map/approve |
| D6 `rag_demo` | UC2 | P6 — external 'LLM' with timeout, backoff retry, DLQ replay |
| D7 `event_fanout` | UC3, UC6 | P5 — a dead CRM reaction lands in DLQ while siblings complete |
| D8 `relay_crossdb` | UC4 | P1, P5 — relay crash window redelivers; durable idempotency absorbs it |
| D9 `protection_key_crossdb` | UC5 | P4, P5 — orphans stall as a countable terminal state; P10 — operator resume revives |
| D10 `progress_heartbeat` | — | P9 supporting evidence — heartbeats keep live work fresh so zombie rescue never fires on healthy jobs |
| D11 `resilience_drill` | — (cross-cutting) | P5, P6, P9 — worker blackout, database outage, zombie rescue, with a consistency oracle at the end |

## Cross-cutting observations

- **P5 (no silent loss)** appears in the most rows by design — it is the
  central invariant, and every failure mode exercises a different facet:
  DLQ isolation (D7), relay redelivery (D8), stalled visibility (D9),
  zombie rescue (D11).
- **P7** is the only principle without a demo because it is invisible
  when correct: kernels raise on `priority`/`limits` they cannot honor,
  proven by `tests/test_kernel_contract.py`
  (`test_native_rejects_unsupported_capabilities`).
- **UC7** is the only use case without a demo because the framework does
  not own broker delivery — it remains application-side integration,
  documented in [`use-cases.md`](use-cases.md#use-case-7-publish-events-to-an-external-broker).
- Large-scale evidence beyond demos: the chaos laboratory in
  `.spikes/stress_demo/` (90 minutes, overlapping worker blackouts and
  database outages, ~68k jobs with 1:1:1 business consistency) backs the
  resilience rows in [`reliability.md`](reliability.md).
