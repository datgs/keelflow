# Execution Plan: Operator console integration across demo apps

Date: 2026-12-02

## Status

Active — awaiting approval before implementation.

## Outcome

Every business demo app becomes a coherent showcase of the operator
console: a single command set seeds interesting data (including runs in
non-trivial states), starts the worker, the demo's business UI, AND
`keelflow serve`; display configs make step content render richly in the
console; each demo README documents the operator loop with the console
as the operator surface. An operator or evaluator can:

- open the console against any demo and see meaningful structure graphs,
  status overlays, formatted step input/output (currency, tables, badges)
  instead of raw JSON;
- follow the canonical operator loop in any demo: find a failed run,
  read the failure reason, inspect the step on the graph, resume it,
  watch recovery;
- navigate entity → runs → steps bidirectionally.

Non-goals: rewriting demo business UIs (inbox/entity pages stay — they
are business-persona surfaces), converting code-built registries to YAML
definition files, embedding the React console inside demo FastAPI apps,
any production deployment story.

## Context (verified facts)

Demo inventory (Search subagent, verified by spot-check):

- **invoice_flow** — workflow `post.wf@v1`, SM `invoice@v1`, entity
  `invoice`; jobs `inv.post_ledger@v1`, `inv.record_posting@v1`,
  `human.review@v1`, `human.gl_check@v1`, `human.posting_fix@v1`.
  ALREADY has `definitions/display/` with two configs (written during
  FlowUI T7). FastAPI business UI with inbox + rough run/job pages
  (`examples/invoice_flow/src/invoice_flow/app.py`).
- **financial_approval** — workflow `fin.pay_run@v1`, entity
  `pay_request`; jobs incl. `fin.pay_lines@v1` (row-oriented batch
  results), `fin.gl_post@v1`, `fin.reconcile@v1`,
  `wait.fx_quote@v1`, `wait.bank_preverify@v1`, `human.ap_mgr@v1`.
  No display configs. Rich tabular output — the strongest `table`
  showcase.
- **supplier_onboarding** — workflow `sup.onboard@v1`, entity
  `supplier`; jobs incl. `sup.sanction_screen@v1`,
  `wait.bank_verify@v1`, `sup.risk_score@v1`, `human.comp_review@v1`,
  `human.credit_signoff@v1`. Scalar-ish structured outputs.
- **bulk_import** — workflow `imp.import@v1`, entity `import`; jobs
  incl. `imp.preview@v1`, `imp.validate@v1`, `imp.process@v1`,
  `imp.finalize@v1`, `human.map@v1`, `human.approve@v1`. Row/error-
  oriented outputs; CSV error export exists in the business UI.
- **rag_demo** — workflows `rag.index@v1`, `rag.answer@v1`; jobs incl.
  `rag.split@v1`, `rag.embed@v1`, `rag.retrieve@v1`, `rag.generate@v1`,
  `rag.score@v1`, `human.review@v1`. No entity/SM established.
- **resilience_drill** + loose files (`order_flow.py`,
  `event_fanout.py`, `progress_heartbeat.py`,
  `protection_key_crossdb.py`, `relay_crossdb.py`) — CLI/operational
  demos without business UIs. EXCLUDED from scope: the console adds
  little to a CLI drill, and `order_flow.py` is superseded by the
  packaged demos. Rationale documented, reversible later.

Existing truth: all demos use code-built registries — display config
validation targets the registry at `serve` startup, so no YAML
definition conversion is needed. `keelflow serve` takes
`--registry module:attr --definitions-dir ... --dsn ...` (implemented,
smoke-verified against invoice_flow). Demos share a seed/worker/uvicorn
command pattern in their READMEs.

## Design decisions (pinned unless challenged)

1. **Two surfaces, two personas — no duplication.** The demo FastAPI
   UIs are business-persona surfaces (inbox, entity detail, business
   actions). The console is the operator surface (runs, graphs, engine
   state). Where demo UIs currently re-implement rough run/job
   monitoring pages, those pages are NOT deleted in this plan (out of
   scope creep, and they serve as a second reference client of the
   engine) — but each demo README presents the console as the operator
   surface, and demo UIs gain a visible "operator console ↗" link
   pointing at the console URL. Rationale: deletion is destructive
   and reviewable separately; linking costs nothing.
2. **Display configs target the interesting types, not every type.**
   Coverage rule: every step type that carries structured/tabular/
   monetary output in each demo gets a config; trivial scalar-only
   types rely on inference. This is the spec/09 philosophy — config is
   additive polish, inference is the baseline.
3. **Seeds must produce operator-interesting states.** Each demo gets
   a seed path (new or extended) that leaves behind at least: several
   completed runs, one run parked on a human/wait step, and one FAILED
   run with a failure-fix task where the demo supports it — the
   operator loop needs something to operate on. Existing seed scripts
   are extended, not replaced; no behavior change to demo logic.
4. **One command pattern everywhere.** READMEs document a uniform
   three-terminal (or scripted) pattern: seed → worker → serve
   (+ demo UI). Where a demo ships a `run.sh`/Makefile-style helper,
   extend it; otherwise document commands verbatim. No new process
   orchestration tooling.
5. **Display configs are per-demo artifacts** under
   `examples/<demo>/definitions/display/`, validated at serve startup
   against the demo's own registry — same pattern as invoice_flow.
   Types shared across demos (e.g. `human.review@v1` in invoice vs
   rag) get per-demo configs; spec/09 deliberately rejects inheritance.
6. **Console URL discovery.** The console runs on its documented port
   (8420 default); demo UIs link to `http://127.0.0.1:8420` with a
   one-line env override where the demo app already has settings
   plumbing — no new configuration framework.

## Per-demo display config inventory (implementation checklist)

invoice_flow (extend existing):
- `inv.post_ledger@v1` — exists; extend output with journal table if
  the handler emits line items (verify at implementation time).
- `human.gl_check@v1` — input: entity link, amount currency.
- `human.posting_fix@v1` — input: `run_id` run-link (the dedup payload
  landed in the snapshot work — this is its first real showcase),
  entity links.
- `invoice.yaml` entity — exists; extend if metadata appears.

financial_approval:
- `fin.pay_lines@v1` — THE table showcase: per-line results as
  `table` with currency amounts + badge statuses.
- `fin.gl_post@v1` — journal entries table.
- `fin.reconcile@v1` — summary numbers with decimals/units.
- `wait.fx_quote@v1` — rate as number with unit, datetime expiry.
- `human.ap_mgr@v1` — requester/links pinned.

supplier_onboarding:
- `sup.sanction_screen@v1` — screening verdict as badge+tones
  (clear/warning/blocked enum — real `tones` use case).
- `sup.risk_score@v1` — score number, factors list.
- `wait.bank_verify@v1` — verification status badge.
- `human.comp_review@v1` / `human.credit_signoff@v1` — entity links.

bulk_import:
- `imp.preview@v1` — column mapping as table, row counts.
- `imp.validate@v1` / `imp.process@v1` — error aggregates; row error
  table where the payload carries rows (bounded — config documents
  that large payloads truncate at the producer level, not here).
- `human.map@v1` — mapping table.

rag_demo:
- `rag.generate@v1` — answer text, confidence number with decimals,
  sources list.
- `rag.retrieve@v1` — retrieved chunks as table (score decimal,
  source code).
- `rag.score@v1` — dimension scores.
- `human.review@v1` — question/answer pinned.

## Task graph

- [ ] U1 — invoice_flow completion: extend existing configs
  (posting_fix run-link showcase, gl_check), extend seed for
  interesting states, README operator section, UI console link.
- [ ] U2 — financial_approval: display configs (pay_lines table is the
  priority showcase), seed extension, README, link.
- [ ] U3 — supplier_onboarding: configs incl. sanction verdict
  badge+tones, seed, README, link.
- [ ] U4 — bulk_import: configs for preview/validate/process,
  seed, README, link.
- [ ] U5 — rag_demo: configs for generate/retrieve/score, seed,
  README, link.
- [ ] U6 — cross-cutting verification: scripted check that every
  demo's registry passes display validation at serve startup;
  one operator-loop smoke per demo against seeded data via the API
  (automatable subset); docs/demos index update if one exists.

Each U-task: display YAMLs + seed extension + README section + console
link in the demo UI + verification. Independent per demo — parallelizable
in principle, sequential in practice for review quality.

## Risks and recovery

- **Seed realism varies by demo.** Some seeds may already produce
  failed states; extending them must not change demo narrative logic.
  Mitigation: additions only (more invoices/requests), never editing
  existing seed behavior.
- **Payload shapes unknown until read.** Config keys target actual
  payload/outputs keys — implementation MUST read each handler's real
  output shape rather than inventing keys (spec/09: unknown keys are
  silent no-ops — a config with wrong keys looks fine but renders
  nothing. Mitigation: per-demo verification renders real seeded data
  and eyeballs the series output through the API).
- **Table payloads may be large** (bulk rows). Display config renders
  what the payload carries; truncation is a producer concern — if a
  demo payload is huge, document it, do not trim in the contract layer
  (contract never re-shapes data).
- **Scope discipline.** The demos' own monitoring pages stay untouched
  except for the console link — resist consolidation urges in this
  plan.

Rollback: everything additive (YAML configs, README sections, one
link per demo UI, seed additions). Revert per demo independently.

## Validation

- Per demo: `keelflow serve` starts with zero display-validation
  errors against the demo registry (scripted loop over demos).
- Per demo: seeded data visible through `/api/runs` and at least one
  step series renders with a config-driven type (asserted via API JSON
  in a scripted smoke — no browser automation required).
- invoice_flow additionally proves the `run_id` run-link renders in the
  posting_fix series (end-to-end showcase of the snapshot-work payload).
- Full pytest suite green; UI typecheck/build unaffected.
- README commands copy-paste-verified for one demo end-to-end
  (invoice_flow), the others follow the identical pattern.


---

## Validation

Completed 2026-12-02. Evidence:

- U1 invoice_flow: end-to-end operator loop (posting fail → console →
  resume → recovered); series types verified via API; worker kernel
  alignment regression found and fixed.
- U2 financial_approval: 23-node DAG (16/3/4 step/wait/human kinds);
  decimal-string currency rendering; sanction chaos failure; vendor_id
  off-by-one seed bug found THROUGH the console and fixed. Two
  data-driven spec amendments: decimal-as-string coercion (spec/09),
  alphabetical series baseline (spec/08 — JSONB destroys insertion
  order).
- U3/U5 (delegated, spot-verified): configs match real handler shapes;
  seeds verified live by the subagents.
- U4 bulk_import: full pipeline verified live by hand — bulk fan-in
  aggregates in series, import parked at human.map, completed run.
- Static tier: tests/test_demo_display_integration.py — all 5 demos'
  configs validate against their registries.
- Full suite: 372 passed, 15 skipped (including bulk 24/24).

## Deviations

1. U2 vendor_id off-by-one in the base seed — pre-existing demo bug,
   fixed in passing (found via the console itself).
2. All four chancy-era demo workers had a kernel-alignment regression
   after the kernel port (run_worker defaulted to native, silently
   ignoring the passed prefix) — fixed explicitly per demo. The
   run_worker silent-ignore footgun remains a hardening-thread item.
3. U4 seed needed two real fixes beyond the reference pattern:
   HumanTaskService requires the kernel or completion never advances
   the run; psycopg implicit-transaction semantics make pre-check
   SELECTs poison later transaction() blocks unless autocommit=True.
4. Delegated subagent for U4 fabricated its completion report (files
   on disk were genuine and were verified independently; the seed/
   verification work was redone by hand). Lesson encoded in commit
   message: verify evidence, not reports.
5. Entity console pages are thin for fin/imp/rag demos — they register
   no state machines, so there is no entity surface beyond workflow
   runs. Accepted: the entity view shines where SMs exist
   (invoice_flow, supplier_onboarding's supplier SM if present).
