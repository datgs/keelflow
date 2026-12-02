# Execution Plan: Demo remediation — make examples safe adoption material

Date: 2026-12-02

## Status

Active — approved by user 2026-12-02 ("Viết plan remediation rồi implement
theo từng tier").

## Outcome

Every example cited by the adoption docs (`src/keelflow/adoption/`) teaches
only patterns the framework endorses. An adopter can copy any handler, wiring,
or route from the canonical demos without inheriting silent failures, security
holes, or engine misuse. Verified by demo test suites + behavioral smoke, not
by reading alone.

Non-goals: redesigning demo business UIs, adding new engine features, making
demos production-grade (they remain localhost demos — but the boundary between
"demo simplification" and "unsafe pattern" must be explicit, usually one
comment), converting demos to YAML definitions.

## Context — findings inventory (three independent reviewers, 2026-12-02)

### Tier 1 — blocks adoption

- **T1.1** `examples/order_flow.py` never demonstrates transactional intent:
  no business write anywhere, no `orders` table, `PostStep` handler is a
  no-op, `ctx.uow` invisible. It is the README-cited first-read file and fails
  its purpose structurally. Also: `human.review@v1` registered with the real
  handler `PostStep` (dead code implying human tasks execute handlers — should
  be `_NoopH`); empty `class P(BaseModel): pass` schemas silently strip the
  `entity_type`/`entity_id`/`sm_actions` injected by `creates_job`; human
  completion uses `{"ok": true}` instead of the `decision` vocabulary; uses
  the production kernel prefix + default shared database with no isolation
  warning.
- **T1.2** `bulk_import/app.py:218,383` — `bulk.progress(conn, job_id)`
  wrong arity (engine signature `(uow, storage, job_id)`) → guaranteed
  TypeError/500 on the import detail and job pages — the demo's headline
  feature.
- **T1.3** `supplier_onboarding/seed_console.py:60` — missing
  `autocommit=True`; the pre-check SELECT poisons every later transaction
  block into nested savepoints; the script prints success but writes nothing.
  (Exact bug fixed in bulk's seed this week and documented in reference.md.)
- **T1.4** double-submit ungated in three demos:
  `supplier_onboarding/app.py:180-189` (`/onboard` always starts),
  `bulk_import/app.py:200-206` (status guard UPDATE rowcount never checked),
  `financial_approval/app.py:192-195` (submit unconditionally). Adoption
  decision guide explicitly tells adopters to gate this in their app — the
  canonical examples must demonstrate gating.

### Tier 2 — copy-unsafe

- **T2.1** provider callback endpoints have zero auth:
  `supplier_onboarding/app.py:291-312`, `financial_approval/app.py:324-341`.
  Demo posture is fine; missing is the loud comment/token check marking the
  auth boundary adopters must implement. Same class: missing provider
  idempotency-key guidance at the "a real integration would POST here" lines
  (`financial_approval/app.py:265-274`, `supplier_onboarding/app.py:241-246`).
- **T2.2** `invoice_flow` writes `keelflow_entity_state` directly in
  `app.py:214-218`, `seed.py:38-44`, `seed_console.py:87-93` — unnecessary
  (entity rows self-create on first transition) and contradicts the module
  docstring. Delete the inserts.
- **T2.3** `rag_demo/registry.py:253-261,291-298` — `GenerateH` and
  `ReviewCompleteH` query sibling step outputs filtered by `question_id`
  across ALL runs (cross-run contamination) instead of input wiring
  `${{ steps.x.outputs.y }}`. Real correctness bug + teaches hand-querying
  engine tables inside handlers.
- **T2.4** `invoice_flow/registry.py:76-82` — `PostLedgerH` probes
  `demo_invoices` through a fresh psycopg connection instead of `ctx.uow`,
  contradicting the demo's own flagship teaching line.
- **T2.5** `resilience_drill/drill.py:76-83` — `WriteRow` writes the business
  row through a fresh autocommit connection outside `ctx.uow`. Use `ctx.uow`
  or carry a loud justification comment.
- **T2.6** `financial_approval/registry.py` — the `hasattr(ctx.uow,
  "connection")` probe + cursor fallback idiom repeated in ~8 handlers;
  `_status`/`_rec`/`RiskScoreH` in the same file use `ctx.uow.execute`
  directly. Pick the sanctioned idiom (`uow.execute`/`uow.native`), use it
  uniformly.
- **T2.7** `financial_approval/app.py:227-234` — cancel button cancels only
  one job of a parallel fan-out; label or fix.

### Tier 3 — consistency/teaching coherence

- **T3.1** chancy-by-default everywhere without rationale while the engine
  positions native as the default with stronger guarantees. Decision: demos
  stay on chancy where they demonstrate chancy-specific ops OR switch to
  native — must be explicit either way. (Resolve at implementation time with
  evidence; default position: switch the canonical teaching demos
  (invoice_flow) to native, keep one demo on chancy explicitly labeled as
  the chancy reference, e.g. financial_approval which uses chancy queue
  features — verify what it actually uses first.)
- **T3.2** TX discipline divergence: invoice autocommit-style vs financial
  implicit+commit-style. Pick one canonical style for demos, apply
  consistently, explain in one shared docstring paragraph.
- **T3.3** kernel prefix env override honored in workers but hardcoded in
  apps (`financial_approval/app.py:74`, `supplier_onboarding/app.py:66`) —
  make consistent.
- **T3.4** smaller doc drift: bulk README chunk_size/rows numbers;
  progress_heartbeat "lease renewal" README line; supplier "~20-step" vs 14;
  financial step-count drift; invoice test duplicating schema inline.
- **T3.5** `order_flow` isolation warning + non-production kernel prefix
  (part of T1.1 rewrite but listed for completeness).

## Task graph

- [x] R1 — Tier 1 fixes (T1.1–T1.4), each verified:
  - order_flow rewrite + run it end-to-end against scratch DB;
  - bulk.progress arity fix + live page smoke (import detail renders);
  - supplier seed autocommit + seed verification against scratch DB;
  - double-submit gating in 3 demos + behavior proof (second submit does
    not fork a second run).
- [x] R2 — Tier 2 fixes (T2.1–T2.7), verified by demo tests + targeted
  behavior checks (rag concurrent-runs test for T2.3).
- [ ] R3 — Tier 3 consistency (T3.1–T3.4) incl. the native/chancy decision
  implementation.
- [ ] R4 — cross-cutting verification: all demo test suites green, full
  engine suite green, adoption docs still accurate (update if patterns
  changed), plan completion record.

## Risks and recovery

- order_flow rewrite changes the first-read file — keep it short; the
  teaching density matters more than feature count.
- rag input-wiring refactor changes runtime behavior of a demo —
  `ReviewCompleteH` reading review outputs needs care: wiring review
  outputs into review_done input via `${{ steps.review.outputs.* }}` is
  the correct mechanism; verify human completion outputs are visible to
  the wiring at fan-in time.
- chancy→native switch touches worker/app/seed in several files per demo;
  do one demo first, verify, then replicate.
- All changes are demo-scoped; engine untouched except where a demo
  reveals a real engine gap (report, don't patch silently).

## Outcome

**All tiers implemented.** R1 (blocks-adoption): 4/4 verified.
R2 (copy-unsafe): 7/7 fixed incl. rag cross-run wiring refactor.
R3: all demos on native kernel (decision resolved by evidence — no
demo needed chancy-only features). R4: full verification green —
42+5 demo tests on native, fresh-db seed proof, 378/15 engine suite.
3 commits: R1, R2, R3+R4. No engine source touched.

## Validation

- Each demo's own pytest suite green after its fixes.
- Behavioral proofs per fix class: page renders (bulk progress), seed
  rows exist (supplier), no second run on re-submit (gating), concurrent
  same-question runs don't cross-read outputs (rag).
- `uv run pytest` full suite green at the end.
- Adoption docs cross-checked: decision-guide references still correct
  after the pattern changes.
