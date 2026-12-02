# Execution Plan: FlowUI — operator console, contract-first

Date: 2026-11-30

## Status

Completed 2026-12-02. All tasks T1–T8 done and validated.

Validation evidence: full pytest suite 364 passed / 15 skipped
(incl. 16 contract, 23 display-schema, 8 HTTP API, and the E2E
operator-loop proof: flaky run fails → found through API → failed step
visible on graph overlay → resumed via POST endpoint → run recovers);
UI typecheck + production build pass; smoke-verified serving the
invoice_flow registry with display configs end-to-end. Two pre-existing
bulk cancellation tests flaked once under full-suite load (timing
sensitivity, pass in isolation and on re-run) — unrelated, noted for
the stress-evidence thread.

Deviations recorded during implementation:

1. POST action endpoints were not in the original task text for T2 —
   added when T4 needed them; the console operator identity is a
   deployment-level `--actor` statement (no-auth posture), recorded
   in audit trails.
2. `list` item_type renders untoned badges — per-item params deferred
   deliberately (spec/09 composition rule: rich arrays use `table`).
3. Entity metadata series renders empty until host-app metadata
   contracts exist — documented contract limit (engine tables carry
   no entity payload beyond state; spec/08 hooks are in place).
4. `keelflow serve` requires kernel migration at startup — the same
   backend selection as the worker; serve is a single-process console,
   not a worker replacement.
5. Parallel SM edges (same from→to pair) collapse into one edge with
   combined action labels in the graph model — required for layered
   rendering, transition metadata preserved in edge meta.

## Outcome

A standalone operator console for keelflow: `keelflow serve --ui` starts a
Python server exposing a JSON API and a static React build. An operator can:

- browse workflow and state-machine **definitions** (read-only graph view);
- browse **runs** with server-side search/filter/sort/pagination;
- open a **run detail** showing the definition DAG with per-step execution
  status overlayed, inspect step input/output/error/attempts in a side panel,
  and `resume_step`/`resume_run` when permitted;
- **look up an entity** (async searchable selector, no full-table load) and see
  its current state-machine state, allowed actions, and transition/audit
  history with links to related workflow runs;
- see step/field content rendered from **YAML display config** (AI-generated),
  falling back to a plain JSON viewer when no config exists.

Non-goals for V1: visual workflow editor/drag-drop authoring, embeddable
package for host apps, extracted React component library, production
authentication, real-time push updates.

## Context

Decision record of the principles agreed in brainstorming (2026-11-30):

1. **Contract-first, UI-independent.** The durable boundary is a
   monitoring/operations data contract + display schema, not the React app.
   The React UI is a reference client. Custom host UIs can consume the same
   contract. No UI code reads `keelflow_*` tables directly — access goes
   through the contract layer (`MonitoringService` / SDK services).
2. **AI-first authoring.** Workflow/state-machine definitions are YAML
   precisely so AI can generate them; display config is YAML for the same
   reason. Therefore: closed/small display schema, load-time validation with
   machine-actionable errors, deterministic renderer, schema published as a
   spec artifact. No expression language, no embedded logic.
3. **Diagram-first, not editor-first.** Renderer is `@xyflow/react` used as a
   read-only diagram viewer (`nodesDraggable=false`, no connect interactions).
   Layout is `@dagrejs/dagre`, layered; layout is computed per definition
   structure and cached — runtime status overlays do not re-layout.
   Normalized graph model is owned by the backend contract, independent of
   XYFlow shapes (spec `03-workflow.md` already requires multi-active-node
   graphs; `definition drift` rules confirm definitions are the structural
   authority).
4. **Detail inspect via side panel** (default), not modal. Shell sections
   (status, attempts, timestamps, error, actions) are engine-owned; content
   sections (input/output fields) render through YAML display config with JSON
   fallback. Custom per-step-type React renderers are a deferred extension
   point — not built in V1, not promised-away either.
5. **Large data is a design constraint.** Server-side filtering/sorting/
   pagination everywhere (cursor-based, consistent with existing
   `Page`/`JobFilter`/`RunFilter` in `src/keelflow/sdk/services.py`); entity
   lookup is an async search endpoint; graph payload size is bounded by
   progressive disclosure decisions, not by rendering everything.
6. **Standalone deployment V1.** `keelflow serve --ui` — single Python process
   serving JSON API + static assets, localhost/no-auth posture like existing
   `keelflow admin` (`README.md` honest limitations). Auth is host/proxy
   concern, documented.

Confirmed stack: Vite + React + TypeScript + Tailwind CSS + TanStack Query +
TanStack Table + `@xyflow/react` + `@dagrejs/dagre`. Package manager: pnpm.

Relevant existing truth: `src/keelflow/engine/monitoring.py` (read APIs),
`src/keelflow/sdk/services.py` (Page/filters/contracts),
`src/keelflow/compiler/loader.py` (YAML validation patterns),
`src/keelflow/admin/app.py` (existing no-auth admin server — extended or
superseded, decision below), `src/keelflow/cli.py` (registry loading).

## Directory structure

```
src/keelflow/
  ui/                       # Python server adapter (NEW)
    __init__.py
    app.py                  # HTTP server: JSON API + static file serving
    api.py                  # endpoint handlers → contract service calls
    serialize.py            # dataclass/model → JSON-safe dicts
    static/                 # built UI assets (generated, gitignored)

  contract/                 # UI-independent read/action contract (NEW)
    __init__.py
    service.py              # UiContractService — the single entry point
    models.py               # contract DTOs: DefinitionView, RunListItem,
                            #   RunDetail, GraphModel, EntityDetail, ...
    graph.py                # normalized graph model builder
                            #   (definition → nodes/edges, run → status overlay)
    entities.py             # entity lookup + state/history queries
    display.py              # display-config resolution per step type

  compiler/
    display_schema.py       # display YAML parsing + validation (NEW)
    loader.py               # extended: load display/ dir alongside workflows/

spec/
  08-display-config.md      # display YAML schema as spec artifact (NEW)

src/keelflow-ui/            # React reference client (NEW, pnpm project)
  package.json
  vite.config.ts
  tsconfig.json
  index.html
  src/
    main.tsx
    api/client.ts           # typed fetch client for the JSON API
    api/types.ts            # TS types mirroring contract DTOs
    routes/
      definitions/          # list + detail (definition graph)
      runs/                 # list + detail (execution graph + side panel)
      entities/             # lookup + entity detail
    components/
      graph/                # DagreLayout adapter + XYFlow viewer wrapper
      panel/                # detail side panel shell + sections
      display/              # renderer for display schema types
                            #   (Text, Currency, DateTime, Status, Link,
                            #    Table, Json …) — pure config-driven
      table/                # server-side table wrappers (TanStack Table)
      combobox/             # async entity selector
    styles/

tests/
  test_ui_contract.py       # contract service behavior tests
  test_display_schema.py    # display validation positive/negative tests
  test_ui_api.py            # HTTP endpoint tests

docs/
  ui.md                     # operator console usage + no-auth posture
```

Key structural rules:

- `src/keelflow-ui` never imports from Python internals; it consumes only the
  JSON API. Conversely the Python contract layer has zero React/UI knowledge.
- Graph model (nodes/edges/kinds/status) is defined in `contract/graph.py`;
  XYFlow conversion happens in the UI. This is what keeps the contract
  UI-independent and lets custom UIs use any renderer.
- Display schema validation lives in the compiler layer and fails at load
  time, consistent with existing definition validation.
- Old `admin/` server stays untouched in V1 (it serves a different, rougher
  purpose); `serve --ui` is a separate command. Consolidation decision
  deferred.

## Approach — task graph

Ordered; later tasks depend on earlier contracts but can overlap once
interfaces exist.

### T1 — Contract service foundation (Python)

Goal: `UiContractService` in `src/keelflow/contract/` exposing read methods
backed by `MonitoringService`/storage/registry:

- `list_definitions(kind)` / `get_definition(name)` — workflows + state
  machines from the registry, with normalized structure;
- `get_definition_graph(name)` — GraphModel DTO (nodes/edges/kind/meta,
  no XYFlow types);
- `list_runs(filter)` — cursor pagination, filters: workflow, status,
  time range, search by id;
- `get_run_detail(run_id)` — run + step states + per-step graph overlay data;
- `list_jobs(filter)` reuse existing monitoring where sufficient (V1 may
  expose read-only job list inside run detail only — decide during task).

Acceptance: pytest coverage for filtering/pagination semantics over real
Postgres test schema; GraphModel for a parallel fan-out/fan-in workflow and a
cyclic state machine serializes deterministically.

### T2 — HTTP adapter + CLI (Python)

Goal: `keelflow serve --ui --registry pkg:build_registry [--dsn] [--port]`
serving JSON endpoints under `/api/*` mirroring T1 methods, plus static file
serving for the built UI. JSON serialization of DTOs, cursor pagination over
query params, error shape `{error: {code, message}}`.

Acceptance: httpx-based tests on the real server object; `keelflow serve --ui
--help` documents the no-auth localhost posture.

### T3 — Frontend foundation

Goal: `src/keelflow-ui` Vite+React+TS+Tailwind scaffold, typed API client
generated/aligned with contract DTOs, TanStack Query wiring, base layout
(shell nav: Definitions / Runs / Entities), server-side table helper
(pagination+sort+filter state in URL query), async combobox primitive.

Acceptance: `pnpm dev` runs against the Python server; lint+typecheck pass;
one trivially real screen renders data end-to-end.

### T4 — Runs list + workflow run detail (vertical slice)

Goal: the core operator loop end-to-end:

- runs table with server-side filters (workflow, status, time range, id
  search), cursor pagination, sort;
- run detail: XYFlow diagram in viewer mode, Dagre layout from GraphModel,
  step status overlay (color/badge per engine status enum, incl. blocked for
  human/wait), click node → side panel with shell sections + JSON fallback
  content + actions;
- `resume_step`/`resume_run` action wiring where backend supports it.

Acceptance: against seeded demo data (invoice_flow or a test fixture app),
operator can find a failed run, see exactly which step failed on the graph,
read its error, and resume it — verified in an end-to-end check or scripted
browser pass.

### T5 — Definitions screens

Goal: definitions list (workflows + state machines, kind filter, search) and
definition detail with read-only DAG/state graph, guard labels on edges,
step/state metadata.

Acceptance: fan-out/fan-in workflow renders as a readable layered graph;
cyclic state machine (with `repost` cycle) renders without error.

### T6 — Entities screens

Goal: entity lookup — async combobox querying `/api/entities/search` by
type+id — and entity detail: current state highlighted on the state-machine
graph, allowed actions, transition/audit history (paginated), links to
related runs.

Acceptance: lookup does not enumerate the entity table unbounded; history is
paginated; run links navigate to T4 detail.

### T7 — Display schema + config-driven step content

Goal: `spec/08-display-config.md` closed type system (initial set: text,
number, currency, datetime, duration, boolean, status, badge, link, list,
table, json — exact list fixed in the task); compiler validation with
machine-actionable errors; `display/` YAML loading alongside definitions;
React display renderer mapping types → components; resolution order
step-type config → fallback JSON.

Acceptance: an AI-sized example config for a demo step type validates and
renders formatted fields; invalid config fails at load with precise
file/line/key diagnostics (positive + negative tests).

### T8 — Docs + polish

Goal: `docs/ui.md` operator guide, README feature-matrix updates, decision
record `docs/decisions/` capturing the five principles above, spec updates.
Deferred-items list made explicit (embeddable package, component library,
auth, ELK upgrade path, custom renderer escape hatch).

## Risks and recovery

- **Dagre layout quality unproven on real flows.** Mitigation: T4 includes a
  layout-quality review on fan-out/fan-in and cyclic graphs; escape hatch is
  ELK behind the same normalized graph model — no contract change. Cost of
  switching: UI-side adapter only.
- **Graph payload size for very large DAGs.** V1 accepts definition-sized
  graphs (tens–hundreds of nodes). Beyond that, progressive disclosure is a
  documented non-goal; measure before designing grouping.
- **Entity lookup needs cross-table query support that may not exist.**
  `keelflow_entity_state` is engine-owned and keyed by entity type+id, so
  search is feasible in-contract; if a use case needs domain-table joins,
  that stays host-app responsibility — surfaced as a documented contract
  limit, not silently worked around.
- **Auth absence.** Same posture as existing admin (localhost/no-auth) is
  accepted for V1 dev-console usage; production exposure without auth is a
  documented non-goal and must be stated in `docs/ui.md`.
- **Two admin UIs coexisting.** Deliberate in V1; consolidation is a separate
  future decision.

Rollback: everything is additive — new `contract/`, `ui/`, `keelflow-ui`,
spec, docs. No existing engine behavior changes except compiler loading an
optional new directory. Revert by removing the additions.

## Progress

- [x] T1 contract service foundation — `src/keelflow/contract/`
  (service/models/graph/display), `ops_runs_filtered` +
  `ops_entity_search` storage, Registry enumeration protocol;
  16 contract tests
- [x] T2 HTTP adapter + CLI — `src/keelflow/ui/` stdlib server,
  `keelflow serve [--ui]` with --definitions-dir/--actor/--kernel;
  8 HTTP tests incl. error shapes + SPA fallback + containment
- [x] T3 frontend foundation — `src/keelflow-ui` scaffold, typed client,
  shell, SeriesView renderer (full spec/09 vocabulary), GraphView
  (dagre, structure-memoized), EntityCombobox; typecheck+build pass
- [x] T4 runs list + run detail vertical slice — server-side filtered
  table, graph overlay + side panel, resume run/step actions wired
  through POST endpoints; E2E proof test (find failed run → resume →
  recovery) passes
- [x] T5 definitions screens — list + detail with read-only graphs
  (delivered with T3/T4 batch)
- [x] T6 entities screens — lookup combobox, detail with SM graph +
  current-state highlight, paginated audit history (load-more),
  linked workflow runs
- [x] T7 display schema + renderer — `compiler/display_schema.py` closed
  validation (23 positive/negative tests), spec/09 amended with
  badge+tones per-value enum coloring, invoice_flow example configs
- [x] T8 docs + decision record — `docs/ui.md`,
  `docs/decisions/0005-operator-console-contract-first.md`

## Decisions

- 2026-11-30: Contract-first; React UI is reference client; display via
  closed YAML schema (AI-generatable); diagram viewer not editor
  (XYFlow+Dagre); standalone `serve --ui` V1; no-auth localhost posture.
- 2026-11-30: Old `admin/` server untouched in V1; consolidation deferred.

## Validation

- Focused proof: pytest for contract pagination/filter semantics, graph model
  determinism, display validation positive/negative cases.
- Integration proof: httpx tests against the real server object for every
  endpoint.
- End-to-end proof: scripted pass against seeded example app — find failed
  run → inspect step on graph → resume → observe status change; entity lookup
  → view state and history.
- Repository-required checks: pytest, ruff, mypy per repo conventions;
  pnpm typecheck/lint/build for the UI.
