# 0005 — Operator console is contract-first, UI-independent

Status: accepted (2026-12-02). Implementation: `docs/plans/active/flow-ui.md`.

## Decision

The durable boundary of the operator console is a Python contract layer
(`src/keelflow/contract/`) plus the metadata-series and display-config
specs (`spec/08`, `spec/09`) — not the React application. The React
client (`src/keelflow-ui/`) is a reference implementation; host
applications may consume the same contract from their own UIs.

Pinned principles:

1. No UI reads `keelflow_*` tables directly; everything flows through
   the contract service, which itself uses engine services and storage.
2. Display rendering is config-driven from closed-schema YAML
   (AI-authorable), merged exactly once, server-side. Clients render
   series by type and never re-merge.
3. Diagrams are read-only viewers (XYFlow + dagre), never editors;
   layout is computed per structure identity — state overlays never
   re-layout.
4. Large data is a design constraint: server-side filtering/sorting/
   keyset pagination everywhere; entity lookup is bounded async search.
5. Standalone deployment with a documented no-auth posture; production
   exposure without authentication is a non-goal.

## Consequences

- Series merging lives in one place (`contract/display.py`); forking
  it into clients is a contract violation.
- Display config is presentation, never execution semantics — it is
  outside the definition drift hash (spec/03) by design.
- The legacy `admin/` server coexists; consolidation is deferred.
