# Operator console (`keelflow serve`)

The operator console is a standalone monitoring/intervention surface:
one Python process serving a JSON API plus a static React build, all
over the UI-independent contract layer (`src/keelflow/contract/`).

```bash
keelflow serve \
  --registry myapp.registry:build_registry \
  --dsn postgresql://... \
  [--kernel native|chancy] \
  [--definitions-dir myapp/definitions] \
  [--host 127.0.0.1] [--port 8420] [--actor console-operator]
```

Then open http://127.0.0.1:8420 — or consume `/api/*` from any client.

## Security posture: NO AUTH

There is no authentication and no authorization. Anyone who can reach
the port can read workflow structure, inputs, and outputs — and can
resume failed runs/steps. This is a dev/ops-network console:

- bind to loopback (the default) or a private network;
- if it must be exposed further, put it behind your own authenticating
  reverse proxy. `--actor` controls the actor id written into audit
  trails for actions — it is a deployment statement, not a login.

Production exposure without authentication is a documented non-goal.

## Screens

- **Definitions** — registered workflows and state machines with
  read-only structure graphs (DAG layering, state cycles).
- **Runs** — server-side filtered/paginated run list (workflow, status,
  id/entity search); run detail shows the definition DAG with per-step
  execution overlay, inputs/outputs rendered through display config,
  failure reasons, and resume actions where the engine allows them.
- **Entities** — async bounded lookup; entity detail shows the state
  machine with the current state highlighted, allowed actions, paginated
  audit history, and links into the runs the entity triggered.

## The API contract

The JSON API mirrors `UiContractService` one-to-one and is the durable
boundary — the React build is a reference client, nothing more:

```
GET  /api/definitions[?kind=workflow|state-machine]
GET  /api/definitions/{kind}/{name}
GET  /api/runs[?workflow&status&outcome&search&limit&cursor]
GET  /api/runs/{run_id}
POST /api/runs/{run_id}/resume
POST /api/runs/{run_id}/steps/{step_id}/resume
GET  /api/entities/search[?type&q&limit]
GET  /api/entities/{type}/{id}
GET  /api/entities/{type}/{id}/history[?after&limit]
```

Key properties for custom clients:

- cursors are opaque base64 tokens — pass them back verbatim, never
  parse them;
- errors are `{"error": {"code", "message"}}` — `400` bad params,
  `404` missing, `409` not-resumable state conflicts;
- detail content arrives as **merged metadata series** (spec/08):
  ordered, typed entries. Render them in order by `type` — never
  re-order, re-hide, or re-type. Display config (spec/09) is merged
  server-side exactly once;
- run detail carries `structure_source`: `as-run` (the definition
  snapshot — the truth), `current-fallback` (legacy run — warning
  badge warranted), or `unavailable` (structure gone — the graph
  degrades to execution truth only).

## Display config

Step input/output and entity metadata rendering is configurable per
type via YAML under `display/` in the definitions directory — see
`spec/09-display-config.md` for the closed schema. Validation happens
at server startup; an invalid config fails the boot with a
machine-actionable error rather than misrendering silently.

## Polling, not push

The reference client polls run detail every 5s. Push updates are a
documented non-goal for V1.
