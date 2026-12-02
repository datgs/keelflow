# Demo 4 — Employee helpdesk (RAG)

A deliberately "unreliable LLM" wrapped in durable keelflow workflows.
Domain: an **employee helpdesk** answering questions over 16 synthetic
knowledge-base articles (password reset, annual leave, expenses, VPN…) —
chosen so a reader can tell a correct answer from a wrong one without
domain knowledge.

## Workflows

Two independent pipelines:

```mermaid
flowchart TD
    subgraph rag.index@v1
        split --> embed[[embed · bulk]] --> mark_docs
    end
```

`split` chunks each pending doc (~60 words) → `embed` computes a
deterministic hash embedding via **bulk chunked processing**
(`atomic='row'`, so a failing chunk row lands in the error queue without
blocking siblings) → `mark_docs` flips docs to `indexed`.

```mermaid
flowchart TD
    subgraph rag.answer@v1
        retrieve --> generate --> score
        score -->|confidence >= 0.55| publish
        score -->|confidence < 0.55| review[[review · human]]
        review --> review_done
    end
```

`retrieve` finds the top-3 chunks by cosine over the hash embeddings →
`generate` calls the fake LLM (`timeout_seconds=10`,
`RetryPolicy(4, backoff base_seconds=2)`) → `score` gates on confidence →
either auto-`publish`, or `human.review` (assignee `role:reviewer`,
`due_in_seconds=300`) → `review_done` records the approved answer.

**No reinforcement loop.** Human review is an approval gate, not a
training loop: completing it updates only that question's row — it does
not touch embeddings, model weights, prompts, or the knowledge base.
Retrieval is deterministic bag-of-words hashing + cosine in Python
("toy ANN") — **no pgvector, no API keys, no real model**.

## Chaos knobs (the demo story)

Toggle on the home page to simulate an unreliable model/vendor:

| knob | what it does | what you see |
|---|---|---|
| `flaky_llm` | generate 503s ~half the time | engine-scheduled retry (`run_at +2s`) until success |
| `slow_llm` | generate sleeps 30s | `timeout_seconds=10` kills it → retries → **DLQ** |
| `flaky_embed` | ~1 in 4 embed rows 429s | row-level error queue inside the bulk pass |
| `weak_retrieval` | zero retrieved chunks | low confidence → **human review gate** |

Fix the root cause (turn the knob off), then **replay** the DLQ entry
from `/dlq` — `MonitoringService.dlq_replay` re-enqueues the payload as
a fresh job.

## Run

```bash
export KEELFLOW_DSN=postgresql://postgres:postgres@localhost:5544/keelflow

# seed 16 synthetic helpdesk docs
uv run --package keelflow-demo-rag python -m rag_demo.seed

# worker (machine steps; human.review is UI-side)
uv run --package keelflow-demo-rag python -m rag_demo.worker

# UI — http://127.0.0.1:8003/?as=u-ops
uv run --package keelflow-demo-rag uvicorn rag_demo.app:app --port 8003
```

**Reset the fixture** (clears demo-owned docs/chunks/questions/settings —
use after switching demo content; plain `seed` appends and keeps history):

```bash
uv run --package keelflow-demo-rag python -m rag_demo.seed --reset
```


## Operator console

The business UI above is the **business-persona** surface. The
**operator** surface is the standalone console (`keelflow serve`):
definition graphs, run DAGs with live status overlay, display-config
rendered step content, and resume/replay actions.

```bash
# one-time: seeds four operator-interesting runs on top of the base
# seed — takes ~60s (the slow_llm failure phase dominates); uses its
# own temporary in-process worker, so no other worker may be running
uv run --package keelflow-demo-rag python -m rag_demo.seed_console

# terminal: the console (same DB, same kernel as the worker)
keelflow serve \
  --registry rag_demo.registry:build_registry \
  --definitions-dir examples/rag_demo/definitions \
  --dsn "$KEELFLOW_DSN" \
  --kernel chancy --prefix keelflow_kernel_rag_ \
  --port 8420
```

→ http://localhost:8420 — no auth, localhost/ops-network only.
The demo UI header links here as **console ↗**.

What the console seed gives you to operate on:

| run | state | what to try in the console |
|---|---|---|
| `rag.index@v1` | done — 16 docs split, chunks bulk-embedded | the embed step series shows fan-in counters (rows embedded/failed) through display config |
| `rag.answer@v1` (password) | done — auto-published | the retrieve step renders chunks as a config-driven **table** (cosine score with 3 decimals) |
| `rag.answer@v1` (annual leave) | parked at `human.review` | find the waiting human step on the run graph — complete it from the demo inbox, watch the run finish |
| `rag.answer@v1` (payday) | **failed** — slow_llm timeouts exhausted | the canonical loop below |

**The canonical operator loop** (failed payday run):

1. Runs → the failed run. The `generate` node is red; the job burned
   4 timeout attempts (`timeout_seconds=10` vs the 30s sleep) and a
   DLQ entry exists.
2. `seed_console` already turned the `slow_llm` knob OFF — the root
   cause is fixed.
3. Replay the DLQ entry (demo UI `/dlq`, or the console) → the
   generate job re-runs, succeeds in milliseconds, and the DAG
   re-lights through score → publish.

Display config lives in `definitions/display/` — edit it and restart
`serve` to see validation errors (they fail boot, machine-actionable)
or rendering changes.

## Actors (`?as=`)

| id | role | can | workflow step |
|---|---|---|---|
| `u-ask` | requester | ask questions | — |
| `u-ops` | requester + reviewer | ask, index, review, dlq replay | `review` |
| `u-mgr` | all | everything | any human step |

## The 60-second demo

1. `/docs` → **index pending docs** → watch `rag.index` split → bulk
   embed chunks → docs flip to `indexed`.
2. `/` → ask *"How do I reset my password?"* → retrieve hits the
   `Password reset` article → answer auto-publishes (confidence ≥ 0.55).
3. Turn on **flaky_llm**, ask again → generate job shows attempts
   climbing with `run_at` pushed forward (engine backoff) → done.
4. Turn on **slow_llm**, ask again → timeout kills the handler after
   10s → retries exhaust → job lands in `/dlq` → turn the knob off →
   **replay**.
5. Turn on **weak_retrieval**, ask anything → confidence 0.2 →
   `human.review` task appears in `/inbox` (role:reviewer, due_at set)
   → claim + approve (optionally editing the draft) → `review_done`
   marks the question `reviewed` with your name.

Everything is deterministic and local — no API keys, no vector DB, no
real model. Synthetic docs only.
