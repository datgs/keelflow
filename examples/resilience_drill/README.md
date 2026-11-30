# resilience_drill — a fire drill for your job system

Stop the workers. Kill the database. Bring them back — and watch
every job survive and resume.

This example answers the question every operator eventually asks:
**what actually happens when things die?** Not in a diagram — live,
against a real database, with a consistency oracle at the end that
proves the business table is exactly correct.

## What it drills

| Act | Failure injected | What must happen |
|---|---|---|
| Worker blackout | The entire worker fleet stops for seconds, mid-flight | Work waits visibly as backlog, then resumes by itself when workers return — no restart of jobs, no human action |
| Database outage (`--docker`) | `docker stop` the Postgres container for 10s while work is in flight | Every supervised loop drops its dead session and reconnects; kernel queues recover; the batch completes |
| Zombie job | A job wedged in `running` whose kernel-side dispatch is dead beyond retry — the failure kernel recovery **cannot** fix | The engine's rescue sweep returns it to pending and re-dispatches; the job completes |

## Run it

```bash
# create a disposable drill database once
createdb -h localhost -p 5544 -U postgres keelflow_drill

# core drill (blackout + zombie rescue) — about 30 seconds
uv run python -m resilience_drill.drill

# full drill — adds a real database outage via docker stop/start
uv run python -m resilience_drill.drill --docker
```

(From the repository root with the workspace synced. `KEELFLOW_DEMO_DSN`
overrides the database; the name must contain `drill` or `test` — the
demo truncates tables and refuses anything else.)

## What you should see

```
[2] WORKER BLACKOUT — stopping the entire fleet for 8s while jobs are in flight
    while dark: {'pending': 7, 'done': 5, ...}     ← the backlog waits, visible
[3] workers return — processing must resume by itself
[5] ZOMBIE — a running job whose dispatch is dead ...
    engine row running for 20min, kernel dispatch gone —
    invisible to stuck-job queries, unfixable by kernel recovery
zombie job … rescued to pending after 600s without progress — re-dispatched
[6] final consistency oracle
  oracle: items=13 rows=13 jobs done=13 live machine jobs=0
  ORACLE: CONSISTENT — nothing lost
```

The oracle is the point: `items enqueued == rows written == jobs done`,
with zero machine jobs left stuck. If chaos cost the system anything,
those counts diverge.

## Why the zombie matters

The zombie is the subtlest production failure: the engine row looks
*healthy* (`running`, recently claimed) while its kernel-side dispatch
died permanently — crashed past its retry budget during an outage, or
operationally lost. Kernel recovery has nothing left to retry.
Stuck-job queries look for old pending rows and miss it. Before the
rescue sweep existed, this job wedged forever while looking fine —
the exact "silent loss" the framework refuses to tolerate.

The rescue sweep (`reconcile_dormant`, running inside every worker)
covers it: any machine job untouched past `KEELFLOW_RESCUE_AFTER_SECONDS`
(default 600s) returns to pending with a re-dispatch. Cancellation is
honored (cancel-requested zombies settle cancelled), deliberate future
delays are preserved, and the rescue push is deduplicated — repeated
sweeps never multiply work. At-least-once semantics apply: handlers
must stay idempotent, exactly as the reliability contract requires.

## Verified at scale

This drill is the distilled version. The full chaos laboratory —
90 minutes, 8 workers, 7 overlapping blackouts, 6 full database
outages, continuous backend termination — lives in
`.spikes/stress_demo/stress.py` and produced the evidence in
`docs/reliability.md`: 68,481 jobs completed with 1:1:1 business
consistency and zero machine zombies.

## Files

- `src/resilience_drill/drill.py` — the drill, readable top to bottom
- `tests/test_drill.py` — fast suite variant (blackout + zombie rescue)
