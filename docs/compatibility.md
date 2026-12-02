# Compatibility matrix

What keelflow supports, what CI proves, and what is untested. The
distinction matters: **supported** means we accept bug reports against
the combination and CI (or recorded evidence) covers it; **expected**
means nothing in the implementation depends on a newer version but no
automated proof exists — first adopter on that combination is the
tester, so report what you find.

## Python

| Version | Status | Evidence |
|---|---|---|
| 3.11 | supported | `requires-python >= 3.11`; CI matrix |
| 3.12 | supported | primary development version; CI matrix |
| 3.13 | expected | no version-specific dependencies; CI matrix |
| ≤3.10 | unsupported | `requires-python >= 3.11` — pip will refuse to install |

## PostgreSQL

| Version | Status | Evidence |
|---|---|---|
| 16 | supported | CI service image; all recorded test runs |
| 17 | expected | no feature dependency beyond what 14 provides; CI matrix |
| 14–15 | expected | schema uses only SKIP LOCKED, LISTEN/NOTIFY, JSONB, UPSERT — all available since 9.x–10 |
| 10–13 | plausible, untested | same feature floor; not in CI |
| ≤9.x | unsupported | psycopg 3 does not support PostgreSQL below 10 |

The native kernel's claim loop depends on `FOR UPDATE SKIP LOCKED`
(correct concurrency) and benefits from LISTEN/NOTIFY (latency only —
polling fallback exists). There is no managed-service-specific
dependency: RDS, Cloud SQL, Azure Flexible, and self-hosted are all
fine as long as `LISTEN` is not blocked (it is not, on the major
managed offerings).

## Dispatch backends

| Backend | Status | Notes |
|---|---|---|
| **NativeKernel** | recommended | the engine default; strongest claim fencing and attempt accounting; what the examples use |
| ChancyKernel | supported, opt-in | accepted gaps: pre-dispatch fencing and bounded-attempt accounting for crashes before engine dispatch — see docs/guide.md §16; kernel table prefix must not be `keelflow_` |
| SQLiteKernel | proof only | portability proof; **not a production backend** |

## Drivers and key dependencies

| Dependency | Floor | Notes |
|---|---|---|
| psycopg 3 (binary) | ≥3.3 | async connection pool not required — engine manages its own connections |
| pydantic | ≥2.14 | v2 only; v1 is unsupported |
| chancy | ≥0.26 | only needed when opting into ChancyKernel |
| FastAPI | any recent | **not a keelflow dependency** — app-side choice (examples pin their own) |

## Deployment topology

- One database may host **multiple independent applications** — engine
  tables are shared, application business tables are not. Use distinct
  entity types / job type names; there is no enforced namespacing
  beyond the engine table prefix.
- The same database may host **multiple kernel deployments** (chancy)
  via distinct prefixes — test/QA/prod sharing is possible but not
  recommended; the prefix exists for isolation within infrastructure
  constraints, not as multi-tenancy.
- Workers scale horizontally; the claim loop is the concurrency
  control. No leader election exists or is needed.

## What CI actually proves

See `.github/workflows/ci.yml`. If a combination you care about is
missing from the matrix, the honest answer is *untested* — adding it
is a small PR.
