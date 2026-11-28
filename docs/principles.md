# Framework principles inventory

This page is an index for reviewing the principles already stated in the
repository. It does not create new product policy or override its cited
sources. If sources conflict, the conflict remains open until the repository
owner resolves it.

The language-agnostic contract is in `../spec/`, whose overview currently says
`draft v0.1`. Runtime behavior is established by the implementation and
behavior-level evidence; reliability and security limits are recorded in the
operational docs below. A shared interface does not imply equal backend
capabilities or guarantees.

| Principle | Current source | Scope and qualification |
|---|---|---|
| Transactional intent | [`spec/00-overview.md`](../spec/00-overview.md#core-invariants), [`spec/02-job-lifecycle.md`](../spec/02-job-lifecycle.md#enqueue-in-caller-tx) | Caller transaction owns durable intent; rollback must leave no phantom job/event. The spec overview identifies this as its most important property. |
| Caller-owned transaction handle | [`spec/00-overview.md`](../spec/00-overview.md#core-invariants) | APIs accepting a transaction/session use that handle; engine-owned connections are reserved for already-committed work. |
| One relational database for atomic UoW | [`spec/00-overview.md`](../spec/00-overview.md), [`docs/reliability.md`](reliability.md#what-is-not-guaranteed) | The UoW is one backend transaction. Cross-database atomicity is not promised. |
| Strict lifecycle state | [`spec/00-overview.md`](../spec/00-overview.md#core-invariants), [`spec/01-schema.md`](../spec/01-schema.md#status-enums-normative), [`spec/02-job-lifecycle.md`](../spec/02-job-lifecycle.md) | Engine states are controlled enums; business state belongs in payload/result. Backend claim and retry mechanics can differ. |
| Kernel boundary, not backend parity | [`spec/00-overview.md`](../spec/00-overview.md#core-invariants), [`docs/reliability.md`](reliability.md#backend-operation), [`docs/decisions/0001-kernel-chancy.md`](decisions/0001-kernel-chancy.md#status) | Backends implement the dispatch boundary, but Chancy's accepted pre-dispatch fencing and attempt-accounting gaps are not Native-equivalent guarantees. SQLite is local/proof-only. |
| Actor context is explicit | [`spec/00-overview.md`](../spec/00-overview.md#core-invariants), [`spec/06-context.md`](../spec/06-context.md) | Mutating work carries caller-resolved context; permissions are snapshotted at enqueue. `tenant_id` is not an isolation boundary. |
| At-least-once execution; transactional handler effects | [`docs/reliability.md`](reliability.md#guarantee-matrix), [`spec/03-workflow.md`](../spec/03-workflow.md#dispatch-transaction) | Handler database writes in the dispatch UoW roll back with the job outcome. Redelivery can rerun handlers; effects outside the UoW can repeat and require application idempotency/reconciliation. |
| Workflow intent and progress are separate from business truth | [`spec/03-workflow.md`](../spec/03-workflow.md#runtime-semantics), [`spec/02-job-lifecycle.md`](../spec/02-job-lifecycle.md#dispatch-worker-new-tx), [`docs/reliability.md`](reliability.md#what-is-not-guaranteed) | Workflow state and progress are engine records; progress is observational and does not prove committed business work. |
| Security and data policy are application-owned | [`docs/security.md`](security.md), [`spec/06-context.md`](../spec/06-context.md) | Keelflow is a library, not a control plane. The host supplies authentication, authorization, and tenant isolation; shared tables do not isolate tenants. |
| Unsupported capabilities must not be assumed | [`docs/reliability.md`](reliability.md#unsupported--experimental-surface), [`src/keelflow/engine/native_kernel.py`](../src/keelflow/engine/native_kernel.py) | Capability availability is backend-specific; documented unsupported behavior is not a shared guarantee. Requests that the public API accepts need a separate code-and-test audit to verify they fail clearly rather than being ignored. |
| No silent loss | [`docs/decisions/0002-publish-time-fanout.md`](decisions/0002-publish-time-fanout.md), [`docs/decisions/0004-cross-db-protection-key.md`](decisions/0004-cross-db-protection-key.md) | If loss or failure can happen, it must be visible in a queryable, countable place (DLQ, stalled rows, dormant-run metrics, outbox lag), even when no human action is required. Implemented for fan-out, protection keys, and the relay. |
| Event reactions are jobs, not callbacks | [`docs/decisions/0002-publish-time-fanout.md`](decisions/0002-publish-time-fanout.md) | Subscriber reactions become real jobs with independent retry/DLQ, fan out at publish time inside the publishing transaction; subscriber mapping is declared statically. Implemented (decision 0002): `keelflow.engine.events` fans out at publish time; the callback dispatcher no longer exists. |
| Atomicity is displaced, not weakened, across database boundaries | [`docs/decisions/0003-framework-owned-relay.md`](decisions/0003-framework-owned-relay.md), [`docs/decisions/0004-cross-db-protection-key.md`](decisions/0004-cross-db-protection-key.md) | Where the application cannot share a transaction with Keelflow, two-step mechanisms (application outbox + relay, or job-first + protection key) preserve the transactional-enqueue principle: nothing can be silently missing, and every residual failure mode is detectable. Implemented: the framework relay (decision 0003) with durable idempotency, and protection-key validation (decision 0004) with dormant/stalled lifecycle. |
| Validation failures are never confused with infrastructure errors | [`docs/decisions/0004-cross-db-protection-key.md`](decisions/0004-cross-db-protection-key.md) | A validation hook's negative answer (key absent) and its error (hook unreachable) are different outcome kinds; errors never settle anything terminal and never consume grace windows. Implemented in dispatch-time validation and the reconciliation sweep. |
| Keelflow store of record is PostgreSQL; kernels and application databases are free | [`docs/decisions/0001-kernel-chancy.md`](decisions/0001-kernel-chancy.md), [`docs/use-cases.md`](use-cases.md) | Job rows and workflow state live in PostgreSQL; the kernel is only a wake-up transport (native, Chancy, SQLite). Application-side databases may be any technology; integration paths (relay, protection key) absorb the boundary. |

## Review flags

These are documentation/authority questions, not new rules:

- The spec overview is labeled draft even though the repository map calls the
  spec a contract. Decide whether the spec is an accepted normative authority
  before treating every `MUST` there as a release policy.
- ~~`README.md` uses the phrase “Exactly-once effects”~~ — resolved
  2026-11-29: the principle now reads “Transactional effects, at-least-once
  execution” and points external effects at provider idempotency/reconciliation,
  matching `docs/reliability.md`.
- The spec's kernel-agnostic statement must be read together with the accepted
  backend-specific reliability limits; the interface alone does not establish
  conformance or guarantee parity.
- Capability handling traced 2026-11-29: kernel `priority` and rate
  `limits` are Chancy-only and Native/SQLite now raise on push instead of
  silently ignoring them (contract test proves the rejection);  `ConcurrencySpec.max_workers` is rejected at registration. Remaining
  capability gaps are declared as documented limitations in the kernel
  docs, not silently accepted behavior.
