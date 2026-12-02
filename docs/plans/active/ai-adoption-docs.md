# Execution Plan: AI-first adopter documentation

Date: 2026-12-02

## Status

Proposed — plan updated from the user's request; awaiting approval before
implementation. The delivery mode is selected; the acceptance exercise will use
a generic task rather than selecting one of the user's illustrative project
candidates.

## Outcome

An AI agent adopting Keelflow in a separate application can map an application
use case to a supported Keelflow pattern, API, and valid configuration; then
implement and run one workflow and recover from a representative failure
without scanning the full repository or inventing unsupported settings. The
documentation must serve both people and agents, remain aligned with executable
behavior, and make the cost of adoption observable.

The candidate workflows (Data Scraping, Social Media Content Approval and
Auto-Seed, Financial Analysis and Support) are illustrative examples only. No
candidate selection is needed for this documentation work; validate the guide
with a small synthetic adopter task first.

## Context and evidence

Verified repository facts:

- `README.md` has a short `examples/order_flow.py` quickstart and links to the
  longer `docs/guide.md`; the guide has 18 numbered sections covering setup,
  jobs, workflows, state machines, YAML, ops, testing, and production checks.
- `docs/README.md` is a contributor/repository map. It points readers to
  `docs/guide.md`, `spec/`, examples, decisions, and reliability material, but
  does not route adoption tasks to a minimal reading set.
- `docs/use-cases.md` explicitly says it is a reader guide, not a product
  contract. `docs/traceability.md` is a navigation matrix and defers authority
  to its linked sources. These are useful discovery surfaces, not substitutes
  for adopter instructions.
- `spec/00`–`spec/09` are focused contracts. The YAML compiler and display
  config validator already provide executable validation for parts of the
  definition surface.
- No `llms.txt`, `llms-full.txt`, or standalone JSON/YAML schema artifacts were
  found in the repository scan. This is a local scan result, not a claim about
  external documentation hosting.
- `pyproject.toml` declares version `0.1.0a3` and `README.md` as package readme.
  The active internal-readiness plan says public-beta packaging, compatibility
  matrix, API/deprecation policy, and API reference are a later gate; it is
  still active. Do not imply that this documentation plan authorizes a beta
  release.
- The latest demo-console integration exposed why evidence matters: invented
  display keys silently rendered nothing, JSONB invalidated insertion-order
  assumptions, and a console run revealed a seed bug. Adoption docs must point
  to real shapes and executable proof, not just plausible examples.

## Scope

In scope:

- A progressive-disclosure path for an AI adopter: task router, canonical
  runnable quickstart, focused reference links, concept-to-example mapping,
  and recovery/troubleshooting entry points.
- A use-case-to-design/configuration guide that maps application needs to
  supported Keelflow capabilities, SDK/API entry points, required configuration
  shape, a matching example, and explicit trade-offs/unsupported cases. It must
  tell agents how to choose, not merely list features.
- Identify which machine-readable schemas can be generated from the existing
  validators/compiler without creating a second source of truth.
- A docs validation method and a fresh-agent adoption exercise that records
  retrieval/tool-call cost and behavior-level success.
- A repository source of truth plus a compact adopter entry/reference surface
  included in the installed package. No hosted docs platform in this scope.

Out of scope:

- Publishing a beta or changing package version/release policy.
- Implementing a workflow for any of the named candidate applications.
- Rewriting the engine spec, changing runtime behavior, or adding new product
  capabilities merely to make documentation easier.
- Building a hosted documentation platform unless distribution research proves
  it is required and the user approves that scope.
- Guaranteeing that an AI uses a fixed number of requests/tokens before a
  baseline is measured.

## Proposed approach

Use one canonical source for each contract, with a small generated or curated
entry surface that routes to it. Do not copy all specs into a new AI-only
corpus. Start with an adopter task map, then create only the missing short
surfaces. Keep validator/compiler errors and runnable examples as executable
truth; cross-link them from docs rather than restating every rule.

Proposed layers:

1. **Entry/router:** task → minimum authoritative documents and sections;
   include explicit "do not read unless" guidance for deep internals.
2. **Canonical quickstart:** install/setup → define a job and workflow → run
   worker → inspect/operate through the console; every command must be
   executable in the documented environment.
3. **Focused reference:** stable section anchors and links to existing guide,
   specs, CLI help, reliability, and security contracts. Add schemas only when
   they can be generated from or tested against the actual validators.
4. **Use-case decision guide:** application need → supported pattern/capability
   → API/SDK entry point → valid config or schema → best example → trade-offs
   and unsupported cases. For example: single transactional background action
   maps to a job; dependent/branched durable steps to a workflow; human decision
   to a `human.*` step plus app-owned inbox/permissions; asynchronous provider
   callback to a `wait.*` step plus app-owned authentication/correlation. Only
   include mappings supported by current contracts and proof.
5. **Example map:** capability/use-case → one best example → what it proves and
   what it does not prove. Reuse `docs/traceability.md` where accurate.
6. **Recovery path:** common workflow failure, wait, human task, definition
   drift, and backend questions route to existing recovery authority.
7. **Adoption test:** a fresh agent receives only the entry surface and a
   representative external-app task; record files read, tool/agent requests,
   unsupported assumptions, runnable outcome, and remaining friction. Compare
   against an explicit baseline before claiming reduced effort.

Names such as `llms.txt` are candidates, not a decision. The format and path
must fit both repository discovery and package inclusion. Hosted docs are not
required for the selected repo-plus-package mode.

## Risks and recovery

- **Wrong delivery surface (medium):** the repository is canonical, while the
  installed package must include the compact adopter entry point. Verify wheel
  contents during implementation; hosted docs add maintenance and publishing
  requirements and are not needed for the selected repo-plus-package scope.
- **Duplicate authority (high):** hand-maintained schemas or a second AI guide
  can drift from compiler behavior. Generate artifacts or test them against
  the validator; otherwise link to the canonical contract.
- **Invented mappings/config (high):** an AI may infer a plausible option or
  combine features in an unsupported way. Every recommended mapping must cite
  the authoritative SDK/spec/config contract and a passing example/test where
  applicable. Explicitly mark unsupported combinations; do not present
  illustrative config as valid unless the compiler accepts it.
- **False quickstart confidence (medium):** copy/paste commands may pass only in
  the monorepo. Test from the selected adopter environment and state external
  prerequisites explicitly.
- **Unmeasured token savings (medium):** a short router can still cause extra
  requests if it is vague. Measure a baseline and the fresh-agent path; do not
  claim savings from document length alone.
- **Public-beta confusion (medium):** better docs do not establish release
  readiness. Keep release/versioning work in its separate approved plan.

Recovery: all documentation changes are additive and revertible. If the
fresh-agent exercise finds wrong or missing authority, update the route and
canonical owner rather than adding a parallel copy. Do not publish a release as
part of rollback or validation.

## Progress

- [x] Inspect current documentation map, README quickstart, guide, specs,
      examples traceability, package metadata, and active internal-readiness
      plan.
- [x] Record current facts and separate them from proposals.
- [x] Resolve the documentation delivery mode: repository source of truth
      plus a compact adopter surface shipped in the installed package; no
      hosted docs requirement.
- [x] Keep the user's named projects as illustrative candidates, not a
      required selection. Use a generic, synthetic adopter task for the
      fresh-agent exercise so no real project, data, or product policy is
      assumed.
- [x] Define the generic adopter journey and acceptance task using current
      supported API/CLI behavior; include a use-case-to-pattern/configuration
      choice and require evidence that the agent did not invent unsupported
      settings.
- [x] Build the smallest router and canonical runnable quickstart for that
      journey; verify the chosen package build includes the intended files.
- [x] Add focused references, use-case decision guide, concept-to-example map,
      and only validator-backed machine-readable schemas that remove measurable
      retrieval work.
- [x] Add native documentation checks and run a fresh-agent acceptance exercise;
      revise from observed friction.
- [ ] Review beta implications separately; this plan does not authorize release.

## Decisions

- 2026-12-02: Treat AI adoption docs as an adopter-facing layer, distinct from
  contributor guidance in `AGENTS.md` and from normative contracts in `spec/`.
  The contracts remain authoritative; the router reduces discovery cost.
- 2026-12-02: Include explicit use-case-to-capability/API/configuration mapping.
  The purpose is to help an agent select a supported design and valid settings,
  not to encourage it to synthesize plausible but unrecognized configuration.
  Each mapping must be grounded in existing contract and executable evidence.
- 2026-12-02: Use one canonical source per behavior. `llms.txt`, generated
  concatenations, and standalone schemas remain proposals until delivery mode
  and validator ownership are confirmed.
- 2026-12-02: The first acceptance exercise will use a generic synthetic
  adopter task. The named candidate projects were examples, and no project
  selection is required at this stage.
- 2026-12-02: Documentation delivery is repository + installed package. Keep
  the repository as canonical source; ship only the compact adopter surface
  needed by package-only consumers. Hosted publishing is not in scope.
- 2026-12-02: No release, package version, or public-beta decision is included.

## Open decisions

1. **What is the baseline for "fewer requests"?** During implementation,
   record a fresh-agent attempt with current docs: tool/request count, files and
   sections read, unsupported assumptions, and whether it completes the task.
   Use the same task and conditions after the documentation change; do not set an
   arbitrary numeric reduction target before observing this baseline.

## Validation

Planning-stage evidence:

- Repository documents and package metadata were inspected; no product code or
  documentation entry surfaces were changed during planning.
- `git diff --check` passed for this plan update.

Implementation acceptance (to finalize after the open decisions):

- The router points to existing, authoritative paths/sections and avoids
  duplicate behavioral rules.
- For the acceptance task, an agent maps the stated use case to an explicitly
  supported capability/API/configuration and explains why plausible
  alternatives do not fit; each recommendation cites its contract and example.
- Config snippets presented as valid pass the same compiler/validator used by
  the runtime; unsupported options/combinations are explicitly marked rather
  than guessed.
- The canonical repository quickstart succeeds from a clean adopter
  environment using the specified Python/Postgres support assumptions.
- A package build/install inspection proves the compact adopter surface is
  present and discoverable without a repository checkout.
- Machine-readable artifacts, if any, validate against the same runtime
  compiler/schema; otherwise this plan does not require them.
- A fresh agent can complete the selected representative workflow and inspect
  or diagnose a failure using the routed materials; record exact docs read,
  calls made, validation output, and unsupported guesses.
- Compare that evidence to the pre-change baseline. Report measured change;
  do not make a token/request reduction claim without it.
- Run focused docs checks and the repository-required validation selected by
  the implementation plan. Beta publishing is not part of this proof.


## Validation (implementation evidence, 2026-12-02)

Artifacts: `llms.txt`, `src/keelflow/adoption/{quickstart,decision-guide,
reference,recovery}.md`, `python -m keelflow.adoption` discovery, README
pointer, `tests/test_adoption_docs.py` (5 executable guards, passing).

Quickstart verified end-to-end against a scratch database this session —
not by reading, by running: workflow started, `extract` done, `review`
parked `waiting`, console API served the run, human completion advanced
the run to `done`. Writing it caught one invented import in the first
draft (`keelflow.sdk.registry` vs `keelflow.engine.registry`) — the
exact failure mode the layer exists to prevent, found because the docs
were executed rather than trusted.

Package inclusion verified: wheel contents inspected —
`keelflow/adoption/*.md` present.

Fresh-agent experiment (same synthetic design task, before vs after):

| Metric | Baseline (current docs) | After (llms.txt route) |
|---|---|---|
| Files read | 5 | 5 (llms + 4 adoption files) |
| Bytes read | ~80KB (near-complete guide.md + reliability + READMEs) | ~31KB purpose-built |
| Dead ends | 0 | 0 |
| Invented config | 0 (baseline design was largely accurate) | 0 |
| Design quality | good, but required engine-doc scale reading | equivalent or better: parallel `needs` fan-out and declared-vs-technical failure distinction applied with more precision |
| Open questions | 6, several needing engine internals | 7 but shifted: integration seams, exact signatures — boundary questions, not core-design blockers |

Honest reading: the baseline was already strong because guide.md is
good. The measured gain is (a) ~61% fewer bytes for equivalent design
output, (b) reading scoped to adopter material with zero engine
internals, (c) configuration rules (interpolation-only guards, human./
wait. prefixes, RetryPolicy fields) applied exactly rather than
inferred. The sample is one task/one agent per condition — directional
evidence, not a controlled experiment.

Post-experiment friction fixes applied per the live-plan rule:
escalation mechanism documented (`escalate_overdue` exists in engine),
`dlq_replay` import path pinned, parallel-branch failure semantics
added to recovery.md, `tx` handle precision note, run-level idempotency
explicitly listed as unsupported (roadmap item).

Deviations:
1. No standalone machine-readable schema artifacts added — the YAML
   compiler IS the schema; docs point at it. JSON schema generation
   remains a possible follow-up if fresh-agent friction justifies it.
2. The concept-to-example map is embedded in the decision guide table
   rather than a separate file — fewer files, same routing function.
3. Two open questions remain documented-but-unanswered by design:
   FastAPI actor/auth integration is application-owned (no framework
   seam to document); `output_schema` validation of human completion
   payloads is unclear in current behavior — needs a product decision,
   not documentation.
4. Acceptance used design-only tasks (no code implementation by the
   fresh agents) — full implementation acceptance is covered instead by
   the executed quickstart verification.
