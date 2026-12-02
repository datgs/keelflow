# keelflow spec — display config schema

Status: accepted design input. Validation implemented under
`src/keelflow/compiler/display_schema.py` — see
`docs/plans/active/flow-ui.md`.

Display config is YAML authored per job type or entity type, consumed by
the contract merge pipeline (`08-ui-state-format.md` §4). It exists so
that AI (or humans) can declare how data fields render WITHOUT touching
code. It is deliberately a closed, small, logic-free schema: no
expressions, no conditionals, no templates. Anything needing logic
belongs in the producer's data shape, not in presentation config.

## 1. File organization

- One YAML file per subject, under `display/` next to `workflows/` and
  `state_machines/` in a definitions directory.
- File name = subject name exactly: `display/inv.post_ledger@v1.yaml`
  configures the job type `inv.post_ledger@v1`; `display/invoice.yaml`
  configures the entity type `invoice`.
- `load_definitions(dir)` loads `display/` after definitions; unknown
  subjects (no such registered job type / no state machine owning that
  entity) fail at load time. A display config that drifts from its
  definition is a deployment error, not a runtime surprise.

## 2. Closed type vocabulary

Exact set for V1 — anything else is a validation error:

| type | renders | params (closed set) |
|---|---|---|
| `text` | plain string | — |
| `number` | localized number | `decimals` (int), `unit` (str) |
| `currency` | amount + currency code | `currency` (ISO-4217 str, required) |
| `datetime` | formatted timestamp | `format` (`iso`/`relative`/`date`/`time`, default `iso`) |
| `duration` | humanized seconds/ms | `unit` (`seconds`/`milliseconds`, default `seconds`) |
| `boolean` | yes/no badge | `labels` (`[true-label, false-label]`) |
| `status` | status pill w/ engine color map | — |
| `badge` | generic tinted label; the enum-rendering type | `tone` (fallback `neutral`/`info`/`success`/`warning`/`danger`), `tones` (map of value → tone for per-value coloring; unmatched values fall back to `tone`, then `neutral`) |
| `link` | external link, http/https/mailto only | `label` (str — else raw href shown) |
| `list` | array of scalars, one per line | `item_type` (any scalar type above) |
| `table` | array of flat objects as a table | `columns` (list of `{key, label, type}`, scalar types only) |
| `json` | raw pretty JSON, mono | — |
| `error` | pre-formatted error block | — |
| `run-link` | link to run detail | — |
| `job-link` | link to job detail | — |
| `entity-link` | link to entity detail | — |
| `code` | mono inline value | — |

Explicitly NOT in V1: `html` (never — XSS), `image`, `markdown`,
`chart`, any expression/templating type. `table` renders only flat
objects with scalar values — nested content is `json`. Types are
value-checked at render time: a `currency` entry whose value is a
string renders the raw value with a type-mismatch badge, never a crash
— with ONE exception: `currency`/`number`/`duration` accept numeric
strings (`"42500.00"`), because decimal-as-string is the lossless
financial representation (JSON float64 cannot represent all decimals)
and AI/financial producers use it pervasively. The renderer parses the
string for formatting; non-numeric strings still earn the mismatch
badge.

Enum guidance: JSON data carries no enum information — a string is just
a string — so enum rendering is always config-declared, never inferred.
Use `badge` + `tones` for application enums; use `status` only for
engine status vocabulary (`done`/`failed`/`waiting`/…) whose color map
is engine-owned. Composition rule for arrays: simple scalar arrays →
`list` (no per-item params; `item_type` badges render untoned); arrays
needing rich per-column formatting → `table`, whose columns already
carry full type+params.

## 3. Config file shape

```yaml
# display/inv.post_ledger@v1.yaml — configures job/step-type rendering.
input:                      # series pipeline for the step's input section
  hide: [internal_notes]    # keys dropped entirely
  entries:                  # per-key overrides
    amount:
      type: currency
      label: Invoice amount
      params: {currency: USD}
      pinned: true
    due_at:
      type: datetime
      params: {format: date}
    gl_lines:
      type: table
      params:
        columns:
          - {key: account, label: Account, type: text}
          - {key: amount, label: Amount, type: currency, params: {currency: USD}}
  pinned: [amount, due_at]  # shorthand: same as pinned: true per entry
output:                     # series pipeline for the step's output section
  entries:
    journal_ref: {type: code, pinned: true}
```

```yaml
# display/invoice.yaml — configures entity rendering (metadata series).
metadata:
  entries:
    outstanding: {type: currency, params: {currency: USD}, pinned: true}
```

Rules enforced at load time (positive + negative tests required):

- Top-level keys: for a job type exactly `input`/`output` (either may be
  absent); for an entity exactly `metadata`. Anything else — error.
- Section keys: `hide` (list of str), `entries` (mapping), `pinned`
  (list of str). Anything else — error.
- Entry override keys: `type`, `label`, `params`, `pinned`, `hide`.
  Anything else — error. `type` must be in §2's vocabulary.
- `params` keys must belong to the type's closed param set; `currency`
  type without `currency` param is an error.
- `entries` keys and `hide`/`pinned` entries are DATA keys — they are
  not validated against a schema (the data shape is application-owned),
  so unknown keys are allowed and simply never match. A typo'd key is
  a silent no-op; this is accepted and documented because data shapes
  legitimately vary per run.
- `label` must be a plain string; `pinned`/`hide` booleans.
- Duplicate keys in YAML already raise via the loader; no additional
  dedup logic.
- Errors are machine-actionable: file, dotted key path, expected shape
  (same style as existing `DefinitionError`).

## 4. Resolution and absence

- Resolution is server-side in the contract layer: the API response
  carries the FINAL merged series; clients never see raw config.
- No config for a type → inference-only series (well-known names +
  value shapes), which degrades gracefully to `text`/`number`/`json`.
  Display config is strictly additive polish, never required.
- Config for `input` but not `output` → output uses inference only.
- Display config is NOT part of the definition document and NOT part
  of the drift hash (spec/03): it is presentation, not execution
  semantics. Editing display config never affects running workflows
  and never invalidates snapshots.

## 5. Non-goals (V1)

- Per-instance or per-tenant config overrides.
- Conditional visibility (`hide if null` etc.) — nulls render as
  explicit empty markers; hiding is static.
- Localization — labels are authored strings, single-locale.
- Config inheritance or composition across types — each file is
  complete and standalone (AI-generation friendliness beats DRY here).
