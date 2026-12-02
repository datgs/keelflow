# keelflow spec — UI state format (metadata series)

Status: accepted design input. Behavior implemented under
`src/keelflow/contract/` — see `docs/plans/active/flow-ui.md`.

The operator contract renders object detail content (step inputs/outputs,
entity metadata, run inputs, job payloads) as an **ordered series of
entries** — never as ad-hoc per-consumer shapes. This spec pins the series
format, the merge pipeline that produces it, and the well-known-name
conventions. The display-config YAML schema itself is `09-display-config.md`.

## 1. Why a series, not a dict

JSON objects carry no stable presentation semantics: key order is not a
rendering instruction, types are ambiguous (is `1650000000` a unix
timestamp or a count?), and every consumer would re-invent formatting.
AI-generated display config must therefore target a small, closed,
deterministic model:

- ordered (the producer decides importance; config may re-pin);
- typed (each entry declares HOW to render, from a closed vocabulary);
- total (every data key visible by default — an operator console that
  silently drops information cannot be trusted; hiding is explicit).

## 2. The entry

A series is a JSON array of entries:

```json
{
  "key": "outputs.amount",
  "label": "Amount",
  "type": "currency",
  "value": 1250.5,
  "params": {"currency": "USD"},
  "pinned": false
}
```

| field | rule |
|---|---|
| `key` | dotted path of the value within the source data object, e.g. `outputs.amount` (depth-1 flattening — see §5) |
| `label` | human-readable label; default derived from key (`snake_case` → `Snake case`); overridable in config |
| `type` | one of the closed vocabulary in `09-display-config.md` §2; drives the renderer |
| `value` | the raw JSON value, unmodified — formatting is a client concern, the contract never pre-renders to strings |
| `params` | type-specific options (exact closed set per type); absent when the type needs none |
| `pinned` | true when config pinned this entry; ordering already reflects it — the flag is informational |

Additional constraints:

- Entries are unique by `key` within one series.
- `value` may be any JSON value including null. A null value renders as
  an explicit empty marker, never by dropping the entry.
- Non-object source data (a bare scalar/array output) renders as a
  single entry with key `""` and label `"value"`.

## 3. Fixed core entries

Detail panels have engine-owned shell sections that are NOT part of any
series and never configurable: status, severity, timestamps, attempts,
error text, and the available actions. They are structurally fixed —
the same in every panel — because they are the operator's orientation
instruments. Display config governs content data only.

`severity` is computed by the contract service, not stored: derived
from status/failure state (e.g. `failed` → high, orphaned `waiting` →
medium). Severity is not user-configurable.

## 4. The merge pipeline

Given a data object and (optionally) a resolved display config, the
contract service produces the final series in exactly this order:

```
producer order → hide → entries config → pinned-first reorder
```

1. **Producer order.** Entries are emitted for every key of the data
   object, depth-1 flattened. Baseline ordering is **alphabetical by
   key** — deliberately NOT insertion order: engine data persists
   through JSONB, which does not preserve object key order (Postgres
   normalizes keys length-then-alphabetically), so "the order the
   application wrote the data" does not survive storage. Alphabetical
   is the only deterministic, storage-independent baseline. Ordering
   that carries meaning belongs in `pinned` (step 4), never in
   authoring order.
2. **Hide.** Drop entries whose key is in the config's `hide` list or
   whose entry override sets `hide: true`. Nothing else may remove an
   entry.
3. **Entries config.** For each key present in the config's `entries`
   mapping, apply the override: `type`, `label`, `params` replace the
   inferred values wholesale (params are replaced, not merged — partial
   param inheritance is a source of silent misrendering).
4. **Pinned-first reorder.** Entries whose effective `pinned` is true
   move to the front, preserving their relative (alphabetical) order;
   unpinned entries keep the alphabetical baseline. No other reordering
   exists — config cannot express arbitrary ordering (deliberately;
   ordering that matters belongs in pinned).

Type inference for keys WITHOUT an explicit config entry:

- **Well-known names** (§5) get their special type.
- Otherwise the type derives from the JSON value shape: str → `text`,
  int/float → `number`, bool → `boolean`, null → `text`, object/array →
  `json`. ISO-8601-looking strings and epoch numbers are NOT
  auto-detected as datetimes — guessing wrong is worse than showing raw
  text; use config or a well-known name.

## 5. Depth-1 flattening and dotted keys

Nested objects flatten one level: `{"steps": {"a": 1, "b": {"x": 2}}}`
produces entries keyed `steps.a` (value 1) and `steps.b` (value
`{"x": 2}`, type json). Config addresses flattened keys. Arrays never
flatten — an array is a `list`/`table`/`json` value as configured.

## 6. Well-known key names

These key names infer a special type when no explicit entry config
exists (exact match on the full dotted key or on its last segment):

| key (or suffix) | inferred type | notes |
|---|---|---|
| `*_at` | datetime | ISO-8601 string or epoch seconds; suffix covers `created_at`, `claimed_at`, `inputs.submitted_at` |
| `error` | error | pre-formatted multi-line block |
| `run_id` | run-link | renders as a link to the run detail — the incident/incident linkage is one click |
| `entity_id` | entity-link | with `entity_type` when present in the same object |
| `entity_type` | text | plain, but consumed by entity-link pairing |
| `job_id` | job-link | link into job-scoped views |
| `*_url` | link | href validated — http/https/mailto only |
| `correlation_id` | code | mono font, copy affordance |

The set is deliberately tiny and grows only through spec amendment —
not through config — so AI-generated configs cannot sprawl into
inconsistent conventions.

## 7. Invariants

- The merge pipeline is implemented ONCE, server-side, in the contract
  layer. Clients render entries in order, by type, and never re-order,
  re-hide, or re-type them. (Client-side re-merging would fork the
  semantics into every consumer.)
- The pipeline is total and deterministic: same data + same config →
  same series, always.
- XSS safety is a renderer obligation, not a config one: `link` hrefs
  are restricted to http/https/mailto schemes; no entry type renders
  raw HTML. There is no `html` type and there never will be.
- Structure sourcing (`structure_source` as-run/current-fallback/
  unavailable, spec/03) is a property of run detail responses, not of
  series — a warning badge surfaces it in shell sections.
