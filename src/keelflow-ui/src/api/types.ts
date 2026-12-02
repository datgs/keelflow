// Types mirroring the contract DTOs (src/keelflow/contract/models.py).
// The API is the durable boundary — these are hand-maintained against
// the Python models deliberately: drift surfaces as typecheck failures
// in components, not silent runtime misreads.

export type Kind = "workflow" | "state-machine";

export interface Node {
  id: string;
  kind: string; // step | human-step | wait-step | state | initial-state | terminal-state
  label: string;
  meta: Record<string, unknown>;
  status: string | null;
}

export interface Edge {
  id: string;
  source: string;
  target: string;
  label: string | null;
  kind: string;
  meta: Record<string, unknown>;
}

export interface GraphModel {
  kind: Kind;
  name: string;
  nodes: Node[];
  edges: Edge[];
}

export interface DefinitionView {
  kind: Kind;
  name: string;
  summary: Record<string, unknown>;
  graph: GraphModel | null;
}

export interface SeriesEntry {
  key: string;
  label: string;
  type: string;
  value: unknown;
  params: Record<string, unknown> | null;
  pinned: boolean;
}

export interface RunListItem {
  id: string;
  workflow: string;
  status: string;
  terminal_outcome: string | null;
  failure_reason: string | null;
  triggered_by_entity_type: string | null;
  triggered_by_entity_id: string | null;
  created_at: string | null;
  updated_at: string | null;
}

export interface StepDetail {
  step_id: string;
  type: string;
  status: string;
  job_id: string | null;
  attempts: number;
  needs: string[];
  input_series: SeriesEntry[];
  output_series: SeriesEntry[];
}

export interface RunDetail {
  id: string;
  workflow: string;
  status: string;
  terminal_outcome: string | null;
  failure_reason: string | null;
  structure_source: "as-run" | "current-fallback" | "unavailable";
  inputs_series: SeriesEntry[];
  graph: GraphModel;
  steps: StepDetail[];
  created_at: string | null;
  updated_at: string | null;
}

export interface EntityHit {
  entity_type: string;
  entity_id: string;
  state: string;
  updated_at: string | null;
}

export interface AuditItem {
  id: number;
  occurred_at: string | null;
  action: string;
  actor: unknown;
  changes: unknown;
  correlation_id: string | null;
}

export interface EntityRunLink {
  id: string;
  workflow: string;
  status: string;
  terminal_outcome: string | null;
  created_at: string | null;
}

export interface EntityDetail {
  entity_type: string;
  entity_id: string;
  state: string;
  state_machine: string | null;
  graph: GraphModel | null;
  allowed_actions: string[];
  metadata_series: SeriesEntry[];
  history: AuditItem[];
  history_cursor: number | null;
  runs: EntityRunLink[];
}

export interface Page<T> {
  items: T[];
  next_cursor: string | null;
}

export interface ApiError {
  error: { code: string; message: string };
}
