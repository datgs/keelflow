import type {
  DefinitionView,
  EntityDetail,
  EntityHit,
  Page,
  RunDetail,
  RunListItem,
} from "./types";

export class ApiRequestError extends Error {
  constructor(
    public code: string,
    message: string,
    public status: number,
  ) {
    super(message);
  }
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(path);
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    const err = body?.error;
    throw new ApiRequestError(
      err?.code ?? "http-error",
      err?.message ?? `HTTP ${res.status}`,
      res.status,
    );
  }
  return body as T;
}

function qs(params: Record<string, string | number | undefined>): string {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") sp.set(k, String(v));
  }
  const s = sp.toString();
  return s ? `?${s}` : "";
}

export const api = {
  definitions: (kind?: string) =>
    get<DefinitionView[]>(`/api/definitions${qs({ kind })}`),
  definition: (kind: string, name: string) =>
    get<DefinitionView>(
      `/api/definitions/${kind}/${encodeURIComponent(name)}`,
    ),
  runs: (opts: {
    workflow?: string;
    status?: string;
    outcome?: string;
    search?: string;
    limit?: number;
    cursor?: string;
  }) => get<Page<RunListItem>>(`/api/runs${qs({ ...opts })}`),
  run: (id: string) => get<RunDetail>(`/api/runs/${encodeURIComponent(id)}`),
  searchEntities: (opts: { type?: string; q?: string; limit?: number }) =>
    get<EntityHit[]>(`/api/entities/search${qs({ ...opts })}`),
  entity: (type: string, id: string) =>
    get<EntityDetail>(
      `/api/entities/${encodeURIComponent(type)}/${encodeURIComponent(id)}`,
    ),
  entityHistory: (type: string, id: string, after?: number) =>
    get<{ items: import("./types").AuditItem[]; next_cursor: number | null }>(
      `/api/entities/${encodeURIComponent(type)}/${encodeURIComponent(id)}/history${qs({ after })}`,
    ),
};
