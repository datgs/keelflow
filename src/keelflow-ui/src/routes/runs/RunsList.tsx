import { useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { api } from "../../api/client";

// Runs list — server-side filtering/pagination with state in the URL.
// Cursor pagination is one-directional (next only, keyset) — consistent
// with the storage contract; jumping backwards means changing filters.

const STATUSES = ["running", "done", "failed", "stalled", "cancelled", "dormant"];

export function RunsList() {
  const [params, setParams] = useSearchParams();
  const workflow = params.get("workflow") ?? "";
  const status = params.get("status") ?? "";
  const search = params.get("search") ?? "";
  const cursor = params.get("cursor") ?? undefined;

  const { data, isFetching, error } = useQuery({
    queryKey: ["runs", { workflow, status, search, cursor }],
    queryFn: () =>
      api.runs({
        workflow: workflow || undefined,
        status: status || undefined,
        search: search || undefined,
        cursor,
        limit: 25,
      }),
  });

  const setFilter = (key: string, value: string) => {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    next.delete("cursor"); // filter change resets pagination
    setParams(next);
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-3">
        <input
          value={search}
          onChange={(e) => setFilter("search", e.target.value)}
          placeholder="search run / entity id…"
          className="w-64 rounded-md border border-slate-300 px-3 py-1.5 text-sm"
        />
        <input
          value={workflow}
          onChange={(e) => setFilter("workflow", e.target.value)}
          placeholder="workflow name…"
          className="w-56 rounded-md border border-slate-300 px-3 py-1.5 text-sm"
        />
        <select
          value={status}
          onChange={(e) => setFilter("status", e.target.value)}
          className="rounded-md border border-slate-300 px-2 py-1.5 text-sm"
        >
          <option value="">any status</option>
          {STATUSES.map((s) => (
            <option key={s} value={s}>{s}</option>
          ))}
        </select>
        {isFetching && <span className="text-xs text-slate-400">loading…</span>}
      </div>

      {error && (
        <div className="rounded-md bg-red-50 p-3 text-sm text-red-800">
          {(error as Error).message}
        </div>
      )}

      <table className="min-w-full rounded-md border border-slate-200 bg-white text-sm">
        <thead>
          <tr className="border-b border-slate-200 text-left text-xs text-slate-500">
            <th className="px-3 py-2 font-medium">run</th>
            <th className="px-3 py-2 font-medium">workflow</th>
            <th className="px-3 py-2 font-medium">status</th>
            <th className="px-3 py-2 font-medium">outcome</th>
            <th className="px-3 py-2 font-medium">entity</th>
            <th className="px-3 py-2 font-medium">created</th>
          </tr>
        </thead>
        <tbody>
          {data?.items.map((r) => (
            <tr key={r.id} className="border-b border-slate-100 hover:bg-slate-50">
              <td className="px-3 py-2">
                <Link
                  to={`/runs/${r.id}`}
                  className="font-mono text-xs text-blue-600 underline decoration-dotted"
                >
                  {r.id.slice(0, 8)}…
                </Link>
              </td>
              <td className="px-3 py-2 font-mono text-xs">{r.workflow}</td>
              <td className="px-3 py-2">
                <span className={`badge badge-${
                  r.status === "done" ? "success"
                  : r.status === "failed" || r.status === "stalled" ? "danger"
                  : r.status === "running" ? "info" : "neutral"
                }`}>
                  {r.status}
                </span>
              </td>
              <td className="px-3 py-2 text-xs">
                {r.terminal_outcome ?? "—"}
                {r.failure_reason && (
                  <span className="ml-1 text-red-500" title={r.failure_reason}>⚠</span>
                )}
              </td>
              <td className="px-3 py-2 font-mono text-xs">
                {r.triggered_by_entity_id ? (
                  <Link
                    to={`/entities/${encodeURIComponent(r.triggered_by_entity_type!)}/${encodeURIComponent(r.triggered_by_entity_id)}`}
                    className="text-blue-600 underline decoration-dotted"
                  >
                    {r.triggered_by_entity_id}
                  </Link>
                ) : "—"}
              </td>
              <td className="px-3 py-2 text-xs text-slate-500">
                {r.created_at ? new Date(r.created_at).toLocaleString() : "—"}
              </td>
            </tr>
          ))}
          {data && data.items.length === 0 && (
            <tr>
              <td colSpan={6} className="px-3 py-6 text-center text-sm text-slate-400">
                no runs match
              </td>
            </tr>
          )}
        </tbody>
      </table>

      {data?.next_cursor && (
        <button
          onClick={() => {
            const next = new URLSearchParams(params);
            next.set("cursor", data.next_cursor!);
            setParams(next);
          }}
          className="rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm hover:bg-slate-50"
        >
          next page →
        </button>
      )}
    </div>
  );
}
