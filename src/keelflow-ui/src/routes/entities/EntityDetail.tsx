import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link, useParams } from "react-router-dom";
import { api } from "../../api/client";
import { SeriesView } from "../../components/display/SeriesView";
import { GraphView } from "../../components/graph/GraphView";

export function EntityDetail() {
  const { type, id } = useParams<{ type: string; id: string }>();
  const { data, error } = useQuery({
    queryKey: ["entity", type, id],
    queryFn: () => api.entity(type!, id!),
    enabled: !!type && !!id,
  });
  if (error) {
    return (
      <div className="rounded-md bg-red-50 p-3 text-sm text-red-800">
        {(error as Error).message}
      </div>
    );
  }
  if (!data) return <p className="text-sm text-slate-400">loading…</p>;
  return (
    <div className="space-y-3">
      <div className="flex items-baseline gap-3">
        <h1 className="font-mono text-lg font-semibold">
          {data.entity_type}:{data.entity_id}
        </h1>
        <span className="badge badge-info">{data.state}</span>
      </div>
      {data.allowed_actions.length > 0 && (
        <p className="text-xs text-slate-500">
          allowed actions: {data.allowed_actions.join(", ")}
        </p>
      )}
      {data.graph && (
        <div className="h-[480px]">
          <GraphView model={data.graph} />
        </div>
      )}
      {data.metadata_series.length > 0 && (
        <div className="rounded-lg border border-slate-200 bg-white p-4">
          <h2 className="mb-2 text-sm font-semibold">metadata</h2>
          <SeriesView entries={data.metadata_series} />
        </div>
      )}

      {data.runs.length > 0 && (
        <div className="rounded-lg border border-slate-200 bg-white p-4">
          <h2 className="mb-2 text-sm font-semibold">workflow runs</h2>
          <ul className="space-y-1">
            {data.runs.map((r) => (
              <li key={r.id} className="flex items-center gap-2 text-sm">
                <Link
                  to={`/runs/${r.id}`}
                  className="font-mono text-xs text-blue-600 underline decoration-dotted"
                >
                  {r.id.slice(0, 8)}…
                </Link>
                <span className="font-mono text-xs">{r.workflow}</span>
                <span className={`badge badge-${
                  r.status === "done" ? "success"
                  : r.status === "failed" ? "danger" : "neutral"
                }`}>
                  {r.status}
                </span>
              </li>
            ))}
          </ul>
        </div>
      )}

      <HistorySection type={type!} id={id!} initial={data.history}
                      initialCursor={data.history_cursor} />
    </div>
  );
}

function HistorySection({
  type, id, initial, initialCursor,
}: {
  type: string; id: string;
  initial: import("../../api/types").AuditItem[];
  initialCursor: number | null;
}) {
  const [items, setItems] = useState(initial);
  const [cursor, setCursor] = useState(initialCursor);
  const [loading, setLoading] = useState(false);

  const loadMore = async () => {
    if (!cursor) return;
    setLoading(true);
    try {
      const page = await api.entityHistory(type, id, cursor);
      setItems((prev) => [...prev, ...page.items]);
      setCursor(page.next_cursor);
    } finally {
      setLoading(false);
    }
  };

  if (!items.length) return null;
  return (
    <div className="rounded-lg border border-slate-200 bg-white p-4">
      <h2 className="mb-2 text-sm font-semibold">history</h2>
      <table className="min-w-full text-xs">
        <thead>
          <tr className="border-b border-slate-200 text-left text-slate-500">
            <th className="px-2 py-1 font-medium">when</th>
            <th className="px-2 py-1 font-medium">action</th>
            <th className="px-2 py-1 font-medium">actor</th>
            <th className="px-2 py-1 font-medium">changes</th>
          </tr>
        </thead>
        <tbody>
          {items.map((h) => (
            <tr key={h.id} className="border-b border-slate-100">
              <td className="px-2 py-1 text-slate-500">
                {h.occurred_at ? new Date(h.occurred_at).toLocaleString() : "—"}
              </td>
              <td className="px-2 py-1 font-mono">{h.action}</td>
              <td className="px-2 py-1 font-mono">
                {(h.actor as { id?: string })?.id ?? "—"}
              </td>
              <td className="max-w-md truncate px-2 py-1 font-mono text-slate-500">
                {h.changes ? JSON.stringify(h.changes) : "—"}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {cursor && (
        <button
          onClick={loadMore}
          disabled={loading}
          className="mt-2 rounded-md border border-slate-300 px-3 py-1 text-xs hover:bg-slate-50 disabled:opacity-50"
        >
          {loading ? "loading…" : "load more"}
        </button>
      )}
    </div>
  );
}
