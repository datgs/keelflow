import { useQuery } from "@tanstack/react-query";
import { useParams } from "react-router-dom";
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
    </div>
  );
}
