import { useQuery } from "@tanstack/react-query";
import { useParams } from "react-router-dom";
import { api } from "../../api/client";
import { GraphView } from "../../components/graph/GraphView";

export function DefinitionDetail() {
  const { kind, name } = useParams<{ kind: string; name: string }>();
  const { data, error } = useQuery({
    queryKey: ["definition", kind, name],
    queryFn: () => api.definition(kind!, decodeURIComponent(name!)),
    enabled: !!kind && !!name,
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
      <div>
        <h1 className="font-mono text-lg font-semibold">{data.name}</h1>
        <p className="text-xs text-slate-500">
          {data.kind} — read-only structure view
        </p>
      </div>
      <div className="h-[540px]">
        {data.graph && <GraphView model={data.graph} />}
      </div>
    </div>
  );
}
