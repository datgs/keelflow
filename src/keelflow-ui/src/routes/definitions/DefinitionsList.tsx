import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { api } from "../../api/client";

export function DefinitionsList() {
  const { data, error } = useQuery({
    queryKey: ["definitions"],
    queryFn: () => api.definitions(),
  });
  if (error) {
    return (
      <div className="rounded-md bg-red-50 p-3 text-sm text-red-800">
        {(error as Error).message}
      </div>
    );
  }
  return (
    <div className="space-y-2">
      <h1 className="text-lg font-semibold">Definitions</h1>
      <table className="min-w-full rounded-md border border-slate-200 bg-white text-sm">
        <thead>
          <tr className="border-b border-slate-200 text-left text-xs text-slate-500">
            <th className="px-3 py-2 font-medium">kind</th>
            <th className="px-3 py-2 font-medium">name</th>
            <th className="px-3 py-2 font-medium">shape</th>
          </tr>
        </thead>
        <tbody>
          {data?.map((d) => (
            <tr key={`${d.kind}:${d.name}`} className="border-b border-slate-100 hover:bg-slate-50">
              <td className="px-3 py-2">
                <span className="badge badge-neutral">{d.kind}</span>
              </td>
              <td className="px-3 py-2">
                <Link
                  to={`/definitions/${d.kind}/${encodeURIComponent(d.name)}`}
                  className="font-mono text-xs text-blue-600 underline decoration-dotted"
                >
                  {d.name}
                </Link>
              </td>
              <td className="px-3 py-2 text-xs text-slate-500">
                {Object.entries(d.summary)
                  .map(([k, v]) => `${k}: ${String(v)}`)
                  .join(" · ")}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
