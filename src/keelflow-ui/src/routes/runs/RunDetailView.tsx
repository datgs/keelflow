import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { Link, useParams } from "react-router-dom";
import { api } from "../../api/client";

async function postResume(path: string): Promise<void> {
  const res = await fetch(path, { method: "POST" });
  if (!res.ok) {
    const body = await res.json().catch(() => null);
    throw new Error(body?.error?.message ?? `HTTP ${res.status}`);
  }
}
import { SeriesView } from "../../components/display/SeriesView";
import { GraphView } from "../../components/graph/GraphView";

// The core operator loop: graph with status overlay + side panel.
// Actions (resume) wire up in the backend-supported cases only.

export function RunDetailView() {
  const { runId } = useParams<{ runId: string }>();
  const [selected, setSelected] = useState<string | null>(null);
  const queryClient = useQueryClient();
  const { data, error } = useQuery({
    queryKey: ["run", runId],
    queryFn: () => api.run(runId!),
    enabled: !!runId,
    refetchInterval: 5000, // poll — push updates are a documented non-goal
  });
  const invalidate = () =>
    queryClient.invalidateQueries({ queryKey: ["run", runId] });
  const resumeRun = useMutation({
    mutationFn: () => postResume(`/api/runs/${runId}/resume`),
    onSuccess: invalidate,
  });
  const resumeStep = useMutation({
    mutationFn: (stepId: string) =>
      postResume(`/api/runs/${runId}/steps/${encodeURIComponent(stepId)}/resume`),
    onSuccess: invalidate,
  });
  if (error) {
    return (
      <div className="rounded-md bg-red-50 p-3 text-sm text-red-800">
        {(error as Error).message}
      </div>
    );
  }
  if (!data) return <p className="text-sm text-slate-400">loading…</p>;

  const step = selected ? data.steps.find((s) => s.step_id === selected) : null;

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-baseline gap-3">
        <h1 className="font-mono text-lg font-semibold">{data.workflow}</h1>
        <span className={`badge badge-${
          data.status === "done" ? "success"
          : data.status === "failed" ? "danger"
          : data.status === "running" ? "info" : "neutral"
        }`}>
          {data.status}
        </span>
        {data.terminal_outcome && (
          <span className="text-xs text-slate-500">outcome: {data.terminal_outcome}</span>
        )}
        {data.structure_source !== "as-run" && (
          <span className="badge badge-warning" title="This view renders the CURRENT registry definition or execution-only truth, not necessarily the structure the run started with">
            structure: {data.structure_source}
          </span>
        )}
        <Link to="/runs" className="text-xs text-blue-600 underline">← runs</Link>
        {(data.status === "failed" || data.terminal_outcome === "rejected") && (
          <button
            onClick={() => resumeRun.mutate()}
            disabled={resumeRun.isPending}
            className="rounded-md bg-blue-600 px-3 py-1 text-xs font-medium text-white hover:bg-blue-700 disabled:opacity-50"
          >
            {resumeRun.isPending ? "resuming…" : "resume run"}
          </button>
        )}
        {(resumeRun.error || resumeStep.error) && (
          <span className="text-xs text-red-600">
            {((resumeRun.error ?? resumeStep.error) as Error).message}
          </span>
        )}
      </div>

      {data.failure_reason && (
        <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
          <span className="font-medium">failure reason:</span> {data.failure_reason}
        </div>
      )}

      <div className="grid grid-cols-1 gap-3 lg:grid-cols-3">
        <div className="h-[560px] lg:col-span-2">
          <GraphView
            model={data.graph}
            onNodeClick={(id) => setSelected(id === selected ? null : id)}
            selectedNodeId={selected}
          />
        </div>
        <div className="max-h-[560px] overflow-y-auto rounded-lg border border-slate-200 bg-white p-4">
          {!step && (
            <div className="space-y-3">
              <h2 className="text-sm font-semibold text-slate-700">run inputs</h2>
              <SeriesView entries={data.inputs_series} />
              <p className="pt-2 text-xs text-slate-400">
                click a node to inspect a step
              </p>
            </div>
          )}
          {step && (
            <div className="space-y-4">
              <div>
                <h2 className="font-mono text-sm font-semibold">{step.step_id}</h2>
                <p className="text-xs text-slate-500">
                  {step.type} · {step.status} · attempts {step.attempts}
                  {step.needs.length > 0 && <> · needs {step.needs.join(", ")}</>}
                </p>
                {step.status === "failed" && (
                  <button
                    onClick={() => resumeStep.mutate(step.step_id)}
                    disabled={resumeStep.isPending}
                    className="mt-2 rounded-md bg-blue-600 px-3 py-1 text-xs font-medium text-white hover:bg-blue-700 disabled:opacity-50"
                  >
                    {resumeStep.isPending ? "resuming…" : "resume step"}
                  </button>
                )}
              </div>
              <section>
                <h3 className="text-xs font-semibold uppercase tracking-wide text-slate-400">
                  input
                </h3>
                <SeriesView entries={step.input_series} />
              </section>
              <section>
                <h3 className="text-xs font-semibold uppercase tracking-wide text-slate-400">
                  output
                </h3>
                <SeriesView entries={step.output_series} />
              </section>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
