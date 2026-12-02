import dagre from "@dagrejs/dagre";
import {
  Background,
  Controls,
  Handle,
  Position,
  ReactFlow,
  type Edge as XEdge,
  type Node as XNode,
  type NodeProps,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { useMemo } from "react";
import type { GraphModel } from "../../api/types";

// Read-only diagram viewer (spec: flow-ui principle 3) — no editing
// interactions whatsoever. Dagre layout is computed once per graph
// identity; status overlays never re-layout (the memo key is structure,
// not status).

const NODE_W = 180;
const NODE_H = 48;

const STATUS_RING: Record<string, string> = {
  done: "border-green-500",
  running: "border-blue-500",
  queued: "border-slate-300",
  waiting: "border-amber-400",
  claimed: "border-blue-400",
  failed: "border-red-500",
  skipped: "border-slate-200",
  stalled: "border-red-400",
};

const KIND_FILL: Record<string, string> = {
  step: "bg-white",
  "human-step": "bg-purple-50",
  "wait-step": "bg-cyan-50",
  state: "bg-white",
  "initial-state": "bg-green-50",
  "terminal-state": "bg-slate-100",
};

function layout(model: GraphModel): { nodes: XNode[]; edges: XEdge[] } {
  const g = new dagre.graphlib.Graph();
  g.setGraph({ rankdir: "TB", nodesep: 40, ranksep: 70 });
  g.setDefaultEdgeLabel(() => ({}));
  for (const n of model.nodes) {
    g.setNode(n.id, { width: NODE_W, height: NODE_H });
  }
  for (const e of model.edges) {
    g.setEdge(e.source, e.target);
  }
  dagre.layout(g);
  const nodes: XNode[] = model.nodes.map((n) => {
    const pos = g.node(n.id);
    return {
      id: n.id,
      type: "kf",
      position: { x: pos.x - NODE_W / 2, y: pos.y - NODE_H / 2 },
      data: {
        label: n.label,
        kind: n.kind,
        status: n.status,
        meta: n.meta,
      },
      draggable: false,
      connectable: false,
    };
  });
  const edges: XEdge[] = model.edges.map((e) => ({
    id: e.id,
    source: e.source,
    target: e.target,
    label: e.label ?? undefined,
    labelStyle: { fontSize: 10, fill: "#64748b" },
    labelBgStyle: { fill: "#f8fafc" },
    style: { stroke: "#94a3b8" },
  }));
  return { nodes, edges };
}

function KfNode({ data }: NodeProps) {
  const d = data as {
    label: string;
    kind: string;
    status: string | null;
    meta: Record<string, unknown>;
  };
  const ring = d.status ? (STATUS_RING[d.status] ?? "border-slate-300") : "border-slate-300";
  const fill = KIND_FILL[d.kind] ?? "bg-white";
  const current = d.meta?.current === true;
  return (
    <div
      className={`rounded-md border-2 ${ring} ${fill} px-3 py-2 text-center shadow-sm ${
        current ? "ring-2 ring-blue-500 ring-offset-1" : ""
      }`}
      style={{ width: NODE_W, height: NODE_H }}
    >
      <Handle type="target" position={Position.Top} className="!opacity-0" />
      <div className="truncate text-xs font-medium">{d.label}</div>
      <div className="mt-0.5 flex items-center justify-center gap-1">
        {d.kind.includes("human") && <span className="badge badge-info">human</span>}
        {d.kind.includes("wait") && <span className="badge badge-neutral">wait</span>}
        {d.status && (
          <span className="text-[10px] text-slate-500">{d.status}</span>
        )}
      </div>
      <Handle type="source" position={Position.Bottom} className="!opacity-0" />
    </div>
  );
}

const nodeTypes = { kf: KfNode };

export function GraphView({
  model,
  onNodeClick,
  selectedNodeId,
}: {
  model: GraphModel;
  onNodeClick?: (nodeId: string) => void;
  selectedNodeId?: string | null;
}) {
  // memo key: structure only — status changes do NOT re-layout
  const structureKey = useMemo(
    () =>
      `${model.name}:${model.nodes.map((n) => n.id).join(",")}:${model.edges
        .map((e) => e.id)
        .join(",")}`,
    [model],
  );
  const { nodes, edges } = useMemo(() => {
    const laid = layout(model);
    if (selectedNodeId) {
      laid.nodes = laid.nodes.map((n) =>
        n.id === selectedNodeId
          ? { ...n, data: { ...n.data }, className: "ring-2 ring-blue-400" }
          : n,
      );
    }
    return laid;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [structureKey, model, selectedNodeId]);

  return (
    <div className="h-full w-full rounded-lg border border-slate-200 bg-white">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={!!onNodeClick}
        zoomOnScroll
        panOnDrag
        onNodeClick={(_, node) => onNodeClick?.(node.id)}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={16} color="#e2e8f0" />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
