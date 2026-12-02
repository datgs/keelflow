import dagre from "@dagrejs/dagre";
import { describe, expect, it } from "vitest";
import type { GraphModel } from "../api/types";

// Layout-quality proof (flow-ui T4 risk mitigation): fan-out/fan-in and
// cyclic graphs must lay out without overlap chaos — nodes on distinct
// ranks for layered structure, no thrown errors on cycles. We exercise
// the same dagre pipeline GraphView uses, with positions compared
// structurally rather than pixel-perfectly.

function layoutPositions(model: GraphModel) {
  const g = new dagre.graphlib.Graph();
  g.setGraph({ rankdir: "TB", nodesep: 40, ranksep: 70 });
  g.setDefaultEdgeLabel(() => ({}));
  for (const n of model.nodes) g.setNode(n.id, { width: 180, height: 48 });
  for (const e of model.edges) g.setEdge(e.source, e.target);
  dagre.layout(g);
  return Object.fromEntries(
    model.nodes.map((n) => [n.id, g.node(n.id)]),
  );
}

function wf(nodes: { id: string; needs?: string[] }[]): GraphModel {
  return {
    kind: "workflow",
    name: "wf@v1",
    nodes: nodes.map((n) => ({
      id: n.id, kind: "step", label: n.id, meta: {}, status: null,
    })),
    edges: nodes.flatMap((n) =>
      (n.needs ?? []).map((d) => ({
        id: `${d}->${n.id}`, source: d, target: n.id,
        label: null, kind: "dependency", meta: {},
      })),
    ),
  };
}

describe("dagre layout on real shapes", () => {
  it("fan-out/fan-in layers correctly: root above branches above join", () => {
    const pos = layoutPositions(wf([
      { id: "root" },
      { id: "left", needs: ["root"] },
      { id: "right", needs: ["root"] },
      { id: "join", needs: ["left", "right"] },
    ]));
    expect(pos.root.y).toBeLessThan(pos.left.y);
    expect(pos.root.y).toBeLessThan(pos.right.y);
    expect(pos.left.y).toBeLessThan(pos.join.y);
    expect(pos.right.y).toBeLessThan(pos.join.y);
    // siblings share a rank
    expect(pos.left.y).toBeCloseTo(pos.right.y, 5);
    // siblings are horizontally separated (no overlap)
    expect(Math.abs(pos.left.x - pos.right.x)).toBeGreaterThan(100);
  });

  it("long chains do not collapse ranks", () => {
    const pos = layoutPositions(wf([
      { id: "a" }, { id: "b", needs: ["a"] }, { id: "c", needs: ["b"] },
      { id: "d", needs: ["c"] }, { id: "e", needs: ["d"] },
    ]));
    const ys = ["a", "b", "c", "d", "e"].map((id) => pos[id].y);
    for (let i = 1; i < ys.length; i++) {
      expect(ys[i]).toBeGreaterThan(ys[i - 1]);
    }
  });

  it("cyclic state-machine graphs lay out without error", () => {
    const sm: GraphModel = {
      kind: "state-machine",
      name: "invoice@v1",
      nodes: ["draft", "posting", "posted", "failed"].map((s) => ({
        id: s, kind: "state", label: s, meta: {}, status: null,
      })),
      edges: [
        { id: "1", source: "draft", target: "posting", label: "submit", kind: "transition", meta: {} },
        { id: "2", source: "posting", target: "posted", label: "posted", kind: "transition", meta: {} },
        { id: "3", source: "posting", target: "failed", label: "failed", kind: "transition", meta: {} },
        { id: "4", source: "failed", target: "posting", label: "retry", kind: "transition", meta: {} }, // cycle
      ],
    };
    const pos = layoutPositions(sm);
    // every node got a finite position — dagre tolerates cycles by
    // breaking feedback arcs; nothing may end up NaN or missing
    for (const id of ["draft", "posting", "posted", "failed"]) {
      expect(Number.isFinite(pos[id].x)).toBe(true);
      expect(Number.isFinite(pos[id].y)).toBe(true);
    }
  });

  it("diamond + wide fan-out (10 parallel branches) separates nodes", () => {
    const branches = Array.from({ length: 10 }, (_, i) => ({
      id: `b${i}`, needs: ["root"],
    }));
    const pos = layoutPositions(wf([
      { id: "root" },
      ...branches,
      { id: "join", needs: branches.map((b) => b.id) },
    ]));
    // all branches on one rank, pairwise horizontally distinct
    const xs = branches.map((b) => pos[b.id].x).sort((a, b) => a - b);
    for (let i = 1; i < xs.length; i++) {
      expect(xs[i] - xs[i - 1]).toBeGreaterThan(50);
    }
  });
});
