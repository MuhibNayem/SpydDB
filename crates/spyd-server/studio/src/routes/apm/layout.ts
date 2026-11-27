import type { MapEdge, MapNode } from "./types";

export interface Metrics {
  NODE_W: number;
  NODE_H: number;
  GAP_X: number;
  GAP_Y: number;
  PAD: number;
}

export interface Layout {
  positions: Map<string, { x: number; y: number }>;
  width: number;
  height: number;
}

/** Place each service one column right of its furthest caller. */
export function layoutMap(nodes: MapNode[], edges: MapEdge[], m: Metrics): Layout {
  const ids = nodes.map((node) => node.id);
  const layer = new Map<string, number>(ids.map((id) => [id, 0]));
  for (let pass = 0; pass < ids.length; pass += 1) {
    let changed = false;
    for (const edge of edges) {
      const next = (layer.get(edge.source) ?? 0) + 1;
      if (layer.has(edge.target) && next > (layer.get(edge.target) ?? 0) && next < ids.length) {
        layer.set(edge.target, next);
        changed = true;
      }
    }
    if (!changed) break;
  }
  const columns = new Map<number, string[]>();
  for (const id of ids) {
    const column = layer.get(id) ?? 0;
    columns.set(column, [...(columns.get(column) ?? []), id]);
  }
  const positions = new Map<string, { x: number; y: number }>();
  let tallest = 0;
  for (const [column, members] of columns) {
    members.sort();
    members.forEach((id, row) => {
      positions.set(id, {
        x: m.PAD + column * (m.NODE_W + m.GAP_X),
        y: m.PAD + row * (m.NODE_H + m.GAP_Y),
      });
    });
    tallest = Math.max(tallest, members.length);
  }
  return {
    positions,
    width:
      m.PAD * 2 + Math.max(1, columns.size) * m.NODE_W + Math.max(0, columns.size - 1) * m.GAP_X,
    height: m.PAD * 2 + tallest * m.NODE_H + Math.max(0, tallest - 1) * m.GAP_Y,
  };
}
