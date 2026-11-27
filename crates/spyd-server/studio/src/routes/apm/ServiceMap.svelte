<script lang="ts">
  import Plus from "@lucide/svelte/icons/plus";
  import Minus from "@lucide/svelte/icons/minus";
  import Maximize from "@lucide/svelte/icons/maximize";
  import { formatCompact, formatDuration } from "$lib/format";
  import { health, pct } from "./health";
  import { serviceTone, type MapEdge, type MapNode } from "./types";
  import { layoutMap } from "./layout";

  let {
    nodes,
    edges,
    onSelect,
  }: { nodes: MapNode[]; edges: MapEdge[]; onSelect: (id: string) => void } = $props();

  const NODE_W = 200;
  const NODE_H = 64;
  const GAP_X = 170;
  const GAP_Y = 36;
  const PAD = 48;

  const layout = $derived(layoutMap(nodes, edges, { NODE_W, NODE_H, GAP_X, GAP_Y, PAD }));
  const maxCalls = $derived(Math.max(1, ...edges.map((e) => e.calls)));

  // Pan and zoom.
  let scale = $state(1);
  let tx = $state(0);
  let ty = $state(0);
  let panning: { x: number; y: number; tx: number; ty: number } | null = null;
  let viewport: HTMLDivElement;
  let viewW = $state(0);
  const viewH = 520;

  function fit(): void {
    if (!viewW) return;
    const s = Math.min(1.2, Math.max(0.35, Math.min(viewW / layout.width, viewH / layout.height)));
    scale = s;
    tx = (viewW - layout.width * s) / 2;
    ty = (viewH - layout.height * s) / 2;
  }

  $effect(() => {
    void layout;
    void viewW;
    fit();
  });

  function zoom(factor: number, cx = viewW / 2, cy = viewH / 2): void {
    const next = Math.min(2.5, Math.max(0.3, scale * factor));
    tx = cx - ((cx - tx) * next) / scale;
    ty = cy - ((cy - ty) * next) / scale;
    scale = next;
  }

  function wheel(event: WheelEvent): void {
    if (!event.ctrlKey && !event.metaKey) return;
    event.preventDefault();
    const rect = viewport.getBoundingClientRect();
    zoom(event.deltaY < 0 ? 1.1 : 0.9, event.clientX - rect.left, event.clientY - rect.top);
  }

  function down(event: PointerEvent): void {
    if ((event.target as Element).closest("[data-node]")) return;
    panning = { x: event.clientX, y: event.clientY, tx, ty };
    viewport.setPointerCapture(event.pointerId);
  }
  function move(event: PointerEvent): void {
    if (!panning) return;
    tx = panning.tx + event.clientX - panning.x;
    ty = panning.ty + event.clientY - panning.y;
  }

  // Hovering a node highlights it and its direct neighbours.
  let focus = $state<string | null>(null);
  let hoverEdge = $state<MapEdge | null>(null);
  const neighbours = $derived.by(() => {
    if (!focus) return null;
    const ids: string[] = [focus];
    for (const e of edges) {
      if (e.source === focus) ids.push(e.target);
      if (e.target === focus) ids.push(e.source);
    }
    return new Set(ids);
  });

  function edgePath(edge: MapEdge): string {
    const from = layout.positions.get(edge.source);
    const to = layout.positions.get(edge.target);
    if (!from || !to) return "";
    const x1 = from.x + NODE_W;
    const y1 = from.y + NODE_H / 2;
    const x2 = to.x;
    const y2 = to.y + NODE_H / 2;
    if (x2 <= x1) {
      // Back edge: loop underneath.
      const drop = Math.max(from.y, to.y) + NODE_H + 40;
      return `M${x1},${y1} C${x1 + 60},${y1} ${x1 + 60},${drop} ${(x1 + x2) / 2},${drop} S${x2 - 60},${y2} ${x2},${y2}`;
    }
    const bend = Math.max(50, (x2 - x1) / 2);
    return `M${x1},${y1} C${x1 + bend},${y1} ${x2 - bend},${y2} ${x2},${y2}`;
  }

  function edgeMid(edge: MapEdge): { x: number; y: number } {
    const from = layout.positions.get(edge.source);
    const to = layout.positions.get(edge.target);
    if (!from || !to) return { x: 0, y: 0 };
    return { x: (from.x + NODE_W + to.x) / 2, y: (from.y + to.y) / 2 + NODE_H / 2 };
  }

  type NodeKind = "service" | "db" | "external" | "messaging";
  function kindOf(node: MapNode): NodeKind {
    if (node.kind === "db" || node.kind === "external" || node.kind === "messaging")
      return node.kind;
    return "service";
  }
  const KIND_LABEL: Record<NodeKind, string> = {
    service: "Service",
    db: "Database",
    external: "External API",
    messaging: "Queue",
  };

  function edgeActive(edge: MapEdge): boolean {
    return !neighbours || edge.source === focus || edge.target === focus;
  }
</script>

<div
  bind:this={viewport}
  bind:clientWidth={viewW}
  class="map-canvas relative overflow-hidden rounded-xl border bg-card shadow-panel"
  style:height={`${viewH}px`}
  role="application"
  aria-label="Service dependency map. Drag to pan, Ctrl and scroll to zoom."
  onwheel={wheel}
  onpointerdown={down}
  onpointermove={move}
  onpointerup={() => (panning = null)}
>
  <svg width="100%" height="100%" class="absolute inset-0 block cursor-grab active:cursor-grabbing">
    <defs>
      <pattern
        id="map-grid"
        width={24 * scale}
        height={24 * scale}
        x={tx}
        y={ty}
        patternUnits="userSpaceOnUse"
      >
        <circle cx="1" cy="1" r="1" class="fill-border" />
      </pattern>
      <marker
        id="map-arrow"
        viewBox="0 0 10 10"
        refX="8"
        refY="5"
        markerWidth="9"
        markerHeight="9"
        markerUnits="userSpaceOnUse"
        orient="auto-start-reverse"
      >
        <path d="M 0 1 L 9 5 L 0 9 z" class="fill-subtle" />
      </marker>
      <marker
        id="map-arrow-err"
        viewBox="0 0 10 10"
        refX="8"
        refY="5"
        markerWidth="9"
        markerHeight="9"
        markerUnits="userSpaceOnUse"
        orient="auto-start-reverse"
      >
        <path d="M 0 1 L 9 5 L 0 9 z" class="fill-destructive" />
      </marker>
    </defs>
    <rect width="100%" height="100%" fill="url(#map-grid)" />

    <g transform={`translate(${tx} ${ty}) scale(${scale})`}>
      {#each edges as edge (edge.source + "→" + edge.target)}
        {@const d = edgePath(edge)}
        {@const weight = Math.min(4.5, 1.2 + 3 * Math.sqrt(edge.calls / maxCalls))}
        {@const failing = edge.errors > 0}
        <g
          class="transition-opacity duration-200"
          opacity={edgeActive(edge) ? 1 : 0.12}
          role="presentation"
          onpointerenter={() => (hoverEdge = edge)}
          onpointerleave={() => (hoverEdge = null)}
        >
          <path {d} fill="none" stroke="transparent" stroke-width="14" />
          <path
            {d}
            fill="none"
            class={failing ? "stroke-destructive/35" : "stroke-border"}
            stroke-width={weight + 1}
            marker-end={failing ? "url(#map-arrow-err)" : "url(#map-arrow)"}
          />
          <!-- Requests travelling along the edge; busier edges move faster. -->
          <path
            {d}
            fill="none"
            class={["traffic", failing ? "stroke-destructive" : "stroke-primary"]}
            style:animation-duration={`${(3 - 2.2 * (edge.calls / maxCalls)).toFixed(2)}s`}
            stroke-width={Math.max(1.5, weight - 0.5)}
            stroke-dasharray="1 14"
            stroke-linecap="round"
          />
        </g>
      {/each}

      {#each nodes as node (node.id)}
        {@const at = layout.positions.get(node.id)}
        {@const verdict = health(node.requests, node.errors)}
        {@const dim = neighbours !== null && !neighbours.has(node.id)}
        {#if at}
          <g
            data-node
            transform={`translate(${at.x} ${at.y})`}
            class="node cursor-pointer transition-opacity duration-200 outline-none"
            opacity={dim ? 0.25 : 1}
            role="button"
            tabindex="0"
            aria-label={`${node.id}: ${node.requests} requests, ${verdict.label}`}
            onclick={() => onSelect(node.id)}
            onkeydown={(event) => event.key === "Enter" && onSelect(node.id)}
            onpointerenter={() => (focus = node.id)}
            onpointerleave={() => (focus = null)}
            onfocus={() => (focus = node.id)}
            onblur={() => (focus = null)}
          >
            <rect
              width={NODE_W}
              height={NODE_H}
              rx="14"
              class={[
                "node-card fill-card",
                focus === node.id ? "stroke-primary" : "stroke-border",
              ]}
              stroke-width="1.5"
            />
            <!-- Health ring: share of failed requests drawn as an arc. -->
            <g transform="translate(30 32)">
              <circle r="16" class="fill-none stroke-success/25" stroke-width="3" />
              {#if node.requests}
                {@const share = node.errors / node.requests}
                <circle
                  r="16"
                  fill="none"
                  class="stroke-success"
                  stroke-width="3"
                  stroke-dasharray={`${(1 - share) * 100.5} 100.5`}
                  transform="rotate(-90)"
                />
                {#if share > 0}
                  <circle
                    r="16"
                    fill="none"
                    class="stroke-destructive"
                    stroke-width="3"
                    stroke-dasharray={`${Math.max(2, share * 100.5)} 100.5`}
                    stroke-dashoffset={-(1 - share) * 100.5}
                    transform="rotate(-90)"
                  />
                {/if}
              {/if}
              <circle r="11" class={["opacity-15", serviceTone(node.id).fill]} />
              <g
                class="fill-none stroke-muted-foreground"
                stroke-width="1.4"
                stroke-linecap="round"
              >
                {#if kindOf(node) === "db"}
                  <ellipse cx="0" cy="-4" rx="5.5" ry="2.2" />
                  <path d="M-5.5,-4 v8 a5.5,2.2 0 0 0 11,0 v-8 M-5.5,0 a5.5,2.2 0 0 0 11,0" />
                {:else if kindOf(node) === "external"}
                  <circle r="6" />
                  <ellipse rx="2.6" ry="6" />
                  <path d="M-6,0 H6" />
                {:else if kindOf(node) === "messaging"}
                  <path d="M-6,-3 H6 M-6,0 H6 M-6,3 H6" />
                {:else}
                  <rect x="-5.5" y="-5.5" width="11" height="11" rx="3" />
                  <path d="M-2.5,-1 h5 M-2.5,2 h3" />
                {/if}
              </g>
            </g>
            <text x="56" y="26" class="fill-foreground text-[12.5px] font-medium">
              {node.id.length > 19 ? `${node.id.slice(0, 18)}…` : node.id}
            </text>
            <text x="56" y="45" class="tabular fill-muted-foreground text-[11px]">
              {node.requests
                ? `${formatCompact(node.requests)} req · ${formatDuration(node.avg_ms)} · ${pct(node.errors, node.requests)}`
                : KIND_LABEL[kindOf(node)]}
            </text>
          </g>
        {/if}
      {/each}

      {#if hoverEdge}
        {@const mid = edgeMid(hoverEdge)}
        <g transform={`translate(${mid.x} ${mid.y - 22})`} class="pointer-events-none">
          <rect x="-82" y="-15" width="164" height="30" rx="8" class="fill-popover stroke-border" />
          <text
            text-anchor="middle"
            dominant-baseline="central"
            class="tabular fill-foreground text-[11px]"
          >
            {formatCompact(hoverEdge.calls)} calls · {formatDuration(
              hoverEdge.avg_ms,
            )}{hoverEdge.errors ? ` · ${formatCompact(hoverEdge.errors)} failed` : ""}
          </text>
        </g>
      {/if}
    </g>
  </svg>

  <div
    class="absolute right-3 bottom-3 flex flex-col overflow-hidden rounded-lg border bg-card/90 shadow-panel backdrop-blur"
  >
    <button
      type="button"
      class="grid size-8 place-items-center text-muted-foreground hover:bg-muted hover:text-foreground"
      aria-label="Zoom in"
      onclick={() => zoom(1.2)}
    >
      <Plus class="size-4" />
    </button>
    <button
      type="button"
      class="grid size-8 place-items-center border-y text-muted-foreground hover:bg-muted hover:text-foreground"
      aria-label="Zoom out"
      onclick={() => zoom(0.8)}
    >
      <Minus class="size-4" />
    </button>
    <button
      type="button"
      class="grid size-8 place-items-center text-muted-foreground hover:bg-muted hover:text-foreground"
      aria-label="Fit to view"
      onclick={fit}
    >
      <Maximize class="size-3.5" />
    </button>
  </div>
  <div
    class="pointer-events-none absolute bottom-3 left-3 flex items-center gap-4 rounded-lg border bg-card/90 px-3 py-1.5 text-2xs text-muted-foreground shadow-panel backdrop-blur"
  >
    <span class="flex items-center gap-1.5">
      <span class="h-0.5 w-4 rounded bg-primary"></span>Requests
    </span>
    <span class="flex items-center gap-1.5">
      <span class="h-0.5 w-4 rounded bg-destructive"></span>With failures
    </span>
    <span class="flex items-center gap-1.5">
      <span class="size-2.5 rounded-full border-2 border-success"></span>Health ring
    </span>
  </div>
</div>

<style>
  .traffic {
    animation: traffic linear infinite;
  }
  @keyframes traffic {
    to {
      stroke-dashoffset: -30;
    }
  }
  .node-card {
    transition: stroke 150ms ease;
    filter: drop-shadow(0 1px 2px rgb(0 0 0 / 0.06));
  }
  .node:focus-visible .node-card {
    stroke: var(--ring);
  }
  @media (prefers-reduced-motion: reduce) {
    .traffic {
      animation: none;
    }
  }
</style>
