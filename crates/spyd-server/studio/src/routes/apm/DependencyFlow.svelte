<script lang="ts">
  import { formatCompact, formatDuration } from "$lib/format";
  import { serviceTone, type MapEdge } from "./types";

  // Callers on the left, the service in the middle, what it calls on the right.
  // Dashes travel along each edge; faster for busier edges, red when it fails.
  let {
    service,
    edges,
    onSelect,
  }: { service: string; edges: MapEdge[]; onSelect: (id: string) => void } = $props();

  const upstream = $derived(edges.filter((e) => e.target === service && e.source !== service));
  const downstream = $derived(edges.filter((e) => e.source === service && e.target !== service));
  const rows = $derived(Math.max(1, upstream.length, downstream.length));

  let width = $state(0);
  const ROW = 50;
  const height = $derived(Math.max(120, rows * ROW + 16));
  const nodeW = $derived(Math.min(170, Math.max(110, width * 0.26)));
  const center = $derived({ x: width / 2, y: height / 2 });
  const maxCalls = $derived(Math.max(1, ...edges.map((e) => e.calls)));

  function rowY(i: number, count: number): number {
    return height / 2 + (i - (count - 1) / 2) * ROW;
  }

  function speed(calls: number): string {
    return `${(2.6 - 1.8 * (calls / maxCalls)).toFixed(2)}s`;
  }
</script>

<div class="relative w-full" bind:clientWidth={width}>
  {#if width > 0}
    <svg {width} {height} role="img" aria-label={`Dependencies of ${service}`} class="block">
      {#each upstream as edge, i (edge.source)}
        {@const y = rowY(i, upstream.length)}
        {@const x1 = nodeW + 8}
        {@const x2 = center.x - 60}
        <path
          d={`M${x1},${y} C${(x1 + x2) / 2},${y} ${(x1 + x2) / 2},${center.y} ${x2},${center.y}`}
          fill="none"
          class={edge.errors ? "stroke-destructive/30" : "stroke-border"}
          stroke-width="1.5"
        />
        <path
          class={["flow", edge.errors ? "stroke-destructive" : "stroke-primary"]}
          style:animation-duration={speed(edge.calls)}
          d={`M${x1},${y} C${(x1 + x2) / 2},${y} ${(x1 + x2) / 2},${center.y} ${x2},${center.y}`}
          fill="none"
          stroke-width="1.5"
          stroke-dasharray="2 10"
          stroke-linecap="round"
        />
      {/each}
      {#each downstream as edge, i (edge.target)}
        {@const y = rowY(i, downstream.length)}
        {@const x1 = center.x + 60}
        {@const x2 = width - nodeW - 8}
        <path
          d={`M${x1},${center.y} C${(x1 + x2) / 2},${center.y} ${(x1 + x2) / 2},${y} ${x2},${y}`}
          fill="none"
          class={edge.errors ? "stroke-destructive/30" : "stroke-border"}
          stroke-width="1.5"
        />
        <path
          class={["flow", edge.errors ? "stroke-destructive" : "stroke-primary"]}
          style:animation-duration={speed(edge.calls)}
          d={`M${x1},${center.y} C${(x1 + x2) / 2},${center.y} ${(x1 + x2) / 2},${y} ${x2},${y}`}
          fill="none"
          stroke-width="1.5"
          stroke-dasharray="2 10"
          stroke-linecap="round"
        />
      {/each}
      <g transform={`translate(${center.x - 60} ${center.y - 18})`}>
        <rect
          width="120"
          height="36"
          rx="10"
          class="fill-card stroke-primary/60"
          stroke-width="1.5"
        />
        <circle cx="16" cy="18" r="4" class={serviceTone(service).fill} />
        <text
          x="28"
          y="18"
          dominant-baseline="central"
          class="fill-foreground text-[12px] font-medium"
        >
          {service.length > 13 ? `${service.slice(0, 12)}…` : service}
        </text>
      </g>
    </svg>

    {#snippet node(id: string, edge: MapEdge, y: number, side: "left" | "right")}
      <button
        type="button"
        class={[
          "absolute flex -translate-y-1/2 flex-col rounded-lg border bg-card px-2.5 py-1 text-left shadow-panel transition-colors hover:border-primary/50 hover:bg-accent/40",
          side === "right" && "items-end text-right",
        ]}
        style:left={side === "left" ? "0px" : undefined}
        style:right={side === "right" ? "0px" : undefined}
        style:top={`${y}px`}
        style:width={`${nodeW}px`}
        onclick={() => onSelect(id)}
      >
        <span class="flex max-w-full items-center gap-1.5 text-xs font-medium">
          <span class={["size-1.5 shrink-0 rounded-full", serviceTone(id).dot]}></span>
          <span class="truncate">{id}</span>
        </span>
        <span class="tabular max-w-full truncate text-2xs whitespace-nowrap text-muted-foreground">
          {formatCompact(edge.calls)} calls · {formatDuration(edge.avg_ms)}{edge.errors
            ? ` · ${formatCompact(edge.errors)} failed`
            : ""}
        </span>
      </button>
    {/snippet}
    {#each upstream as edge, i (edge.source)}
      {@render node(edge.source, edge, rowY(i, upstream.length), "left")}
    {/each}
    {#each downstream as edge, i (edge.target)}
      {@render node(edge.target, edge, rowY(i, downstream.length), "right")}
    {/each}
    {#if !upstream.length}
      <p class="absolute top-1/2 left-0 -translate-y-1/2 text-2xs text-muted-foreground">
        No callers seen
      </p>
    {/if}
    {#if !downstream.length}
      <p class="absolute top-1/2 right-0 -translate-y-1/2 text-2xs text-muted-foreground">
        Calls nothing downstream
      </p>
    {/if}
  {/if}
</div>

<style>
  .flow {
    animation: flow linear infinite;
  }
  @keyframes flow {
    to {
      stroke-dashoffset: -24;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .flow {
      animation: none;
    }
  }
</style>
