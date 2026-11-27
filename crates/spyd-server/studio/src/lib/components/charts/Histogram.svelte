<script lang="ts">
  import { niceScale } from "./scale";
  import { formatCompact, formatDuration } from "$lib/format";

  interface Bin {
    lo_ms: number;
    hi_ms: number | null;
    count: number;
    errors: number;
  }

  let {
    bins,
    markers = [],
    height = 180,
    label,
  }: {
    bins: Bin[];
    /** Percentile lines drawn over the bars, e.g. p50, p95, p99. */
    markers?: { label: string; ms: number | null }[];
    height?: number;
    label: string;
  } = $props();

  let width = $state(0);
  let hover = $state<number | null>(null);
  const PAD_L = 36;
  const PAD_B = 22;
  const PAD_T = 18;

  // Trim empty bins from both ends so the shape fills the chart.
  const range = $derived.by(() => {
    let a = bins.findIndex((b) => b.count > 0);
    let b = bins.length - 1 - [...bins].reverse().findIndex((bin) => bin.count > 0);
    if (a < 0) return { a: 0, b: bins.length - 1 };
    a = Math.max(0, a - 1);
    b = Math.min(bins.length - 1, b + 1);
    return { a, b };
  });
  const shown = $derived(bins.slice(range.a, range.b + 1));
  const scale = $derived(niceScale(Math.max(0, ...shown.map((b) => b.count)), 3));
  const plotW = $derived(Math.max(10, width - PAD_L - 16));
  const plotH = $derived(height - PAD_T - PAD_B);
  const step = $derived(shown.length ? plotW / shown.length : plotW);

  function y(v: number): number {
    return PAD_T + plotH - (v / scale.max) * plotH;
  }

  /** Place a duration inside the log-spaced bins by interpolating its bin. */
  function xOf(ms: number): number | null {
    const i = shown.findIndex((b) => b.hi_ms === null || ms <= b.hi_ms);
    if (i < 0) return null;
    const bin = shown[i]!;
    const lo = Math.max(bin.lo_ms, 0.01);
    const hi = bin.hi_ms ?? bin.lo_ms * 2;
    const t = Math.min(
      1,
      Math.max(0, (Math.log(Math.max(ms, lo)) - Math.log(lo)) / (Math.log(hi) - Math.log(lo) || 1)),
    );
    return PAD_L + (i + t) * step;
  }

  function binLabel(bin: Bin): string {
    if (bin.hi_ms === null) return `> ${formatDuration(bin.lo_ms)}`;
    return formatDuration(bin.hi_ms);
  }
</script>

<div class="relative w-full select-none" style:height={`${height}px`} bind:clientWidth={width}>
  {#if width > 0}
    <svg {width} {height} role="img" aria-label={label} class="block overflow-visible">
      {#each scale.ticks as tick (tick)}
        <line
          x1={PAD_L}
          x2={PAD_L + plotW}
          y1={y(tick)}
          y2={y(tick)}
          class="stroke-border"
          stroke-dasharray={tick === 0 ? undefined : "2 4"}
        />
        <text
          x={PAD_L - 8}
          y={y(tick)}
          text-anchor="end"
          dominant-baseline="central"
          class="tabular fill-subtle text-[10px]"
        >
          {formatCompact(tick)}
        </text>
      {/each}
      {#each shown as bin, i (i)}
        {@const ok = bin.count - bin.errors}
        {@const bx = PAD_L + i * step + step * 0.1}
        {@const bw = step * 0.8}
        <g
          role="presentation"
          onpointerenter={() => (hover = i)}
          onpointerleave={() => (hover = null)}
        >
          <rect x={PAD_L + i * step} y={PAD_T} width={step} height={plotH} fill="transparent" />
          {#if ok > 0}
            <rect
              class="hist-bar fill-chart-1 transition-opacity"
              style:animation-delay={`${i * 30}ms`}
              x={bx}
              y={y(bin.count)}
              width={bw}
              height={y(bin.errors) - y(bin.count)}
              rx="2"
              opacity={hover === null || hover === i ? 0.9 : 0.4}
            />
          {/if}
          {#if bin.errors > 0}
            <rect
              class="hist-bar fill-destructive transition-opacity"
              style:animation-delay={`${i * 30}ms`}
              x={bx}
              y={y(bin.errors)}
              width={bw}
              height={y(0) - y(bin.errors)}
              rx="2"
              opacity={hover === null || hover === i ? 0.9 : 0.4}
            />
          {/if}
        </g>
        {#if i % Math.max(1, Math.ceil(shown.length / Math.max(2, Math.floor(plotW / 64)))) === 0}
          <text
            x={PAD_L + (i + 1) * step}
            y={height - 6}
            text-anchor="middle"
            class="tabular fill-subtle text-[10px]"
          >
            {bin.hi_ms === null ? "" : formatDuration(bin.hi_ms)}
          </text>
        {/if}
      {/each}
      {#each markers as marker (marker.label)}
        {#if marker.ms !== null}
          {@const mx = xOf(marker.ms)}
          {#if mx !== null}
            <line
              x1={mx}
              x2={mx}
              y1={PAD_T - 4}
              y2={PAD_T + plotH}
              class="stroke-foreground/40"
              stroke-dasharray="3 3"
            />
            <text
              x={mx}
              y={PAD_T - 8}
              text-anchor="middle"
              class="fill-muted-foreground text-[10px]"
            >
              {marker.label}
            </text>
          {/if}
        {/if}
      {/each}
    </svg>
    {#if hover !== null && shown[hover]}
      {@const bin = shown[hover]!}
      <div
        class="pointer-events-none absolute top-2 z-10 rounded-lg border bg-popover/95 px-3 py-2 text-xs shadow-float backdrop-blur-sm"
        style:left={`${Math.min(width - 170, PAD_L + hover * step + step)}px`}
      >
        <p class="tabular text-2xs text-muted-foreground">
          {bin.hi_ms === null
            ? binLabel(bin)
            : `${formatDuration(bin.lo_ms)} – ${formatDuration(bin.hi_ms)}`}
        </p>
        <p class="tabular mt-1 flex gap-4">
          <span class="text-muted-foreground">Requests</span>
          <span class="ms-auto font-medium">{formatCompact(bin.count)}</span>
        </p>
        {#if bin.errors}
          <p class="tabular flex gap-4">
            <span class="text-muted-foreground">Errors</span>
            <span class="ms-auto font-medium text-destructive">{formatCompact(bin.errors)}</span>
          </p>
        {/if}
      </div>
    {/if}
  {/if}
</div>

<style>
  .hist-bar {
    transform-box: fill-box;
    transform-origin: bottom;
    animation: grow 520ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes grow {
    from {
      transform: scaleY(0);
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .hist-bar {
      animation: none;
    }
  }
</style>
