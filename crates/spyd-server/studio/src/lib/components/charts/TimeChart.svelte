<script lang="ts" module>
  export interface TimeSeriesLine {
    label: string;
    values: (number | null)[];
    /** Theme token, e.g. "chart-1" or "destructive". */
    color: string;
    kind?: "line" | "area" | "bar";
    /** Dashed stroke for secondary lines such as p99. */
    dashed?: boolean;
  }
</script>

<script lang="ts">
  import { niceScale, smoothPath } from "./scale";

  let {
    times,
    bucketUs,
    series,
    height = 180,
    format = (value: number) => String(Math.round(value)),
    timeLabel,
    tooltipTime,
    hoverUs = $bindable(null),
    stacked = false,
    label,
    onSelect,
  }: {
    /** Bucket start instants in µs, one per value. */
    times: number[];
    bucketUs: number;
    series: TimeSeriesLine[];
    height?: number;
    format?: (value: number) => string;
    timeLabel: (us: number) => string;
    tooltipTime: (us: number) => string;
    /** Shared crosshair, so charts on one screen move together. */
    hoverUs?: number | null;
    /** Stack bar series on top of each other. */
    stacked?: boolean;
    /** Accessible summary. */
    label: string;
    /** Drag across the chart to pick a window. */
    onSelect?: (startUs: number, endUs: number) => void;
  } = $props();

  const uid = $props.id();
  let width = $state(0);
  const PAD_L = 44;
  const PAD_R = 8;
  const PAD_T = 10;
  const PAD_B = 22;

  const plotW = $derived(Math.max(10, width - PAD_L - PAD_R));
  const plotH = $derived(Math.max(10, height - PAD_T - PAD_B));
  const n = $derived(times.length);
  const step = $derived(n > 0 ? plotW / n : plotW);

  const maxValue = $derived.by(() => {
    let max = 0;
    if (stacked) {
      for (let i = 0; i < n; i += 1) {
        let sum = 0;
        for (const s of series) if (s.kind === "bar") sum += s.values[i] ?? 0;
        max = Math.max(max, sum);
      }
    }
    for (const s of series) {
      if (stacked && s.kind === "bar") continue;
      for (const v of s.values) if (v !== null && v > max) max = v;
    }
    return max;
  });
  const scale = $derived(niceScale(maxValue, 4));

  function x(i: number): number {
    return PAD_L + i * step + step / 2;
  }
  function y(v: number): number {
    return PAD_T + plotH - (v / scale.max) * plotH;
  }

  const xTicks = $derived.by(() => {
    if (!n) return [] as number[];
    const count = Math.max(2, Math.min(6, Math.floor(plotW / 110)));
    const every = Math.max(1, Math.round(n / count));
    const out: number[] = [];
    for (let i = 0; i < n; i += every) out.push(i);
    return out;
  });

  const paths = $derived(
    series.map((s) => {
      if (s.kind === "bar") return { line: "", area: "" };
      const points = s.values.map((v, i) => (v === null ? null : ([x(i), y(v)] as const)));
      const line = smoothPath(points);
      const area = s.kind === "area" ? smoothPath(points, PAD_T + plotH) : "";
      return { line, area };
    }),
  );

  const bars = $derived.by(() => {
    const barSeries = series.filter((s) => s.kind === "bar");
    if (!barSeries.length) return [];
    const barW = Math.max(1, Math.min(18, step * (stacked ? 0.72 : 0.72 / barSeries.length)));
    const out: { x: number; y: number; w: number; h: number; color: string }[] = [];
    for (let i = 0; i < n; i += 1) {
      let base = 0;
      barSeries.forEach((s, k) => {
        const v = s.values[i] ?? 0;
        if (v <= 0) return;
        const left = stacked ? x(i) - barW / 2 : x(i) - (barW * barSeries.length) / 2 + k * barW;
        const top = y(stacked ? base + v : v);
        const bottom = y(stacked ? base : 0);
        out.push({ x: left, y: top, w: barW, h: Math.max(1, bottom - top), color: s.color });
        if (stacked) base += v;
      });
    }
    return out;
  });

  const hoverIndex = $derived.by(() => {
    if (hoverUs === null || !n || bucketUs <= 0) return null;
    const i = Math.floor((hoverUs - times[0]!) / bucketUs);
    return i >= 0 && i < n ? i : null;
  });

  let svg = $state<SVGSVGElement>();
  let dragFrom = $state<number | null>(null);
  let dragTo = $state<number | null>(null);

  function indexAt(event: PointerEvent): number {
    const rect = svg!.getBoundingClientRect();
    const px = event.clientX - rect.left - PAD_L;
    return Math.max(0, Math.min(n - 1, Math.floor(px / step)));
  }

  function move(event: PointerEvent): void {
    if (!n) return;
    const i = indexAt(event);
    hoverUs = times[i]! + bucketUs / 2;
    if (dragFrom !== null) dragTo = i;
  }

  function down(event: PointerEvent): void {
    if (!onSelect || !n || event.button !== 0) return;
    dragFrom = indexAt(event);
    dragTo = dragFrom;
    svg!.setPointerCapture(event.pointerId);
  }

  function up(): void {
    if (onSelect && dragFrom !== null && dragTo !== null && dragFrom !== dragTo) {
      const a = Math.min(dragFrom, dragTo);
      const b = Math.max(dragFrom, dragTo);
      onSelect(times[a]!, times[b]! + bucketUs);
    }
    dragFrom = null;
    dragTo = null;
  }

  const tooltipLeft = $derived(
    hoverIndex === null ? 0 : x(hoverIndex) > width / 2 ? x(hoverIndex) - 12 : x(hoverIndex) + 12,
  );
  const tooltipFlip = $derived(hoverIndex !== null && x(hoverIndex) > width / 2);
</script>

<div class="relative w-full select-none" style:height={`${height}px`} bind:clientWidth={width}>
  {#if width > 0}
    <svg
      bind:this={svg}
      {width}
      {height}
      role="img"
      aria-label={label}
      class={["block overflow-visible", onSelect && "cursor-crosshair"]}
      onpointermove={move}
      onpointerleave={() => ((hoverUs = null), up())}
      onpointerdown={down}
      onpointerup={up}
    >
      <defs>
        {#each series as s, k (k)}
          {#if s.kind === "area"}
            <linearGradient id={`fill-${uid}-${k}`} x1="0" x2="0" y1="0" y2="1">
              <stop offset="0%" style:stop-color={`var(--${s.color})`} stop-opacity="0.22" />
              <stop offset="100%" style:stop-color={`var(--${s.color})`} stop-opacity="0" />
            </linearGradient>
          {/if}
        {/each}
      </defs>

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
          {format(tick)}
        </text>
      {/each}
      {#each xTicks as i (i)}
        <text x={x(i)} y={height - 6} text-anchor="middle" class="tabular fill-subtle text-[10px]">
          {timeLabel(times[i]!)}
        </text>
      {/each}

      <g class="chart-reveal">
        {#each bars as bar, k (k)}
          <rect
            x={bar.x}
            y={bar.y}
            width={bar.w}
            height={bar.h}
            rx={Math.min(2, bar.w / 2)}
            style:fill={`var(--${bar.color})`}
            opacity={hoverIndex === null ? 0.85 : 0.55}
            class="transition-opacity duration-150"
          />
        {/each}
        {#each series as s, k (k)}
          {#if s.kind === "area" && paths[k]?.area}
            <path d={paths[k]!.area} fill={`url(#fill-${uid}-${k})`} />
          {/if}
          {#if s.kind !== "bar" && paths[k]?.line}
            <path
              d={paths[k]!.line}
              fill="none"
              style:stroke={`var(--${s.color})`}
              stroke-width="1.75"
              stroke-linejoin="round"
              stroke-linecap="round"
              stroke-dasharray={s.dashed ? "4 3" : undefined}
            />
          {/if}
        {/each}
      </g>

      {#if dragFrom !== null && dragTo !== null && dragFrom !== dragTo}
        {@const a = Math.min(dragFrom, dragTo)}
        {@const b = Math.max(dragFrom, dragTo)}
        <rect
          x={PAD_L + a * step}
          y={PAD_T}
          width={(b - a + 1) * step}
          height={plotH}
          class="fill-primary/10 stroke-primary/40"
        />
      {/if}

      {#if hoverIndex !== null}
        <line
          x1={x(hoverIndex)}
          x2={x(hoverIndex)}
          y1={PAD_T}
          y2={PAD_T + plotH}
          class="stroke-foreground/25"
        />
        {#each series as s, k (k)}
          {@const v = s.values[hoverIndex]}
          {#if s.kind !== "bar" && v !== null && v !== undefined}
            <circle
              cx={x(hoverIndex)}
              cy={y(v)}
              r="3.5"
              class="stroke-card"
              stroke-width="2"
              style:fill={`var(--${s.color})`}
            />
          {/if}
        {/each}
      {/if}
    </svg>

    {#if hoverIndex !== null}
      <div
        class={[
          "pointer-events-none absolute top-1 z-10 min-w-40 rounded-lg border bg-popover/95 px-3 py-2 text-xs shadow-float backdrop-blur-sm",
          tooltipFlip && "-translate-x-full",
        ]}
        style:left={`${tooltipLeft}px`}
      >
        <p class="tabular mb-1.5 text-2xs text-muted-foreground">
          {tooltipTime(times[hoverIndex]!)}
        </p>
        {#each series as s, k (k)}
          {@const v = s.values[hoverIndex]}
          <p class="flex items-center gap-2 py-0.5">
            <span class="size-2 shrink-0 rounded-full" style:background={`var(--${s.color})`}
            ></span>
            <span class="text-muted-foreground">{s.label}</span>
            <span class="tabular ms-auto ps-4 font-medium">
              {v === null || v === undefined ? "—" : format(v)}
            </span>
          </p>
        {/each}
      </div>
    {/if}
  {/if}
</div>

<style>
  .chart-reveal {
    animation: chart-reveal 700ms cubic-bezier(0.22, 1, 0.36, 1) backwards;
  }
  @keyframes chart-reveal {
    from {
      clip-path: inset(0 100% 0 0);
    }
    to {
      clip-path: inset(0 0 0 0);
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .chart-reveal {
      animation: none;
    }
  }
</style>
