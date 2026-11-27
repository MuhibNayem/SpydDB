<script lang="ts" module>
  export interface ScatterPoint {
    id: string;
    t_us: number;
    ms: number;
    error: boolean;
    title: string;
    subtitle: string;
  }

  export interface Box {
    fromUs: number;
    toUs: number;
    minMs: number;
    maxMs: number;
  }
</script>

<script lang="ts">
  import { formatDuration } from "$lib/format";

  let {
    points,
    startUs,
    endUs,
    height = 220,
    timeLabel,
    selection = $bindable(null),
    onOpen,
    label,
  }: {
    points: ScatterPoint[];
    startUs: number;
    endUs: number;
    height?: number;
    timeLabel: (us: number) => string;
    /** The brushed box; drag on the chart to set it. */
    selection?: Box | null;
    onOpen: (id: string) => void;
    label: string;
  } = $props();

  let width = $state(0);
  const PAD_L = 52;
  const PAD_R = 10;
  const PAD_T = 10;
  const PAD_B = 22;
  const plotW = $derived(Math.max(10, width - PAD_L - PAD_R));
  const plotH = $derived(height - PAD_T - PAD_B);

  // Durations span orders of magnitude, so the y axis is logarithmic.
  const domain = $derived.by(() => {
    const ms = points.map((p) => Math.max(p.ms, 0.1));
    const lo = ms.length ? Math.min(...ms) : 1;
    const hi = ms.length ? Math.max(...ms) : 1000;
    const a = 10 ** Math.floor(Math.log10(lo));
    const b = 10 ** Math.ceil(Math.log10(Math.max(hi, a * 10)));
    return { a, b };
  });
  const yTicks = $derived.by(() => {
    const out: number[] = [];
    for (let v = domain.a; v <= domain.b * 1.001; v *= 10) out.push(v);
    return out;
  });

  function x(us: number): number {
    return PAD_L + ((us - startUs) / Math.max(1, endUs - startUs)) * plotW;
  }
  function y(ms: number): number {
    const t =
      (Math.log10(Math.min(Math.max(ms, domain.a), domain.b)) - Math.log10(domain.a)) /
      (Math.log10(domain.b) - Math.log10(domain.a) || 1);
    return PAD_T + plotH - t * plotH;
  }
  function usAt(px: number): number {
    return startUs + ((px - PAD_L) / plotW) * (endUs - startUs);
  }
  function msAt(py: number): number {
    const t = (PAD_T + plotH - py) / plotH;
    return 10 ** (Math.log10(domain.a) + t * (Math.log10(domain.b) - Math.log10(domain.a)));
  }

  const xTicks = $derived.by(() => {
    const count = Math.max(2, Math.min(6, Math.floor(plotW / 110)));
    return Array.from({ length: count + 1 }, (_, i) => startUs + ((endUs - startUs) * i) / count);
  });

  let svg = $state<SVGSVGElement>();
  let hover = $state<ScatterPoint | null>(null);
  let drag = $state<{ x0: number; y0: number; x1: number; y1: number } | null>(null);

  function local(event: PointerEvent): { px: number; py: number } {
    const rect = svg!.getBoundingClientRect();
    return { px: event.clientX - rect.left, py: event.clientY - rect.top };
  }

  function nearest(px: number, py: number): ScatterPoint | null {
    let best: ScatterPoint | null = null;
    let bestD = 14 * 14;
    for (const p of points) {
      const dx = x(p.t_us) - px;
      const dy = y(p.ms) - py;
      const d = dx * dx + dy * dy;
      if (d < bestD) {
        bestD = d;
        best = p;
      }
    }
    return best;
  }

  function move(event: PointerEvent): void {
    const { px, py } = local(event);
    if (drag) {
      drag = { ...drag, x1: px, y1: py };
      return;
    }
    hover = nearest(px, py);
  }

  function down(event: PointerEvent): void {
    if (event.button !== 0) return;
    const { px, py } = local(event);
    drag = { x0: px, y0: py, x1: px, y1: py };
    svg!.setPointerCapture(event.pointerId);
  }

  function up(event: PointerEvent): void {
    if (!drag) return;
    const moved = Math.abs(drag.x1 - drag.x0) + Math.abs(drag.y1 - drag.y0);
    if (moved < 6) {
      const { px, py } = local(event);
      const hit = nearest(px, py);
      if (hit) onOpen(hit.id);
    } else {
      selection = {
        fromUs: usAt(Math.min(drag.x0, drag.x1)),
        toUs: usAt(Math.max(drag.x0, drag.x1)),
        minMs: msAt(Math.max(drag.y0, drag.y1)),
        maxMs: msAt(Math.min(drag.y0, drag.y1)),
      };
    }
    drag = null;
  }

  function inSelection(p: ScatterPoint): boolean {
    if (!selection) return true;
    return (
      p.t_us >= selection.fromUs &&
      p.t_us <= selection.toUs &&
      p.ms >= selection.minMs &&
      p.ms <= selection.maxMs
    );
  }
</script>

<div class="relative w-full select-none" style:height={`${height}px`} bind:clientWidth={width}>
  {#if width > 0}
    <svg
      bind:this={svg}
      {width}
      {height}
      role="img"
      aria-label={label}
      class="block cursor-crosshair overflow-visible"
      onpointermove={move}
      onpointerdown={down}
      onpointerup={up}
      onpointerleave={() => (hover = null)}
    >
      {#each yTicks as tick (tick)}
        <line
          x1={PAD_L}
          x2={PAD_L + plotW}
          y1={y(tick)}
          y2={y(tick)}
          class="stroke-border"
          stroke-dasharray="2 4"
        />
        <text
          x={PAD_L - 8}
          y={y(tick)}
          text-anchor="end"
          dominant-baseline="central"
          class="tabular fill-subtle text-[10px]"
        >
          {formatDuration(tick)}
        </text>
      {/each}
      {#each xTicks as tick, i (i)}
        <text
          x={x(tick)}
          y={height - 6}
          text-anchor={i === 0 ? "start" : i === xTicks.length - 1 ? "end" : "middle"}
          class="tabular fill-subtle text-[10px]"
        >
          {timeLabel(tick)}
        </text>
      {/each}

      {#if selection}
        <rect
          x={x(selection.fromUs)}
          y={y(selection.maxMs)}
          width={Math.max(1, x(selection.toUs) - x(selection.fromUs))}
          height={Math.max(1, y(selection.minMs) - y(selection.maxMs))}
          rx="4"
          class="fill-primary/8 stroke-primary/50"
          stroke-dasharray="4 3"
        />
      {/if}

      {#each points as p, i (p.id)}
        {@const active = inSelection(p)}
        {#if p.error}
          <!-- Failed requests are diamonds, so outcome never rests on colour alone. -->
          {@const r = hover?.id === p.id ? 6.5 : 4.5}
          <path
            class="dot fill-destructive"
            style:animation-delay={`${Math.min(i, 200) * 3}ms`}
            d={`M${x(p.t_us)},${y(p.ms) - r}l${r},${r}l${-r},${r}l${-r},${-r}z`}
            opacity={active ? 0.9 : 0.15}
          />
        {:else}
          <circle
            class="dot fill-chart-1"
            style:animation-delay={`${Math.min(i, 200) * 3}ms`}
            cx={x(p.t_us)}
            cy={y(p.ms)}
            r={hover?.id === p.id ? 5.5 : 3.25}
            opacity={active ? 0.7 : 0.15}
          />
        {/if}
      {/each}
      {#if hover}
        <circle
          cx={x(hover.t_us)}
          cy={y(hover.ms)}
          r="9"
          fill="none"
          class={hover.error ? "stroke-destructive/50" : "stroke-chart-1/50"}
          stroke-width="1.5"
        />
      {/if}

      {#if drag}
        <rect
          x={Math.min(drag.x0, drag.x1)}
          y={Math.min(drag.y0, drag.y1)}
          width={Math.abs(drag.x1 - drag.x0)}
          height={Math.abs(drag.y1 - drag.y0)}
          rx="4"
          class="fill-primary/10 stroke-primary/60"
        />
      {/if}
    </svg>
    {#if hover && !drag}
      {@const left = x(hover.t_us)}
      <div
        class={[
          "pointer-events-none absolute z-10 max-w-64 rounded-lg border bg-popover/95 px-3 py-2 text-xs shadow-float backdrop-blur-sm",
          left > width / 2 && "-translate-x-full",
        ]}
        style:left={`${left > width / 2 ? left - 14 : left + 14}px`}
        style:top={`${Math.max(0, y(hover.ms) - 30)}px`}
      >
        <p class="truncate font-medium">{hover.title}</p>
        <p class="truncate text-muted-foreground">{hover.subtitle}</p>
        <p class="tabular mt-1 flex gap-3">
          <span class={hover.error ? "text-destructive" : ""}>{formatDuration(hover.ms)}</span>
          <span class="text-muted-foreground">{timeLabel(hover.t_us)}</span>
        </p>
      </div>
    {/if}
  {/if}
</div>

<style>
  .dot {
    transition: r 120ms ease;
    animation: pop 420ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes pop {
    from {
      opacity: 0;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .dot {
      animation: none;
    }
  }
</style>
