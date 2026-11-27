<script lang="ts">
  import { smoothPath } from "./scale";

  let {
    values,
    color = "chart-1",
    width = 96,
    height = 24,
    kind = "area",
    label,
  }: {
    values: (number | null)[];
    /** Theme token. */
    color?: string;
    width?: number;
    height?: number;
    kind?: "area" | "bars";
    label: string;
  } = $props();

  const uid = $props.id();
  const max = $derived(Math.max(0, ...values.map((v) => v ?? 0)));
  const has = $derived(max > 0);
  const step = $derived(values.length > 1 ? width / (values.length - 1) : width);

  function y(v: number): number {
    return 2 + (height - 4) * (1 - v / (max || 1));
  }

  const points = $derived(values.map((v, i) => (v === null ? null : ([i * step, y(v)] as const))));
  const line = $derived(smoothPath(points));
  const area = $derived(smoothPath(points, height));
  const last = $derived.by(() => {
    for (let i = values.length - 1; i >= 0; i -= 1) {
      const v = values[i];
      if (v !== null && v !== undefined) return { x: i * step, y: y(v) };
    }
    return null;
  });
  const barW = $derived(Math.max(1, width / Math.max(1, values.length) - 1));
</script>

<svg {width} {height} role="img" aria-label={label} class="block overflow-visible">
  {#if !has}
    <line
      x1="0"
      x2={width}
      y1={height - 1.5}
      y2={height - 1.5}
      class="stroke-border"
      stroke-dasharray="2 3"
    />
  {:else if kind === "bars"}
    {#each values as v, i (i)}
      {#if v}
        {@const top = y(v)}
        <rect
          x={(i * width) / values.length}
          y={top}
          width={barW}
          height={height - top}
          rx="0.75"
          style:fill={`var(--${color})`}
          opacity="0.85"
        />
      {/if}
    {/each}
  {:else}
    <defs>
      <linearGradient id={`spark-${uid}`} x1="0" x2="0" y1="0" y2="1">
        <stop offset="0%" style:stop-color={`var(--${color})`} stop-opacity="0.25" />
        <stop offset="100%" style:stop-color={`var(--${color})`} stop-opacity="0" />
      </linearGradient>
    </defs>
    <path d={area} fill={`url(#spark-${uid})`} />
    <path
      d={line}
      fill="none"
      style:stroke={`var(--${color})`}
      stroke-width="1.4"
      stroke-linejoin="round"
    />
    {#if last}
      <circle cx={last.x} cy={last.y} r="2" style:fill={`var(--${color})`} />
    {/if}
  {/if}
</svg>
