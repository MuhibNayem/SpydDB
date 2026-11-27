<script lang="ts">
  import TimeChart from "$lib/components/charts/TimeChart.svelte";
  import { formatCompact, formatDuration } from "$lib/format";
  import Panel from "./Panel.svelte";
  import { apm, bucketLabel, perMinute, timeLabel } from "./apm.svelte";
  import type { TimeSeries } from "./types";

  // Rate, errors and duration over the window, one chart each, sharing a
  // crosshair. Dragging across any of them narrows the trace explorer.
  let { data, onSelect }: { data: TimeSeries; onSelect?: (from: number, to: number) => void } =
    $props();

  const times = $derived(data.series.map((b) => b.t_us));
  const ok = $derived(data.series.map((b) => perMinute(b.requests - b.errors, data.bucket_us)));
  const failed = $derived(data.series.map((b) => perMinute(b.errors, data.bucket_us)));
  const errorRate = $derived(
    data.series.map((b) => (b.requests ? (b.errors / b.requests) * 100 : null)),
  );
  const tl = (us: number): string => timeLabel(us, apm.range);
  const rate = (v: number): string =>
    v === 0 ? "0" : v < 10 ? v.toFixed(1) : formatCompact(Math.round(v));
</script>

<div class="grid gap-3 lg:grid-cols-3">
  <Panel title="Requests" subtitle="Per minute, split by outcome">
    <TimeChart
      label="Requests per minute"
      {times}
      bucketUs={data.bucket_us}
      stacked
      series={[
        { label: "Succeeded", values: ok, color: "chart-1", kind: "bar" },
        { label: "Failed", values: failed, color: "destructive", kind: "bar" },
      ]}
      format={rate}
      timeLabel={tl}
      tooltipTime={bucketLabel}
      bind:hoverUs={apm.hoverUs}
      {onSelect}
    />
  </Panel>
  <Panel title="Error rate" subtitle="Share of requests that failed">
    <TimeChart
      label="Error rate"
      {times}
      bucketUs={data.bucket_us}
      series={[{ label: "Error rate", values: errorRate, color: "destructive", kind: "area" }]}
      format={(v) => `${v < 10 ? v.toFixed(1) : Math.round(v)}%`}
      timeLabel={tl}
      tooltipTime={bucketLabel}
      bind:hoverUs={apm.hoverUs}
      {onSelect}
    />
  </Panel>
  <Panel title="Latency" subtitle="p50, p95 and p99">
    <TimeChart
      label="Latency percentiles"
      {times}
      bucketUs={data.bucket_us}
      series={[
        {
          label: "p99",
          values: data.series.map((b) => b.p99_ms),
          color: "chart-3",
          kind: "line",
          dashed: true,
        },
        { label: "p95", values: data.series.map((b) => b.p95_ms), color: "chart-4", kind: "line" },
        { label: "p50", values: data.series.map((b) => b.p50_ms), color: "chart-1", kind: "area" },
      ]}
      format={(v) => (v === 0 ? "0" : formatDuration(v))}
      timeLabel={tl}
      tooltipTime={bucketLabel}
      bind:hoverUs={apm.hoverUs}
      {onSelect}
    />
  </Panel>
</div>
