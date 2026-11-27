<script lang="ts">
  import ArrowLeft from "@lucide/svelte/icons/arrow-left";
  import X from "@lucide/svelte/icons/x";
  import { Button } from "$lib/components/ui/button";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import Histogram from "$lib/components/charts/Histogram.svelte";
  import { api } from "$lib/api";
  import { formatCompact, formatDuration } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import RedCharts from "../RedCharts.svelte";
  import Panel from "../Panel.svelte";
  import Stat from "../Stat.svelte";
  import Empty from "../Empty.svelte";
  import SortHead from "../SortHead.svelte";
  import DependencyFlow from "../DependencyFlow.svelte";
  import { Sorter } from "../sort.svelte";
  import { apm, perMinute, rangeQuery } from "../apm.svelte";
  import { health, pct } from "../health";
  import {
    serviceTone,
    type ErrorGroup,
    type MapEdge,
    type TimeSeries,
    type TraceSummary,
  } from "../types";

  let { service }: { service: string } = $props();

  let operation = $state("");
  let data = $state<TimeSeries | null>(null);
  let all = $state<TimeSeries | null>(null);
  let edges = $state<MapEdge[]>([]);
  let traces = $state<TraceSummary[]>([]);
  let errors = $state<ErrorGroup[]>([]);
  let failure = $state("");

  // The operation list always covers the whole service; the charts follow the
  // selected operation.
  $effect(() => {
    void apm.tick;
    const range = rangeQuery();
    const svc = encodeURIComponent(service);
    failure = "";
    Promise.all([
      api<TimeSeries>(`/v1/apm/timeseries?${range}&buckets=48&service=${svc}`),
      api<{ edges: MapEdge[] }>("/v1/apm/service-map"),
      api<{ traces: TraceSummary[] }>(`/v1/apm/traces?${range}&service=${svc}&limit=200`),
      api<{ errors: ErrorGroup[] }>("/v1/apm/errors"),
    ])
      .then(([ts, map, tr, er]) => {
        all = ts;
        edges = map.edges;
        traces = tr.traces;
        errors = er.errors.filter((e) => e.service === service);
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load the service.";
      });
  });

  $effect(() => {
    void apm.tick;
    const range = rangeQuery();
    if (!operation) {
      data = all;
      return;
    }
    const svc = encodeURIComponent(service);
    const op = encodeURIComponent(operation);
    api<TimeSeries>(`/v1/apm/timeseries?${range}&buckets=48&service=${svc}&operation=${op}`)
      .then((ts) => (data = ts))
      .catch(() => undefined);
  });

  type Col = "operation" | "rate" | "errors" | "p50" | "p95" | "p99" | "share";
  const sorter = new Sorter<Col>("share");
  const operations = $derived.by(() => {
    if (!all) return [];
    const minutes = (all.end_us - all.start_us) / 60_000_000;
    return sorter.apply(
      all.operations.map((o) => ({ ...o, rate: o.requests / Math.max(1, minutes) })),
      (row, key) => {
        switch (key) {
          case "operation":
            return row.operation;
          case "rate":
            return row.rate;
          case "errors":
            return row.requests ? row.errors / row.requests : 0;
          case "p50":
            return row.p50_ms;
          case "p95":
            return row.p95_ms;
          case "p99":
            return row.p99_ms;
          case "share":
            return row.time_share_pct;
        }
      },
    );
  });

  const slowest = $derived([...traces].sort((a, b) => b.duration_ms - a.duration_ms).slice(0, 8));
  const slowMax = $derived(Math.max(1, ...slowest.map((t) => t.duration_ms)));
  const verdict = $derived(all ? health(all.totals.requests, all.totals.errors) : null);
</script>

<div class="flex flex-wrap items-center gap-3">
  <Button
    variant="ghost"
    size="sm"
    class="-ms-2 h-8 text-muted-foreground"
    onclick={() => apm.go("services")}
  >
    <ArrowLeft />Services
  </Button>
  <span class="text-subtle">/</span>
  <span class="flex items-center gap-2 text-base font-semibold tracking-tight">
    <span class={["size-2.5 rounded-full", serviceTone(service).dot]}></span>{service}
  </span>
  {#if verdict}<StatusBadge status={verdict.status} label={verdict.label} />{/if}
  {#if operation}
    <span
      class="inline-flex h-7 items-center gap-1.5 rounded-md border bg-card ps-2.5 pe-1 text-xs shadow-panel"
    >
      <span class="text-muted-foreground">Endpoint</span>
      <span class="max-w-72 truncate font-medium">{operation}</span>
      <button
        type="button"
        class="grid size-5 place-items-center rounded text-muted-foreground hover:bg-muted hover:text-foreground"
        aria-label="Show all endpoints"
        onclick={() => (operation = "")}
      >
        <X class="size-3.5" />
      </button>
    </span>
  {/if}
</div>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !data || !all}
  <div class="grid gap-3 lg:grid-cols-3">
    {#each [0, 1, 2] as i (i)}<Skeleton class="h-56 rounded-xl" />{/each}
  </div>
  <div class="grid gap-3 lg:grid-cols-2">
    <Skeleton class="h-60 rounded-xl" /><Skeleton class="h-60 rounded-xl" />
  </div>
{:else if !all.totals.requests}
  <Panel>
    <Empty
      art="telemetry"
      title={`No requests to ${service} in this window`}
      description="Widen the time range, or check that the service is still sending spans."
    />
  </Panel>
{:else}
  <div class="flex flex-wrap gap-x-10 gap-y-3 px-1">
    <Stat
      label="Throughput"
      value={`${formatCompact(Math.round(perMinute(data.totals.requests, data.end_us - data.start_us)))}/min`}
      hint={`${formatCompact(data.totals.requests)} requests`}
    />
    <Stat
      label="Error rate"
      value={pct(data.totals.errors, data.totals.requests)}
      hint={`${formatCompact(data.totals.errors)} failed`}
      tone={data.totals.errors / Math.max(1, data.totals.requests) >= 0.05 ? "error" : "default"}
    />
    <Stat
      label="p50"
      value={data.totals.p50_ms === null ? "—" : formatDuration(data.totals.p50_ms)}
    />
    <Stat
      label="p95"
      value={data.totals.p95_ms === null ? "—" : formatDuration(data.totals.p95_ms)}
    />
    <Stat
      label="p99"
      value={data.totals.p99_ms === null ? "—" : formatDuration(data.totals.p99_ms)}
    />
  </div>

  {#if data.truncated}
    <p class="px-1 text-2xs text-muted-foreground">
      This window holds more spans than one view aggregates, so figures cover the first 200,000.
      Pick a shorter range for exact numbers.
    </p>
  {/if}

  <RedCharts {data} onSelect={(from, to) => apm.exploreWindow(from, to, service)} />

  <div class="grid gap-3 xl:grid-cols-2">
    <Panel title="Latency distribution" subtitle="How many requests took how long">
      <Histogram
        label="Latency distribution"
        bins={data.histogram}
        markers={[
          { label: "p50", ms: data.totals.p50_ms },
          { label: "p95", ms: data.totals.p95_ms },
          { label: "p99", ms: data.totals.p99_ms },
        ]}
      />
    </Panel>
    <Panel title="Dependencies" subtitle="Callers on the left, calls on the right">
      <DependencyFlow {service} {edges} onSelect={(id) => apm.go("services", id)} />
    </Panel>
  </div>

  <Panel title="Endpoints" subtitle="Select one to focus the charts above" flush>
    <div class="overflow-x-auto">
      <table class="w-full min-w-[52rem] text-[0.8125rem]">
        <thead class="border-y bg-muted/40">
          <tr>
            <SortHead {sorter} column="operation" label="Endpoint" class="ps-4" />
            <SortHead {sorter} column="rate" label="Requests / min" numeric />
            <SortHead {sorter} column="errors" label="Error rate" numeric />
            <SortHead {sorter} column="p50" label="p50" numeric />
            <SortHead {sorter} column="p95" label="p95" numeric />
            <SortHead {sorter} column="p99" label="p99" numeric />
            <SortHead {sorter} column="share" label="Time spent" class="pe-4" />
          </tr>
        </thead>
        <tbody class="divide-y">
          {#each operations as op (op.operation)}
            <tr
              class={[
                "cursor-pointer transition-colors hover:bg-muted/50",
                operation === op.operation && "bg-accent/50 hover:bg-accent/60",
              ]}
              onclick={() => (operation = operation === op.operation ? "" : op.operation)}
            >
              <td class="max-w-96 py-2.5 ps-4 pe-3">
                <span class="block truncate font-medium" title={op.operation}>{op.operation}</span>
                <span class="text-2xs text-muted-foreground">
                  {op.kind.toLowerCase() || "span"}
                </span>
              </td>
              <td class="tabular px-3 py-2.5 text-right">
                {formatCompact(Math.round(op.rate * 10) / 10)}
              </td>
              <td
                class={[
                  "tabular px-3 py-2.5 text-right",
                  op.errors / Math.max(1, op.requests) >= 0.05 && "font-medium text-destructive",
                ]}
              >
                {pct(op.errors, op.requests)}
              </td>
              <td class="tabular px-3 py-2.5 text-right text-muted-foreground">
                {op.p50_ms === null ? "—" : formatDuration(op.p50_ms)}
              </td>
              <td class="tabular px-3 py-2.5 text-right">
                {op.p95_ms === null ? "—" : formatDuration(op.p95_ms)}
              </td>
              <td class="tabular px-3 py-2.5 text-right text-muted-foreground">
                {op.p99_ms === null ? "—" : formatDuration(op.p99_ms)}
              </td>
              <td class="px-3 py-2.5 pe-4">
                <span class="flex items-center gap-2">
                  <span class="h-1.5 w-28 overflow-hidden rounded-full bg-muted">
                    <span
                      class="block h-full rounded-full bg-chart-1 transition-[width] duration-500"
                      style:width={`${Math.max(1, op.time_share_pct)}%`}
                    ></span>
                  </span>
                  <span class="tabular w-10 text-xs text-muted-foreground">
                    {op.time_share_pct < 1 ? "< 1" : Math.round(op.time_share_pct)}%
                  </span>
                </span>
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  </Panel>

  <div class="grid gap-3 xl:grid-cols-2">
    <Panel title="Slowest traces" subtitle="In this window" flush>
      {#if slowest.length}
        <ul class="divide-y border-t">
          {#each slowest as trace (trace.trace_id)}
            <li>
              <button
                type="button"
                class="grid w-full grid-cols-[1fr_9rem_4.5rem] items-center gap-3 px-4 py-2 text-left text-[0.8125rem] transition-colors hover:bg-muted/50"
                onclick={() => apm.openTrace(trace.trace_id)}
              >
                <span class="min-w-0">
                  <span class="block truncate font-medium">{trace.root_operation}</span>
                  <span class="text-2xs text-muted-foreground">
                    {trace.span_count} spans · {relativeTime(trace.start_time_us)}
                  </span>
                </span>
                <span class="h-1.5 overflow-hidden rounded-full bg-muted">
                  <span
                    class={[
                      "block h-full rounded-full",
                      trace.status === "ERROR" ? "bg-destructive" : "bg-chart-4",
                    ]}
                    style:width={`${(trace.duration_ms / slowMax) * 100}%`}
                  ></span>
                </span>
                <span
                  class={[
                    "tabular text-right text-xs",
                    trace.status === "ERROR" && "text-destructive",
                  ]}
                >
                  {formatDuration(trace.duration_ms)}
                </span>
              </button>
            </li>
          {/each}
        </ul>
      {:else}
        <p class="border-t px-4 py-8 text-center text-[0.8125rem] text-muted-foreground">
          No traces in this window.
        </p>
      {/if}
    </Panel>
    <Panel title="Errors" subtitle="Grouped by cause" flush>
      {#if errors.length}
        <ul class="divide-y border-t">
          {#each errors.slice(0, 8) as group (group.fingerprint)}
            <li>
              <button
                type="button"
                class="flex w-full items-center gap-3 px-4 py-2 text-left text-[0.8125rem] transition-colors hover:bg-muted/50"
                onclick={() => apm.go("errors", group.fingerprint)}
              >
                <span class="min-w-0 flex-1">
                  <span class="block truncate font-medium">{group.error_type}</span>
                  <span class="block truncate text-2xs text-muted-foreground">{group.message}</span>
                </span>
                <span class="tabular text-xs">{formatCompact(group.occurrences)}×</span>
                <span class="w-20 text-right text-2xs text-muted-foreground">
                  {relativeTime(group.last_seen_us)}
                </span>
              </button>
            </li>
          {/each}
        </ul>
      {:else}
        <p class="border-t px-4 py-8 text-center text-[0.8125rem] text-muted-foreground">
          No errors recorded for this service.
        </p>
      {/if}
    </Panel>
  </div>
{/if}
