<script lang="ts">
  import Search from "@lucide/svelte/icons/search";
  import ChevronRight from "@lucide/svelte/icons/chevron-right";
  import { Input } from "$lib/components/ui/input";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import Sparkline from "$lib/components/charts/Sparkline.svelte";
  import { api } from "$lib/api";
  import { formatCompact, formatDuration } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import RedCharts from "../RedCharts.svelte";
  import Panel from "../Panel.svelte";
  import Stat from "../Stat.svelte";
  import Empty from "../Empty.svelte";
  import SortHead from "../SortHead.svelte";
  import { Sorter } from "../sort.svelte";
  import { apm, perMinute, rangeQuery } from "../apm.svelte";
  import { health, pct } from "../health";
  import { serviceTone, type ServiceSummary, type TimeSeries } from "../types";

  let data = $state<TimeSeries | null>(null);
  let lastSeen = $state<Map<string, number>>(new Map());
  let failure = $state("");
  let query = $state("");

  $effect(() => {
    void apm.tick;
    const range = rangeQuery();
    failure = "";
    Promise.all([
      api<TimeSeries>(`/v1/apm/timeseries?${range}&buckets=48`),
      api<{ services: ServiceSummary[] }>("/v1/apm/services"),
    ])
      .then(([ts, s]) => {
        data = ts;
        lastSeen = new Map(s.services.map((entry) => [entry.service, entry.last_seen_us]));
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load services.";
      });
  });

  type Col = "service" | "health" | "rate" | "errors" | "p50" | "p95" | "p99";
  const sorter = new Sorter<Col>("rate");

  const rows = $derived.by(() => {
    if (!data) return [];
    const minutes = (data.end_us - data.start_us) / 60_000_000;
    const needle = query.trim().toLowerCase();
    const list = data.services
      .filter((s) => s.totals.requests > 0)
      .filter((s) => !needle || s.service.toLowerCase().includes(needle))
      .map((s) => ({
        ...s,
        rate: s.totals.requests / Math.max(1, minutes),
        errorPct: s.totals.requests ? s.totals.errors / s.totals.requests : 0,
        healthRank: s.totals.requests ? s.totals.errors / s.totals.requests : -1,
      }));
    return sorter.apply(list, (row, key) => {
      switch (key) {
        case "service":
          return row.service;
        case "health":
        case "errors":
          return row.healthRank;
        case "rate":
          return row.rate;
        case "p50":
          return row.totals.p50_ms;
        case "p95":
          return row.totals.p95_ms;
        case "p99":
          return row.totals.p99_ms;
      }
    });
  });

  function select(from: number, to: number): void {
    apm.exploreWindow(from, to);
  }
</script>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !data}
  <div class="grid gap-3 lg:grid-cols-3">
    {#each [0, 1, 2] as i (i)}<Skeleton class="h-56 rounded-xl" />{/each}
  </div>
  <Skeleton class="h-72 rounded-xl" />
{:else if !data.totals.requests && !data.services.length}
  <Panel>
    <Empty
      art="telemetry"
      title="No requests in this window"
      description="Point an OpenTelemetry exporter at this server's /v1/traces endpoint, or widen the time range."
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
      label="p95 latency"
      value={data.totals.p95_ms === null ? "—" : formatDuration(data.totals.p95_ms)}
      hint={data.totals.p50_ms === null ? undefined : `p50 ${formatDuration(data.totals.p50_ms)}`}
    />
  </div>

  {#if data.truncated}
    <p class="px-1 text-2xs text-muted-foreground">
      This window holds more spans than one view aggregates, so figures cover the first 200,000.
      Pick a shorter range for exact numbers.
    </p>
  {/if}

  <RedCharts {data} onSelect={select} />

  <Panel
    title="Services"
    subtitle="Select a service for its endpoints, dependencies and latency"
    flush
  >
    {#snippet actions()}
      <div class="relative">
        <Search
          class="pointer-events-none absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2 text-muted-foreground"
        />
        <Input
          bind:value={query}
          placeholder="Find a service"
          class="h-8 w-52 ps-8 text-[0.8125rem]"
        />
      </div>
    {/snippet}
    <div class="overflow-x-auto">
      <table class="w-full min-w-[56rem] text-[0.8125rem]">
        <thead class="border-y bg-muted/40">
          <tr>
            <SortHead {sorter} column="service" label="Service" class="ps-4" />
            <SortHead {sorter} column="health" label="Health" />
            <SortHead {sorter} column="rate" label="Requests / min" numeric />
            <SortHead {sorter} column="errors" label="Error rate" numeric />
            <SortHead {sorter} column="p50" label="p50" numeric />
            <SortHead {sorter} column="p95" label="p95" numeric />
            <SortHead {sorter} column="p99" label="p99" numeric />
            <th class="px-3 py-2 text-left text-2xs font-normal text-muted-foreground">
              Last seen
            </th>
            <th class="w-8"></th>
          </tr>
        </thead>
        <tbody class="divide-y">
          {#each rows as row (row.service)}
            {@const verdict = health(row.totals.requests, row.totals.errors)}
            <tr
              class="group/row cursor-pointer transition-colors hover:bg-muted/50"
              onclick={() => apm.go("services", row.service)}
            >
              <td class="py-2.5 ps-4 pe-3">
                <a
                  href={`/studio/apm/services/${encodeURIComponent(row.service)}`}
                  class="inline-flex items-center gap-2 font-medium outline-none focus-visible:underline"
                  onclick={(event) => (event.preventDefault(), apm.go("services", row.service))}
                >
                  <span class={["size-2 rounded-full", serviceTone(row.service).dot]}></span>
                  {row.service}
                </a>
              </td>
              <td class="px-3 py-2.5">
                <StatusBadge status={verdict.status} label={verdict.label} />
              </td>
              <td class="px-3 py-2.5">
                <span class="flex items-center justify-end gap-3">
                  <Sparkline
                    values={row.requests}
                    color="chart-1"
                    label={`${row.service} requests`}
                  />
                  <span class="tabular w-14 text-right whitespace-nowrap">
                    {formatCompact(Math.round(row.rate))}
                  </span>
                </span>
              </td>
              <td class="px-3 py-2.5">
                <span class="flex items-center justify-end gap-3">
                  <Sparkline
                    values={row.errors}
                    color="destructive"
                    kind="bars"
                    width={72}
                    label={`${row.service} errors`}
                  />
                  <span
                    class={[
                      "tabular w-14 text-right whitespace-nowrap",
                      row.errorPct >= 0.05 && "font-medium text-destructive",
                    ]}
                  >
                    {pct(row.totals.errors, row.totals.requests)}
                  </span>
                </span>
              </td>
              <td class="tabular px-3 py-2.5 text-right text-muted-foreground">
                {row.totals.p50_ms === null ? "—" : formatDuration(row.totals.p50_ms)}
              </td>
              <td class="px-3 py-2.5">
                <span class="flex items-center justify-end gap-3">
                  <Sparkline
                    values={row.p95_ms}
                    color="chart-4"
                    width={72}
                    label={`${row.service} p95 latency`}
                  />
                  <span class="tabular w-20 text-right whitespace-nowrap">
                    {row.totals.p95_ms === null ? "—" : formatDuration(row.totals.p95_ms)}
                  </span>
                </span>
              </td>
              <td class="tabular px-3 py-2.5 text-right text-muted-foreground">
                {row.totals.p99_ms === null ? "—" : formatDuration(row.totals.p99_ms)}
              </td>
              <td class="px-3 py-2.5 text-xs whitespace-nowrap text-muted-foreground">
                {relativeTime(lastSeen.get(row.service))}
              </td>
              <td class="pe-3 text-muted-foreground">
                <ChevronRight
                  class="size-4 -translate-x-1 opacity-0 transition-all group-hover/row:translate-x-0 group-hover/row:opacity-100"
                />
              </td>
            </tr>
          {:else}
            <tr>
              <td colspan="9" class="py-10 text-center text-[0.8125rem] text-muted-foreground">
                No service matches “{query}”.
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  </Panel>
{/if}
