<script lang="ts">
  import Search from "@lucide/svelte/icons/search";
  import X from "@lucide/svelte/icons/x";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import { Input } from "$lib/components/ui/input";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import Choice from "$lib/components/common/Choice.svelte";
  import Scatter, { type Box } from "$lib/components/charts/Scatter.svelte";
  import { api } from "$lib/api";
  import { formatCompact, formatDuration } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import Panel from "../Panel.svelte";
  import Empty from "../Empty.svelte";
  import SortHead from "../SortHead.svelte";
  import { Sorter } from "../sort.svelte";
  import { RANGES, apm, rangeQuery, shortId, timeLabel } from "../apm.svelte";
  import { serviceTone, type ServiceSummary, type TraceSummary } from "../types";

  let traces = $state<TraceSummary[] | null>(null);
  let services = $state<string[]>([]);
  let failure = $state("");
  let service = $state(apm.traceService);
  let status = $state("all");
  let minMs = $state("");
  let text = $state("");
  let span = $state<{ start: number; end: number }>({ start: 0, end: 0 });

  // A window brushed on another screen becomes the starting selection here.
  let selection = $state<Box | null>(
    apm.traceWindow
      ? { fromUs: apm.traceWindow.from, toUs: apm.traceWindow.to, minMs: 0, maxMs: Infinity }
      : null,
  );
  // Hand-offs apply once; later visits start unfiltered.
  apm.traceWindow = null;
  apm.traceService = "";

  $effect(() => {
    void apm.tick;
    const params = [rangeQuery(), "limit=1000"];
    if (service) params.push(`service=${encodeURIComponent(service)}`);
    if (status === "error") params.push("status=ERROR");
    const seconds = RANGES.find((r) => r.value === apm.range)?.seconds ?? 3600;
    failure = "";
    Promise.all([
      api<{ traces: TraceSummary[] }>(`/v1/apm/traces?${params.join("&")}`),
      api<{ services: ServiceSummary[] }>("/v1/apm/services"),
    ])
      .then(([t, s]) => {
        traces = t.traces;
        services = s.services.map((entry) => entry.service);
        const end = Date.now() * 1000;
        // When the list is capped, the axis covers only what was returned, so an
        // empty stretch never reads as "no traffic".
        const capped = t.traces.length >= 1000;
        const oldest = Math.min(...t.traces.map((trace) => trace.start_time_us));
        span = {
          start: capped && Number.isFinite(oldest) ? oldest : end - seconds * 1_000_000,
          end,
        };
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load traces.";
      });
  });

  const min = $derived(Number(minMs) > 0 ? Number(minMs) : 0);
  const needle = $derived(text.trim().toLowerCase());
  const visible = $derived(
    (traces ?? []).filter(
      (t) =>
        t.duration_ms >= min &&
        (!needle ||
          t.root_operation.toLowerCase().includes(needle) ||
          t.trace_id.startsWith(needle)),
    ),
  );
  const points = $derived(
    visible.map((t) => ({
      id: t.trace_id,
      t_us: t.start_time_us,
      ms: t.duration_ms,
      error: t.status === "ERROR",
      title: t.root_operation,
      subtitle: t.root_service,
    })),
  );

  type Col = "operation" | "duration" | "spans" | "started";
  const sorter = new Sorter<Col>("started");
  const listed = $derived(
    sorter.apply(
      visible.filter(
        (t) =>
          !selection ||
          (t.start_time_us >= selection.fromUs &&
            t.start_time_us <= selection.toUs &&
            t.duration_ms >= selection.minMs &&
            t.duration_ms <= selection.maxMs),
      ),
      (row, key) => {
        switch (key) {
          case "operation":
            return row.root_operation;
          case "duration":
            return row.duration_ms;
          case "spans":
            return row.span_count;
          case "started":
            return row.start_time_us;
        }
      },
    ),
  );
  const shown = $derived(listed.slice(0, 200));
  const maxDuration = $derived(Math.max(1, ...listed.map((t) => t.duration_ms)));
  const errorCount = $derived(visible.filter((t) => t.status === "ERROR").length);
  const tl = (us: number): string => timeLabel(us, apm.range);

  const serviceOptions = $derived([
    { value: "", label: "All services" },
    ...services.map((s) => ({ value: s, label: s })),
  ]);

  function describe(box: Box): string {
    const span = `${tl(box.fromUs)} – ${tl(box.toUs)}`;
    if (box.minMs <= 0 && !Number.isFinite(box.maxMs)) return span;
    return `${span}, ${formatDuration(box.minMs)} – ${formatDuration(box.maxMs)}`;
  }
</script>

<div class="flex flex-wrap items-center gap-2">
  <div class="relative">
    <Search
      class="pointer-events-none absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2 text-muted-foreground"
    />
    <Input
      bind:value={text}
      placeholder="Endpoint or trace ID"
      class="h-8 w-60 ps-8 text-[0.8125rem]"
    />
  </div>
  <div class="w-48">
    <Choice bind:value={service} options={serviceOptions} label="Service" class="h-8" />
  </div>
  <ToggleGroup.Root
    type="single"
    variant="outline"
    size="sm"
    value={status}
    onValueChange={(next) => next && (status = next)}
    aria-label="Outcome"
  >
    <ToggleGroup.Item value="all" class="px-3 text-xs">All</ToggleGroup.Item>
    <ToggleGroup.Item value="error" class="px-3 text-xs">Failed</ToggleGroup.Item>
  </ToggleGroup.Root>
  <label class="flex items-center gap-2 text-xs text-muted-foreground">
    Slower than
    <Input bind:value={minMs} inputmode="numeric" placeholder="0" class="h-8 w-20" />
    ms
  </label>
  {#if service || status !== "all" || minMs || text}
    <button
      type="button"
      class="inline-flex h-8 items-center gap-1 rounded-md px-2 text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
      onclick={() => ((service = ""), (status = "all"), (minMs = ""), (text = ""))}
    >
      <X class="size-3.5" />Clear
    </button>
  {/if}
</div>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !traces}
  <Skeleton class="h-72 rounded-xl" />
  <Skeleton class="h-96 rounded-xl" />
{:else if !traces.length}
  <Panel>
    <Empty
      art="traces"
      title="No traces in this window"
      description="Change the filters or widen the time range. New traces appear as spans arrive."
    />
  </Panel>
{:else}
  <Panel
    title="Duration over time"
    subtitle={`${traces.length >= 1000 ? "Latest " : ""}${formatCompact(visible.length)} traces · ${formatCompact(errorCount)} failed · drag to select, click a dot to open`}
  >
    {#snippet actions()}
      {#if selection}
        <span
          class="inline-flex h-7 items-center gap-1.5 rounded-md border bg-card ps-2.5 pe-1 text-xs"
        >
          <span class="tabular">{describe(selection)}</span>
          <button
            type="button"
            class="grid size-5 place-items-center rounded text-muted-foreground hover:bg-muted hover:text-foreground"
            aria-label="Clear selection"
            onclick={() => (selection = null)}
          >
            <X class="size-3.5" />
          </button>
        </span>
      {/if}
    {/snippet}
    <Scatter
      label="Trace duration over time"
      {points}
      startUs={span.start}
      endUs={span.end}
      timeLabel={tl}
      bind:selection
      onOpen={(id) => apm.openTrace(id)}
    />
  </Panel>

  <Panel flush>
    <div class="overflow-x-auto">
      <table class="w-full min-w-[56rem] text-[0.8125rem]">
        <thead class="border-b bg-muted/40">
          <tr>
            <SortHead {sorter} column="operation" label="Endpoint" class="ps-4" />
            <th class="px-3 py-2 text-left text-2xs font-normal text-muted-foreground">Services</th>
            <SortHead {sorter} column="duration" label="Duration" />
            <SortHead {sorter} column="spans" label="Spans" numeric />
            <th class="px-3 py-2 text-left text-2xs font-normal text-muted-foreground">Outcome</th>
            <SortHead {sorter} column="started" label="Started" />
            <th class="px-3 py-2 pe-4 text-left text-2xs font-normal text-muted-foreground">
              Trace
            </th>
          </tr>
        </thead>
        <tbody class="divide-y">
          {#each shown as trace (trace.trace_id)}
            {@const failed = trace.status === "ERROR"}
            <tr
              class="cursor-pointer transition-colors hover:bg-muted/50"
              onclick={() => apm.openTrace(trace.trace_id)}
            >
              <td class="max-w-80 py-2 ps-4 pe-3">
                <span class="block truncate font-medium">{trace.root_operation}</span>
                <span class="text-2xs text-muted-foreground">{trace.root_service}</span>
              </td>
              <td class="px-3 py-2">
                <span class="flex -space-x-1">
                  {#each trace.services.slice(0, 6) as s (s)}
                    <span
                      class={["size-2.5 rounded-full ring-2 ring-card", serviceTone(s).dot]}
                      title={s}
                    ></span>
                  {/each}
                </span>
              </td>
              <td class="px-3 py-2">
                <span class="flex items-center gap-2">
                  <span class="h-1.5 w-28 overflow-hidden rounded-full bg-muted">
                    <span
                      class={[
                        "block h-full rounded-full",
                        failed ? "bg-destructive" : "bg-chart-1",
                      ]}
                      style:width={`${Math.max(2, (trace.duration_ms / maxDuration) * 100)}%`}
                    ></span>
                  </span>
                  <span class="tabular text-xs">{formatDuration(trace.duration_ms)}</span>
                </span>
              </td>
              <td class="tabular px-3 py-2 text-right text-muted-foreground">{trace.span_count}</td>
              <td class="px-3 py-2">
                {#if failed}
                  <span class="inline-flex items-center gap-1 text-xs text-destructive">
                    <OctagonX class="size-3.5" />Failed
                  </span>
                {:else}
                  <span class="inline-flex items-center gap-1 text-xs text-muted-foreground">
                    <CircleCheck class="size-3.5 text-success" />OK
                  </span>
                {/if}
              </td>
              <td class="px-3 py-2 text-xs whitespace-nowrap text-muted-foreground">
                {relativeTime(trace.start_time_us)}
              </td>
              <td class="tabular px-3 py-2 pe-4 text-xs text-muted-foreground">
                {shortId(trace.trace_id)}
              </td>
            </tr>
          {:else}
            <tr>
              <td colspan="7" class="py-10 text-center text-muted-foreground">
                No traces in the selection.
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
    {#if listed.length > shown.length}
      <p class="border-t px-4 py-2 text-2xs text-muted-foreground">
        Showing {shown.length} of {formatCompact(listed.length)}. Narrow the selection to see the
        rest.
      </p>
    {/if}
  </Panel>
{/if}
