<script lang="ts">
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import ChevronRight from "@lucide/svelte/icons/chevron-right";
  import Copy from "@lucide/svelte/icons/copy";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import Search from "@lucide/svelte/icons/search";
  import { toast } from "svelte-sonner";
  import { SvelteSet } from "svelte/reactivity";
  import * as Sheet from "$lib/components/ui/sheet";
  import * as Tabs from "$lib/components/ui/tabs";
  import { Input } from "$lib/components/ui/input";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import { api } from "$lib/api";
  import { formatDuration } from "$lib/format";
  import { formatInstant } from "$lib/time";
  import { cn } from "$lib/utils";
  import { shortId } from "./apm.svelte";
  import { serviceTone, type Span, type TraceDetail, type TraceLog } from "./types";

  let { open = $bindable(false), traceId }: { open?: boolean; traceId: string | null } = $props();

  let detail = $state<TraceDetail | null>(null);
  let loading = $state(false);
  let failure = $state("");
  let selectedId = $state<string | null>(null);
  const collapsed = new SvelteSet<string>();
  let tab = $state("attributes");
  let attrFilter = $state("");

  $effect(() => {
    if (!open || !traceId) return;
    const id = traceId;
    loading = true;
    failure = "";
    detail = null;
    collapsed.clear();
    api<TraceDetail>(`/v1/apm/traces/${encodeURIComponent(id)}`)
      .then((d) => {
        detail = d;
        const firstError = d.spans.find((s) => s.status === "ERROR");
        selectedId = (firstError ?? ordered(d.spans)[0])?.span_id ?? null;
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load the trace.";
      })
      .finally(() => (loading = false));
  });

  /** Depth-first order from each root, children by start time. */
  function ordered(spans: Span[]): Span[] {
    const ids = new Set(spans.map((s) => s.span_id));
    const kids: Record<string, Span[]> = {};
    const roots: Span[] = [];
    for (const s of spans) {
      if (s.parent_span_id && ids.has(s.parent_span_id)) {
        (kids[s.parent_span_id] ??= []).push(s);
      } else roots.push(s);
    }
    const byStart = (a: Span, b: Span): number => a.offset_ms - b.offset_ms;
    const out: Span[] = [];
    const walk = (s: Span): void => {
      out.push(s);
      (kids[s.span_id] ?? []).sort(byStart).forEach(walk);
    };
    roots.sort(byStart).forEach(walk);
    return out;
  }

  const spans = $derived(detail ? ordered(detail.spans) : []);
  const childCount = $derived.by(() => {
    const m: Record<string, number> = {};
    for (const s of spans)
      if (s.parent_span_id) m[s.parent_span_id] = (m[s.parent_span_id] ?? 0) + 1;
    return m;
  });
  const parentOf = $derived(new Map(spans.map((s) => [s.span_id, s.parent_span_id])));
  const visible = $derived(
    spans.filter((s) => {
      let p = s.parent_span_id;
      while (p) {
        if (collapsed.has(p)) return false;
        p = parentOf.get(p) ?? null;
      }
      return true;
    }),
  );

  const total = $derived(
    Math.max(
      detail?.total_duration_ms ?? 0,
      0.001,
      ...spans.map((s) => s.offset_ms + s.duration_ms),
    ),
  );
  const ticks = $derived([0, 0.25, 0.5, 0.75, 1].map((f) => f * total));
  const root = $derived(spans[0] ?? null);
  const selected = $derived(spans.find((s) => s.span_id === selectedId) ?? null);
  const failed = $derived(spans.filter((s) => s.status === "ERROR").length);

  /** Time attributed to each service: its spans minus time spent in child spans. */
  const breakdown = $derived.by(() => {
    const self: Record<string, number> = {};
    for (const s of spans) {
      const childTime = spans
        .filter((c) => c.parent_span_id === s.span_id)
        .reduce((sum, c) => sum + c.duration_ms, 0);
      self[s.service] = (self[s.service] ?? 0) + Math.max(0, s.duration_ms - childTime);
    }
    const sum = Object.values(self).reduce((a, b) => a + b, 0) || 1;
    return Object.entries(self)
      .map(([service, ms]) => ({ service, ms, share: ms / sum }))
      .sort((a, b) => b.ms - a.ms);
  });

  function toggle(id: string): void {
    if (collapsed.has(id)) collapsed.delete(id);
    else collapsed.add(id);
  }

  const attrs = $derived.by(() => {
    if (!selected) return [];
    const needle = attrFilter.trim().toLowerCase();
    return Object.entries(selected.attributes ?? {}).filter(
      ([k, v]) =>
        !needle ||
        k.toLowerCase().includes(needle) ||
        String(typeof v === "string" ? v : JSON.stringify(v))
          .toLowerCase()
          .includes(needle),
    );
  });
  const spanLogs = $derived<TraceLog[]>(
    (detail?.logs ?? []).filter((l) => !selected || !l.span_id || l.span_id === selected.span_id),
  );

  async function copy(text: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      toast.success("Copied");
    } catch {
      toast.error("Could not copy.");
    }
  }

  function severityTone(severity: string): string {
    const s = severity.toUpperCase();
    if (s.startsWith("ERROR") || s.startsWith("FATAL")) return "text-destructive";
    if (s.startsWith("WARN")) return "text-warning";
    return "text-muted-foreground";
  }

  function onKey(event: KeyboardEvent): void {
    if (!visible.length || (event.key !== "ArrowDown" && event.key !== "ArrowUp")) return;
    event.preventDefault();
    const i = visible.findIndex((s) => s.span_id === selectedId);
    const next =
      event.key === "ArrowDown" ? Math.min(visible.length - 1, i + 1) : Math.max(0, i - 1);
    selectedId = visible[next]!.span_id;
  }
</script>

<Sheet.Root bind:open>
  <Sheet.Content
    class="flex flex-col gap-0 p-0 data-[side=right]:w-full data-[side=right]:sm:max-w-5xl"
  >
    <Sheet.Header class="border-b px-5 py-4">
      <div class="flex flex-wrap items-center gap-2 pe-8">
        <Sheet.Title class="truncate">{root?.operation ?? "Trace"}</Sheet.Title>
        {#if detail}
          <StatusBadge
            status={failed ? "error" : "ok"}
            label={failed ? `${failed} failed` : "OK"}
          />
        {/if}
      </div>
      <Sheet.Description class="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
        {#if detail && root}
          <span class="tabular">
            <span class="font-medium text-foreground">{formatDuration(total)}</span> total
          </span>
          <span class="tabular">{spans.length} spans</span>
          <span class="tabular">{breakdown.length} services</span>
          <span class="tabular">{formatInstant(detail.start_time_us)}</span>
        {/if}
        {#if traceId}
          <button
            type="button"
            class="tabular inline-flex items-center gap-1 rounded px-1 hover:bg-muted hover:text-foreground"
            title="Copy trace ID"
            onclick={() => copy(traceId)}
          >
            {shortId(traceId, 12)}<Copy class="size-3" />
          </button>
        {/if}
      </Sheet.Description>
    </Sheet.Header>

    {#if loading}
      <div class="grid flex-1 place-items-center text-sm text-muted-foreground">
        <LoaderCircle class="animate-spin" />
      </div>
    {:else if failure}
      <p class="m-5 rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">
        {failure}
      </p>
    {:else if detail}
      <!-- Where the time went, by service. -->
      <div class="border-b px-5 py-3">
        <div class="flex h-2 overflow-hidden rounded-full bg-muted">
          {#each breakdown as part (part.service)}
            <span
              class={["h-full", serviceTone(part.service).dot]}
              style:width={`${part.share * 100}%`}
              title={`${part.service}: ${formatDuration(part.ms)}`}
            ></span>
          {/each}
        </div>
        <div class="mt-2 flex flex-wrap gap-x-4 gap-y-1 text-xs">
          {#each breakdown as part (part.service)}
            <span class="inline-flex items-center gap-1.5">
              <span class={["size-2 rounded-full", serviceTone(part.service).dot]}></span>
              {part.service}
              <span class="tabular text-muted-foreground">{Math.round(part.share * 100)}%</span>
            </span>
          {/each}
        </div>
        <!-- Minimap of every span. -->
        <svg
          class="mt-3 block h-10 w-full rounded-md bg-muted/50"
          viewBox={`0 0 1000 ${Math.max(1, spans.length) * 3 + 4}`}
          preserveAspectRatio="none"
          aria-hidden="true"
        >
          {#each spans as span, i (span.span_id)}
            <rect
              x={(span.offset_ms / total) * 1000}
              y={2 + i * 3}
              width={Math.max(1.5, (span.duration_ms / total) * 1000)}
              height="2"
              class={span.status === "ERROR" ? "fill-destructive" : serviceTone(span.service).fill}
              opacity={selectedId === span.span_id ? 1 : 0.65}
            />
          {/each}
        </svg>
      </div>

      <div
        class="min-h-0 flex-1 overflow-y-auto outline-none"
        role="tree"
        tabindex="0"
        aria-label="Spans"
        onkeydown={onKey}
      >
        <div
          class="sticky top-0 z-10 grid grid-cols-[20rem_1fr] border-b bg-card/95 text-2xs text-muted-foreground backdrop-blur"
        >
          <span class="px-5 py-1.5">Span</span>
          <div class="relative me-16 h-full">
            {#each ticks as tick, index (index)}
              <span
                class="tabular absolute top-1.5 -translate-x-1/2 whitespace-nowrap first:translate-x-0 last:-translate-x-full"
                style:left={`${(tick / total) * 100}%`}
              >
                {tick === 0 ? "0" : formatDuration(tick)}
              </span>
            {/each}
          </div>
        </div>
        {#each visible as span (span.span_id)}
          {@const failedSpan = span.status === "ERROR"}
          {@const kids = childCount[span.span_id] ?? 0}
          {@const isSel = selectedId === span.span_id}
          <div
            role="treeitem"
            aria-selected={isSel}
            aria-expanded={kids ? !collapsed.has(span.span_id) : undefined}
            tabindex="-1"
            class={cn(
              "group/span grid cursor-pointer grid-cols-[20rem_1fr] items-center border-b border-border/40 transition-colors",
              isSel ? "bg-accent/70" : "hover:bg-muted/50",
            )}
            onclick={() => (selectedId = span.span_id)}
            onkeydown={(event) => event.key === "Enter" && (selectedId = span.span_id)}
          >
            <span
              class="relative flex min-w-0 items-center gap-1.5 py-1.5 pe-3 text-xs"
              style:padding-left={`${12 + span.depth * 16}px`}
            >
              {#each Array.from({ length: span.depth }, (_, d) => d) as d (d)}
                <span class="absolute inset-y-0 w-px bg-border" style:left={`${19 + d * 16}px`}
                ></span>
              {/each}
              {#if kids}
                <button
                  type="button"
                  class="grid size-4 shrink-0 place-items-center rounded text-muted-foreground hover:bg-muted"
                  aria-label={collapsed.has(span.span_id) ? "Expand" : "Collapse"}
                  onclick={(event) => (event.stopPropagation(), toggle(span.span_id))}
                >
                  <ChevronRight
                    class={[
                      "size-3.5 transition-transform",
                      !collapsed.has(span.span_id) && "rotate-90",
                    ]}
                  />
                </button>
              {:else}
                <span class="size-4 shrink-0"></span>
              {/if}
              <span class={["size-2 shrink-0 rounded-full", serviceTone(span.service).dot]}></span>
              <span class="truncate font-medium">{span.operation}</span>
              {#if failedSpan}<OctagonX
                  class="size-3.5 shrink-0 text-destructive"
                  aria-label="Failed"
                />{/if}
              {#if collapsed.has(span.span_id)}
                <span class="tabular shrink-0 rounded bg-muted px-1 text-2xs text-muted-foreground">
                  +{kids}
                </span>
              {/if}
            </span>
            <span class="relative me-16 h-8">
              <span
                class={cn(
                  "span-bar absolute top-2 h-4 min-w-0.5 rounded-[3px] transition-[filter] group-hover/span:brightness-110",
                  failedSpan ? "bg-destructive/85" : serviceTone(span.service).bar,
                  isSel && "ring-2 ring-primary/40 ring-offset-1 ring-offset-card",
                )}
                style:left={`${(span.offset_ms / total) * 100}%`}
                style:width={`${Math.max(0.3, (span.duration_ms / total) * 100)}%`}
              ></span>
              <span
                class="tabular absolute top-2 text-2xs leading-4 whitespace-nowrap text-muted-foreground"
                style:left={`calc(${((span.offset_ms + span.duration_ms) / total) * 100}% + 6px)`}
              >
                {formatDuration(span.duration_ms)}
              </span>
            </span>
          </div>
        {/each}
      </div>

      {#if selected}
        <div class="flex max-h-[42%] min-h-48 flex-col border-t bg-recessed/40">
          <div class="flex flex-wrap items-center gap-2 px-5 pt-3">
            <span class={["size-2.5 rounded-full", serviceTone(selected.service).dot]}></span>
            <p class="truncate text-sm font-medium">{selected.operation}</p>
            <span class="tabular text-xs text-muted-foreground">
              {selected.service} · {selected.kind.toLowerCase()} · {formatDuration(
                selected.duration_ms,
              )}
              at +{selected.offset_ms < 0.5 ? "0 ms" : formatDuration(selected.offset_ms)}
            </span>
          </div>
          {#if selected.status_message}
            <p class="mx-5 mt-2 rounded-md bg-danger-soft px-2.5 py-1.5 text-xs text-destructive">
              {selected.status_message}
            </p>
          {/if}
          <Tabs.Root bind:value={tab} class="flex min-h-0 flex-1 flex-col gap-0 px-5 pt-2">
            <Tabs.List class="h-8 w-fit">
              <Tabs.Trigger value="attributes" class="text-xs">Attributes</Tabs.Trigger>
              <Tabs.Trigger value="events" class="text-xs">Events</Tabs.Trigger>
              <Tabs.Trigger value="logs" class="text-xs">Logs</Tabs.Trigger>
            </Tabs.List>
            <Tabs.Content value="attributes" class="min-h-0 flex-1 overflow-y-auto py-3">
              <div class="relative mb-2 w-64">
                <Search
                  class="pointer-events-none absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2 text-muted-foreground"
                />
                <Input
                  bind:value={attrFilter}
                  placeholder="Filter attributes"
                  class="h-7 ps-8 text-xs"
                />
              </div>
              <dl class="grid grid-cols-[minmax(8rem,14rem)_1fr] gap-x-4 text-xs">
                <dt class="border-b py-1.5 text-muted-foreground">span</dt>
                <dd class="border-b py-1.5">
                  <button
                    type="button"
                    class="tabular inline-flex items-center gap-1 rounded hover:text-primary"
                    title="Copy span ID"
                    onclick={() => copy(selected.span_id)}
                  >
                    {shortId(selected.span_id, 12)}<Copy class="size-3" />
                  </button>
                </dd>
                {#each attrs as [key, value] (key)}
                  <dt class="truncate border-b py-1.5 text-muted-foreground" title={key}>{key}</dt>
                  <dd class="border-b py-1.5 break-all">
                    {typeof value === "string" ? value : JSON.stringify(value)}
                  </dd>
                {/each}
              </dl>
            </Tabs.Content>
            <Tabs.Content value="events" class="min-h-0 flex-1 overflow-y-auto py-3">
              {#if selected.events?.length}
                <ol class="space-y-2">
                  {#each selected.events as event, i (i)}
                    <li class="rounded-lg border bg-card px-3 py-2 text-xs">
                      <p class="flex items-center gap-2">
                        <span
                          class={["font-medium", event.name === "exception" && "text-destructive"]}
                        >
                          {event.name}
                        </span>
                        <span class="tabular text-muted-foreground">
                          +{formatDuration(
                            Math.max(0, (event.time_us - selected.start_time_us) / 1000),
                          )}
                        </span>
                      </p>
                      {#each Object.entries(event.attributes ?? {}) as [k, v] (k)}
                        <p class="mt-1 grid grid-cols-[10rem_1fr] gap-3">
                          <span class="truncate text-muted-foreground">{k}</span>
                          <span
                            class={[
                              "break-all",
                              k.endsWith("stacktrace") && "font-mono whitespace-pre-wrap",
                            ]}
                          >
                            {typeof v === "string" ? v : JSON.stringify(v)}
                          </span>
                        </p>
                      {/each}
                    </li>
                  {/each}
                </ol>
              {:else}
                <p class="text-xs text-muted-foreground">This span recorded no events.</p>
              {/if}
            </Tabs.Content>
            <Tabs.Content value="logs" class="min-h-0 flex-1 overflow-y-auto py-3">
              {#if spanLogs.length}
                <ol class="divide-y rounded-lg border bg-card text-xs">
                  {#each spanLogs as log, i (i)}
                    <li class="grid grid-cols-[5.5rem_3.5rem_1fr] gap-3 px-3 py-1.5">
                      <span class="tabular text-muted-foreground">
                        +{formatDuration(Math.max(0, (log.ts_us - detail.start_time_us) / 1000))}
                      </span>
                      <span class={["font-medium", severityTone(log.severity)]}>
                        {log.severity.charAt(0) + log.severity.slice(1).toLowerCase()}
                      </span>
                      <span class="break-words">{log.body}</span>
                    </li>
                  {/each}
                </ol>
              {:else}
                <p class="text-xs text-muted-foreground">No logs were linked to this span.</p>
              {/if}
            </Tabs.Content>
          </Tabs.Root>
        </div>
      {/if}
    {/if}
  </Sheet.Content>
</Sheet.Root>

<style>
  .span-bar {
    transform-origin: left;
    animation: span-grow 480ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes span-grow {
    from {
      transform: scaleX(0);
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .span-bar {
      animation: none;
    }
  }
</style>
