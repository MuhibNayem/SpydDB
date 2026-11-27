<script lang="ts">
  import Ellipsis from "@lucide/svelte/icons/ellipsis";
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import EyeOff from "@lucide/svelte/icons/eye-off";
  import RotateCcw from "@lucide/svelte/icons/rotate-ccw";
  import GitBranch from "@lucide/svelte/icons/git-branch";
  import CircleDot from "@lucide/svelte/icons/circle-dot";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import TimeChart from "$lib/components/charts/TimeChart.svelte";
  import { api } from "$lib/api";
  import { formatCompact } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import Panel from "../Panel.svelte";
  import Empty from "../Empty.svelte";
  import SortHead from "../SortHead.svelte";
  import ErrorDetail from "./ErrorDetail.svelte";
  import { Sorter } from "../sort.svelte";
  import { apm, bucketLabel, perMinute, rangeQuery, timeLabel } from "../apm.svelte";
  import { serviceTone, type ErrorGroup, type TimeSeries } from "../types";

  let groups = $state<ErrorGroup[] | null>(null);
  let series = $state<TimeSeries | null>(null);
  let failure = $state("");
  let view = $state("open");

  async function load(): Promise<void> {
    const [e, ts] = await Promise.all([
      api<{ errors: ErrorGroup[] }>("/v1/apm/errors"),
      api<TimeSeries>(`/v1/apm/timeseries?${rangeQuery()}&buckets=60`),
    ]);
    groups = e.errors;
    series = ts;
  }

  $effect(() => {
    void apm.tick;
    void apm.range;
    failure = "";
    load().catch((error: unknown) => {
      failure = error instanceof Error ? error.message : "Could not load errors.";
    });
  });

  async function setStatus(fingerprint: string, status: string): Promise<void> {
    try {
      await api(`/v1/apm/errors/${encodeURIComponent(fingerprint)}/status`, { body: { status } });
      toast.success(
        status === "resolved" ? "Marked resolved" : status === "ignored" ? "Ignored" : "Reopened",
      );
      await load();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not update the error.");
    }
  }

  type Col = "error" | "count" | "first" | "last";
  const sorter = new Sorter<Col>("last");
  const rows = $derived(
    sorter.apply(
      (groups ?? []).filter(
        (g) =>
          (view === "all" || g.status === view) && (!series || g.last_seen_us >= series.start_us),
      ),
      (row, key) => {
        switch (key) {
          case "error":
            return row.error_type;
          case "count":
            return row.occurrences;
          case "first":
            return row.first_seen_us;
          case "last":
            return row.last_seen_us;
        }
      },
    ),
  );
  const selected = $derived(
    apm.detail ? ((groups ?? []).find((g) => g.fingerprint === apm.detail) ?? null) : null,
  );
  const tl = (us: number): string => timeLabel(us, apm.range);
</script>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !groups || !series}
  <Skeleton class="h-52 rounded-xl" />
  <Skeleton class="h-96 rounded-xl" />
{:else if selected}
  <ErrorDetail group={selected} onStatus={(status) => setStatus(selected.fingerprint, status)} />
{:else}
  <Panel title="Failed requests" subtitle="Per minute, across all services">
    <TimeChart
      label="Failed requests per minute"
      times={series.series.map((b) => b.t_us)}
      bucketUs={series.bucket_us}
      series={[
        {
          label: "Failed",
          values: series.series.map((b) => perMinute(b.errors, series!.bucket_us)),
          color: "destructive",
          kind: "bar",
        },
      ]}
      height={150}
      format={(v) => (v === 0 ? "0" : v < 10 ? v.toFixed(1) : formatCompact(Math.round(v)))}
      timeLabel={tl}
      tooltipTime={bucketLabel}
      bind:hoverUs={apm.hoverUs}
      onSelect={(from, to) => apm.exploreWindow(from, to)}
    />
  </Panel>

  <Panel
    title="Error groups"
    subtitle="Seen in the selected window · select one for its stack trace"
    flush
  >
    {#snippet actions()}
      <ToggleGroup.Root
        type="single"
        variant="outline"
        size="sm"
        value={view}
        onValueChange={(next) => next && (view = next)}
        aria-label="Show"
      >
        <ToggleGroup.Item value="open" class="px-3 text-xs">Open</ToggleGroup.Item>
        <ToggleGroup.Item value="resolved" class="px-3 text-xs">Resolved</ToggleGroup.Item>
        <ToggleGroup.Item value="ignored" class="px-3 text-xs">Ignored</ToggleGroup.Item>
        <ToggleGroup.Item value="all" class="px-3 text-xs">All</ToggleGroup.Item>
      </ToggleGroup.Root>
    {/snippet}
    {#if rows.length}
      <div class="mt-2 overflow-x-auto">
        <table class="w-full min-w-[52rem] text-[0.8125rem]">
          <thead class="border-y bg-muted/40">
            <tr>
              <SortHead {sorter} column="error" label="Error" class="ps-4" />
              <th class="px-3 py-2 text-left text-2xs font-normal text-muted-foreground">
                Service
              </th>
              <SortHead {sorter} column="count" label="Events" numeric />
              <SortHead {sorter} column="first" label="First seen" />
              <SortHead {sorter} column="last" label="Last seen" />
              <th class="w-10 pe-3"></th>
            </tr>
          </thead>
          <tbody class="divide-y">
            {#each rows as group (group.fingerprint)}
              <tr
                class="group/row cursor-pointer transition-colors hover:bg-muted/50"
                onclick={() => apm.go("errors", group.fingerprint)}
              >
                <td class="max-w-[32rem] py-2.5 ps-4 pe-3">
                  <span class="flex items-center gap-2">
                    {#if group.status === "open"}
                      <CircleDot class="size-3.5 shrink-0 text-destructive" aria-label="Open" />
                    {:else if group.status === "resolved"}
                      <CircleCheck class="size-3.5 shrink-0 text-success" aria-label="Resolved" />
                    {:else}
                      <EyeOff
                        class="size-3.5 shrink-0 text-muted-foreground"
                        aria-label="Ignored"
                      />
                    {/if}
                    <span class="truncate font-medium">{group.error_type}</span>
                  </span>
                  <span class="block truncate ps-5.5 text-xs text-muted-foreground">
                    {group.message}
                  </span>
                </td>
                <td class="px-3 py-2.5">
                  <span class="inline-flex items-center gap-1.5 text-xs">
                    <span class={["size-2 rounded-full", serviceTone(group.service).dot]}></span>
                    {group.service}
                  </span>
                </td>
                <td class="tabular px-3 py-2.5 text-right font-medium">
                  {formatCompact(group.occurrences)}
                </td>
                <td class="px-3 py-2.5 text-xs whitespace-nowrap text-muted-foreground">
                  {relativeTime(group.first_seen_us)}
                </td>
                <td class="px-3 py-2.5 text-xs whitespace-nowrap text-muted-foreground">
                  {relativeTime(group.last_seen_us)}
                </td>
                <td class="pe-3">
                  <DropdownMenu.Root>
                    <DropdownMenu.Trigger>
                      {#snippet child({ props })}
                        <Button
                          {...props}
                          variant="ghost"
                          size="icon-sm"
                          class="size-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100 data-[state=open]:opacity-100"
                          aria-label="Error actions"
                          onclick={(event: MouseEvent) => event.stopPropagation()}
                        >
                          <Ellipsis />
                        </Button>
                      {/snippet}
                    </DropdownMenu.Trigger>
                    <DropdownMenu.Content align="end" class="w-48">
                      {#if group.sample_trace_id}
                        <DropdownMenu.Item onSelect={() => apm.openTrace(group.sample_trace_id)}>
                          <GitBranch />Open sample trace
                        </DropdownMenu.Item>
                        <DropdownMenu.Separator />
                      {/if}
                      {#if group.status === "open"}
                        <DropdownMenu.Item
                          onSelect={() => setStatus(group.fingerprint, "resolved")}
                        >
                          <CircleCheck />Mark resolved
                        </DropdownMenu.Item>
                        <DropdownMenu.Item onSelect={() => setStatus(group.fingerprint, "ignored")}>
                          <EyeOff />Ignore
                        </DropdownMenu.Item>
                      {:else}
                        <DropdownMenu.Item onSelect={() => setStatus(group.fingerprint, "open")}>
                          <RotateCcw />Reopen
                        </DropdownMenu.Item>
                      {/if}
                    </DropdownMenu.Content>
                  </DropdownMenu.Root>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {:else}
      <Empty
        art="errors"
        title={view === "open" ? "No open errors in this window" : "Nothing in this window"}
        description={view === "open"
          ? "Errors raised by spans and browsers are grouped here by cause."
          : "Errors you resolve or ignore are listed here. Widen the range to see older ones."}
      />
    {/if}
  </Panel>
{/if}
