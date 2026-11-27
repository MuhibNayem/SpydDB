<script lang="ts">
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import TriangleAlert from "@lucide/svelte/icons/triangle-alert";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import GitBranch from "@lucide/svelte/icons/git-branch";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { api } from "$lib/api";
  import { formatCompact, formatDuration } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import Panel from "../Panel.svelte";
  import Empty from "../Empty.svelte";
  import SortHead from "../SortHead.svelte";
  import { Sorter } from "../sort.svelte";
  import { apm } from "../apm.svelte";
  import type { Rum } from "../types";

  let rum = $state<Rum | null>(null);
  let failure = $state("");

  $effect(() => {
    void apm.tick;
    failure = "";
    api<Rum>("/v1/apm/rum")
      .then((r) => (rum = r))
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load browser data.";
      });
  });

  // Google's published Core Web Vitals thresholds, at the 75th percentile.
  const VITALS = [
    {
      key: "lcp",
      field: "p75_lcp_ms",
      short: "LCP",
      label: "Largest contentful paint",
      good: 2500,
      poor: 4000,
      ms: true,
      core: true,
    },
    {
      key: "inp",
      field: "p75_inp_ms",
      short: "INP",
      label: "Interaction to next paint",
      good: 200,
      poor: 500,
      ms: true,
      core: true,
    },
    {
      key: "cls",
      field: "p75_cls",
      short: "CLS",
      label: "Cumulative layout shift",
      good: 0.1,
      poor: 0.25,
      ms: false,
      core: true,
    },
    {
      key: "fcp",
      field: "p75_fcp_ms",
      short: "FCP",
      label: "First contentful paint",
      good: 1800,
      poor: 3000,
      ms: true,
      core: false,
    },
    {
      key: "ttfb",
      field: "p75_ttfb_ms",
      short: "TTFB",
      label: "Time to first byte",
      good: 800,
      poor: 1800,
      ms: true,
      core: false,
    },
  ] as const;

  type Grade = "good" | "needs" | "poor" | "none";
  function grade(value: number | null, good: number, poor: number): Grade {
    if (value === null) return "none";
    if (value <= good) return "good";
    if (value <= poor) return "needs";
    return "poor";
  }
  const GRADE = {
    good: { icon: CircleCheck, label: "Good", tone: "text-success" },
    needs: { icon: TriangleAlert, label: "Needs work", tone: "text-warning" },
    poor: { icon: OctagonX, label: "Poor", tone: "text-destructive" },
    none: { icon: CircleCheck, label: "No data", tone: "text-muted-foreground" },
  } as const;

  function show(value: number | null, ms: boolean): string {
    if (value === null) return "—";
    return ms ? formatDuration(Math.round(value)) : value.toFixed(3);
  }

  type Col = "page" | "views" | "errors" | "lcp" | "inp" | "cls";
  const sorter = new Sorter<Col>("views");
  const pages = $derived(
    sorter.apply(rum?.pages ?? [], (row, key) => {
      switch (key) {
        case "page":
          return row.page_url;
        case "views":
          return row.views;
        case "errors":
          return row.errors;
        case "lcp":
          return row.p75_lcp_ms;
        case "inp":
          return row.p75_inp_ms;
        case "cls":
          return row.p75_cls;
      }
    }),
  );
</script>

{#snippet rated(value: number | null, good: number, poor: number, ms: boolean)}
  {@const g = grade(value, good, poor)}
  {@const info = GRADE[g]}
  <span class="inline-flex items-center justify-end gap-1.5">
    {#if g !== "none"}<info.icon class={["size-3.5", info.tone]} aria-label={info.label} />{/if}
    <span class="tabular">{show(value, ms)}</span>
  </span>
{/snippet}

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !rum}
  <div class="grid gap-3 sm:grid-cols-2 xl:grid-cols-5">
    {#each [0, 1, 2, 3, 4] as i (i)}<Skeleton class="h-40 rounded-xl" />{/each}
  </div>
{:else if !rum.total_beacons}
  <Panel>
    <Empty
      art="browser"
      title="No browser data yet"
      description="Send real-user beacons to /v1/apm/rum to measure how pages feel to visitors."
    />
  </Panel>
{:else}
  <p class="tabular px-1 text-xs text-muted-foreground">
    {formatCompact(rum.total_beacons)} page views · {formatCompact(rum.total_errors)} browser errors ·
    values are the 75th percentile, bars show how page views split
  </p>
  <div class="grid gap-3 sm:grid-cols-2 xl:grid-cols-5">
    {#each VITALS as vital (vital.key)}
      {@const value = rum.vitals[vital.field]}
      {@const g = grade(value, vital.good, vital.poor)}
      {@const info = GRADE[g]}
      {@const bands = rum.distribution?.[vital.key]}
      {@const total = bands ? bands.good + bands.needs_improvement + bands.poor : 0}
      <section class="flex flex-col rounded-xl border bg-card p-4 shadow-panel">
        <div class="flex items-center justify-between gap-2">
          <p class="text-xs font-medium" title={vital.label}>{vital.short}</p>
          {#if vital.core}<span class="text-2xs text-subtle">Core vital</span>{/if}
        </div>
        <p class="tabular mt-2 text-2xl leading-none font-semibold tracking-tight">
          {show(value, vital.ms)}
        </p>
        <p class={["mt-1.5 mb-4 inline-flex items-center gap-1 text-xs", info.tone]}>
          <info.icon class="size-3.5" />{info.label}
        </p>
        {#if bands && total}
          <div
            class="mt-auto flex h-2 gap-0.5 overflow-hidden rounded-full pt-0"
            aria-hidden="true"
          >
            <span class="bg-success" style:width={`${(bands.good / total) * 100}%`}></span>
            <span class="bg-warning" style:width={`${(bands.needs_improvement / total) * 100}%`}
            ></span>
            <span class="bg-destructive" style:width={`${(bands.poor / total) * 100}%`}></span>
          </div>
          <p class="tabular mt-1.5 flex justify-between text-2xs text-muted-foreground">
            <span>{Math.round((bands.good / total) * 100)}% good</span>
            <span>{Math.round((bands.poor / total) * 100)}% poor</span>
          </p>
          <p class="tabular mt-0.5 text-2xs text-subtle">
            Good up to {show(vital.good, vital.ms)}, poor above {show(vital.poor, vital.ms)}
          </p>
        {/if}
      </section>
    {/each}
  </div>

  <div class="grid gap-3 xl:grid-cols-[3fr_2fr]">
    <Panel title="Pages" subtitle="Slowest pages first when sorted by a vital" flush>
      <div class="overflow-x-auto">
        <table class="w-full min-w-[40rem] text-[0.8125rem]">
          <thead class="border-y bg-muted/40">
            <tr>
              <SortHead {sorter} column="page" label="Page" class="ps-4" />
              <SortHead {sorter} column="views" label="Views" numeric />
              <SortHead {sorter} column="errors" label="Errors" numeric />
              <SortHead {sorter} column="lcp" label="LCP" numeric />
              <SortHead {sorter} column="inp" label="INP" numeric />
              <SortHead {sorter} column="cls" label="CLS" numeric class="pe-4" />
            </tr>
          </thead>
          <tbody class="divide-y">
            {#each pages as page (page.page_url)}
              <tr class="transition-colors hover:bg-muted/50">
                <td class="max-w-72 truncate py-2.5 ps-4 pe-3 font-medium">{page.page_url}</td>
                <td class="tabular px-3 py-2.5 text-right">{formatCompact(page.views)}</td>
                <td
                  class={[
                    "tabular px-3 py-2.5 text-right",
                    page.errors ? "text-destructive" : "text-muted-foreground",
                  ]}
                >
                  {formatCompact(page.errors)}
                </td>
                <td class="px-3 py-2.5 text-right">
                  {@render rated(page.p75_lcp_ms, 2500, 4000, true)}
                </td>
                <td class="px-3 py-2.5 text-right">
                  {@render rated(page.p75_inp_ms, 200, 500, true)}
                </td>
                <td class="px-3 py-2.5 pe-4 text-right">
                  {@render rated(page.p75_cls, 0.1, 0.25, false)}
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </Panel>
    <Panel title="Browser errors" subtitle="Most recent first" flush>
      {#if rum.errors.length}
        <ul class="divide-y border-t">
          {#each rum.errors.slice(0, 10) as error, i (i)}
            <li class="flex items-start gap-3 px-4 py-2.5 text-[0.8125rem]">
              <OctagonX class="mt-0.5 size-3.5 shrink-0 text-destructive" />
              <span class="min-w-0 flex-1">
                <span class="block truncate font-medium">{error.error_message}</span>
                <span class="block truncate text-2xs text-muted-foreground">
                  {error.page_url} · {relativeTime(error.ts_us)}
                </span>
              </span>
              {#if error.trace_id}
                <button
                  type="button"
                  class="inline-flex shrink-0 items-center gap-1 rounded px-1.5 py-0.5 text-xs text-primary hover:bg-accent"
                  onclick={() => apm.openTrace(error.trace_id)}
                >
                  <GitBranch class="size-3.5" />Trace
                </button>
              {/if}
            </li>
          {/each}
        </ul>
      {:else}
        <p class="border-t px-4 py-8 text-center text-[0.8125rem] text-muted-foreground">
          No browser errors reported.
        </p>
      {/if}
    </Panel>
  </div>
{/if}
