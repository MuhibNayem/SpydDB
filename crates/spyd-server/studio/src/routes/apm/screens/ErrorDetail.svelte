<script lang="ts">
  import ArrowLeft from "@lucide/svelte/icons/arrow-left";
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import EyeOff from "@lucide/svelte/icons/eye-off";
  import RotateCcw from "@lucide/svelte/icons/rotate-ccw";
  import GitBranch from "@lucide/svelte/icons/git-branch";
  import Copy from "@lucide/svelte/icons/copy";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import { formatCompact } from "$lib/format";
  import { formatInstant, relativeTime } from "$lib/time";
  import TimeChart from "$lib/components/charts/TimeChart.svelte";
  import { api } from "$lib/api";
  import Panel from "../Panel.svelte";
  import Stat from "../Stat.svelte";
  import { apm, bucketLabel, perMinute, rangeQuery, timeLabel } from "../apm.svelte";
  import { serviceTone, type ErrorGroup, type TimeSeries } from "../types";

  let { group, onStatus }: { group: ErrorGroup; onStatus: (status: string) => void } = $props();

  // Failures of the owning service over the window, for context.
  let series = $state<TimeSeries | null>(null);
  $effect(() => {
    void apm.tick;
    const service = encodeURIComponent(group.service);
    api<TimeSeries>(`/v1/apm/timeseries?${rangeQuery()}&buckets=60&service=${service}`)
      .then((ts) => (series = ts))
      .catch(() => (series = null));
  });

  const frames = $derived(
    (group.stacktrace ?? "")
      .split("\n")
      .map((line) => line.trim())
      .filter(Boolean),
  );

  /** Split "at fn (file:line)" style frames into a function and a location. */
  function frame(line: string): { fn: string; at: string } {
    const text = line.replace(/^at\s+/, "");
    const paren = /^(.*?)\s*\((.*)\)$/.exec(text);
    if (paren) return { fn: paren[1]!, at: paren[2]! };
    const loc = /^(.*?)([\w./-]+:\d+(?::\d+)?)$/.exec(text);
    if (loc && loc[1]!.trim()) return { fn: loc[1]!.trim(), at: loc[2]! };
    return { fn: text, at: "" };
  }

  const badge = $derived(
    group.status === "open"
      ? { status: "error" as const, label: "Open" }
      : group.status === "resolved"
        ? { status: "ok" as const, label: "Resolved" }
        : { status: "neutral" as const, label: "Ignored" },
  );

  async function copy(): Promise<void> {
    try {
      await navigator.clipboard.writeText(group.stacktrace ?? group.message);
      toast.success("Copied");
    } catch {
      toast.error("Could not copy.");
    }
  }
</script>

<div class="flex flex-wrap items-center gap-3">
  <Button
    variant="ghost"
    size="sm"
    class="-ms-2 h-8 text-muted-foreground"
    onclick={() => apm.go("errors")}
  >
    <ArrowLeft />Errors
  </Button>
</div>

<Panel>
  <div class="flex flex-wrap items-start gap-4 pt-2">
    <div class="min-w-0 flex-1">
      <div class="flex flex-wrap items-center gap-2">
        <h2 class="text-base font-semibold tracking-tight">{group.error_type}</h2>
        <StatusBadge status={badge.status} label={badge.label} />
      </div>
      <p class="mt-1 text-[0.8125rem] break-words text-muted-foreground">{group.message}</p>
    </div>
    <div class="flex flex-wrap gap-2">
      {#if group.sample_trace_id}
        <Button variant="outline" size="sm" onclick={() => apm.openTrace(group.sample_trace_id)}>
          <GitBranch />Sample trace
        </Button>
      {/if}
      {#if group.status === "open"}
        <Button variant="outline" size="sm" onclick={() => onStatus("ignored")}>
          <EyeOff />Ignore
        </Button>
        <Button size="sm" onclick={() => onStatus("resolved")}><CircleCheck />Resolve</Button>
      {:else}
        <Button variant="outline" size="sm" onclick={() => onStatus("open")}>
          <RotateCcw />Reopen
        </Button>
      {/if}
    </div>
  </div>
  <div class="mt-5 flex flex-wrap gap-x-10 gap-y-3 border-t pt-4">
    <Stat label="Events" value={formatCompact(group.occurrences)} />
    <Stat
      label="First seen"
      value={relativeTime(group.first_seen_us)}
      hint={formatInstant(group.first_seen_us)}
    />
    <Stat
      label="Last seen"
      value={relativeTime(group.last_seen_us)}
      hint={formatInstant(group.last_seen_us)}
    />
    <div class="flex flex-col gap-0.5">
      <p class="text-2xs text-muted-foreground">Service</p>
      <button
        type="button"
        class="inline-flex items-center gap-2 text-lg leading-tight font-semibold tracking-tight hover:text-primary"
        onclick={() => apm.go("services", group.service)}
      >
        <span class={["size-2.5 rounded-full", serviceTone(group.service).dot]}></span>
        {group.service}
      </button>
    </div>
  </div>
</Panel>

{#if series && series.totals.requests}
  <Panel
    title={`Failed requests in ${group.service}`}
    subtitle="Per minute, every cause in this service"
  >
    <TimeChart
      label={`Failed requests in ${group.service}`}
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
      height={130}
      format={(v) => (v === 0 ? "0" : v < 10 ? v.toFixed(1) : String(Math.round(v)))}
      timeLabel={(us) => timeLabel(us, apm.range)}
      tooltipTime={bucketLabel}
      bind:hoverUs={apm.hoverUs}
    />
  </Panel>
{/if}

<Panel
  title="Stack trace"
  subtitle={frames.length ? `${frames.length} frames, innermost first` : undefined}
>
  {#snippet actions()}
    <Button variant="ghost" size="sm" class="h-7 text-muted-foreground" onclick={copy}>
      <Copy />Copy
    </Button>
  {/snippet}
  {#if frames.length}
    <ol class="overflow-hidden rounded-lg border">
      {#each frames as line, i (i)}
        {@const f = frame(line)}
        <li
          class={[
            "flex flex-wrap items-baseline gap-x-3 px-3 py-2 font-mono text-xs",
            i === 0 ? "bg-danger-soft/60" : "border-t",
          ]}
        >
          <span class="tabular w-5 shrink-0 text-right text-subtle">{i + 1}</span>
          <span class={["min-w-0 break-all", i === 0 && "font-medium text-destructive"]}>
            {f.fn}
          </span>
          {#if f.at}<span class="ms-auto text-muted-foreground">{f.at}</span>{/if}
        </li>
      {/each}
    </ol>
  {:else}
    <p class="text-[0.8125rem] text-muted-foreground">
      This error was recorded without a stack trace. Record exceptions on spans to capture one.
    </p>
  {/if}
</Panel>
