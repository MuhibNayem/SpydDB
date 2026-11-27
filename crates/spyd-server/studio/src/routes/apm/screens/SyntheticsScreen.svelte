<script lang="ts">
  import Plus from "@lucide/svelte/icons/plus";
  import Play from "@lucide/svelte/icons/play";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import Ellipsis from "@lucide/svelte/icons/ellipsis";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import CircleDashed from "@lucide/svelte/icons/circle-dashed";
  import Globe from "@lucide/svelte/icons/globe";
  import Cable from "@lucide/svelte/icons/cable";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import ConfirmDialog from "$lib/components/common/ConfirmDialog.svelte";
  import FormDialog from "$lib/components/common/FormDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import Sparkline from "$lib/components/charts/Sparkline.svelte";
  import { api } from "$lib/api";
  import { formatDuration } from "$lib/format";
  import { formatInstant, relativeTime } from "$lib/time";
  import Panel from "../Panel.svelte";
  import Empty from "../Empty.svelte";
  import { apm } from "../apm.svelte";
  import type { Monitor, MonitorRun } from "../types";

  let monitors = $state<Monitor[] | null>(null);
  let runs = $state<MonitorRun[]>([]);
  let failure = $state("");
  let running = $state<number | "all" | null>(null);

  async function load(): Promise<void> {
    const syn = await api<{ monitors: Monitor[]; runs: MonitorRun[] }>("/v1/apm/synthetics");
    monitors = syn.monitors;
    runs = syn.runs;
  }

  $effect(() => {
    void apm.tick;
    failure = "";
    load().catch((error: unknown) => {
      failure = error instanceof Error ? error.message : "Could not load monitors.";
    });
  });

  async function run(id?: number): Promise<void> {
    running = id ?? "all";
    try {
      await api("/v1/apm/synthetics/run", { body: id === undefined ? {} : { id } });
      toast.success(id === undefined ? "All monitors ran" : "Monitor ran");
      await load();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "The check failed to run.");
    } finally {
      running = null;
    }
  }

  const SLOTS = 40;
  /** The most recent runs of one monitor, oldest first, padded to a fixed strip. */
  function history(id: number): (MonitorRun | null)[] {
    const mine = runs
      .filter((r) => r.monitor_id === id)
      .slice(0, SLOTS)
      .reverse();
    return [...Array.from({ length: SLOTS - mine.length }, () => null), ...mine];
  }
  function latencies(id: number): number[] {
    return runs
      .filter((r) => r.monitor_id === id)
      .slice(0, SLOTS)
      .reverse()
      .map((r) => r.latency_ms);
  }

  let hover = $state<{ run: MonitorRun; x: number; y: number } | null>(null);

  let deleteOpen = $state(false);
  let deleting = $state<Monitor | null>(null);
  async function remove(): Promise<void> {
    if (!deleting) return;
    await api(`/v1/apm/synthetics/${deleting.id}`, { method: "DELETE" });
    toast.success("Monitor deleted");
    await load();
  }

  let createOpen = $state(false);
  let name = $state("");
  let kind = $state("http");
  let target = $state("");
  let expected = $state("200");

  function create(): void {
    name = "";
    kind = "http";
    target = "";
    expected = "200";
    createOpen = true;
  }

  async function submit(): Promise<void> {
    if (!name.trim() || !target.trim()) throw new Error("Name the monitor and enter its target.");
    await api("/v1/apm/synthetics", {
      body: {
        name: name.trim(),
        kind,
        target: target.trim(),
        expected_status: kind === "http" ? Number(expected) || 200 : null,
      },
    });
    toast.success("Monitor created");
    await run();
  }
</script>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !monitors}
  <Skeleton class="h-64 rounded-xl" />
{:else if !monitors.length}
  <Panel>
    <Empty
      art="monitors"
      title="No monitors"
      description="Monitors check an HTTP endpoint or TCP port on a schedule and record uptime and response time."
    >
      <Button size="sm" onclick={create}><Plus />Add monitor</Button>
    </Empty>
  </Panel>
{:else}
  <Panel title="Monitors" subtitle="Each bar is one check, newest on the right" flush>
    {#snippet actions()}
      <Button
        variant="outline"
        size="sm"
        class="h-8"
        disabled={running !== null}
        onclick={() => run()}
      >
        {#if running === "all"}<LoaderCircle class="animate-spin" />{:else}<Play />{/if}Run all
      </Button>
      <Button size="sm" class="h-8" onclick={create}><Plus />Add monitor</Button>
    {/snippet}
    <ul class="mt-2 divide-y border-t">
      {#each monitors as monitor (monitor.id)}
        {@const up = monitor.last_status === "ok"}
        {@const strip = history(monitor.id)}
        <li
          class="group/row grid items-center gap-x-6 gap-y-3 px-4 py-3.5 lg:grid-cols-[minmax(14rem,1.2fr)_minmax(16rem,2fr)_auto]"
        >
          <div class="flex min-w-0 items-start gap-3">
            <span
              class={[
                "mt-0.5 grid size-8 shrink-0 place-items-center rounded-lg",
                monitor.last_status === null
                  ? "bg-muted text-muted-foreground"
                  : up
                    ? "bg-success-soft text-success"
                    : "bg-danger-soft text-destructive",
              ]}
            >
              {#if monitor.kind === "tcp"}<Cable class="size-4" />{:else}<Globe
                  class="size-4"
                />{/if}
            </span>
            <div class="min-w-0">
              <p class="flex items-center gap-2 text-[0.8125rem] font-medium">
                <span class="truncate">{monitor.name}</span>
                {#if monitor.last_status === null}
                  <span
                    class="inline-flex items-center gap-1 text-xs font-normal text-muted-foreground"
                  >
                    <CircleDashed class="size-3.5" />Not run
                  </span>
                {:else if up}
                  <span class="inline-flex items-center gap-1 text-xs font-normal text-success">
                    <CircleCheck class="size-3.5" />Up
                  </span>
                {:else}
                  <span class="inline-flex items-center gap-1 text-xs font-normal text-destructive">
                    <OctagonX class="size-3.5" />Down
                  </span>
                {/if}
              </p>
              <p class="truncate text-xs text-muted-foreground" title={monitor.target}>
                {monitor.kind === "tcp" ? "TCP" : "HTTP"} · {monitor.target}
              </p>
              <p class="text-2xs text-subtle">
                Every {monitor.interval_secs} s · last {relativeTime(monitor.last_run_us)}
              </p>
            </div>
          </div>

          <div class="min-w-0">
            <div
              class="flex h-7 items-end gap-[3px]"
              role="img"
              aria-label={`Recent checks for ${monitor.name}`}
            >
              {#each strip as entry, i (i)}
                {#if entry}
                  <span
                    class={[
                      "beat min-w-0 flex-1 rounded-[2px] transition-transform hover:scale-y-110",
                      entry.status === "ok"
                        ? "h-full bg-success/80 hover:bg-success"
                        : "h-3/5 bg-destructive/85 hover:bg-destructive",
                    ]}
                    style:animation-delay={`${i * 12}ms`}
                    role="presentation"
                    onpointerenter={(event) => {
                      const r = (event.currentTarget as HTMLElement).getBoundingClientRect();
                      hover = { run: entry, x: r.left + r.width / 2, y: r.top };
                    }}
                    onpointerleave={() => (hover = null)}
                  ></span>
                {:else}
                  <span class="h-full min-w-0 flex-1 rounded-[2px] bg-muted"></span>
                {/if}
              {/each}
            </div>
            <p class="mt-1 flex justify-between text-2xs text-subtle">
              <span>Older</span><span>Now</span>
            </p>
          </div>

          <div class="flex items-center gap-6">
            <div class="text-right">
              <p class="tabular text-[0.8125rem] font-medium">
                {monitor.uptime_pct === null
                  ? "—"
                  : `${monitor.uptime_pct.toFixed(Number.isInteger(monitor.uptime_pct) ? 0 : 2)}%`}
              </p>
              <p class="text-2xs text-muted-foreground">Uptime</p>
            </div>
            <div class="flex items-center gap-3">
              <Sparkline
                values={latencies(monitor.id)}
                color="chart-1"
                width={84}
                height={26}
                label={`${monitor.name} response time`}
              />
              <div class="w-16 text-right">
                <p class="tabular text-[0.8125rem] font-medium">
                  {monitor.avg_latency_ms === null ? "—" : formatDuration(monitor.avg_latency_ms)}
                </p>
                <p class="text-2xs text-muted-foreground">Average</p>
              </div>
            </div>
            <DropdownMenu.Root>
              <DropdownMenu.Trigger>
                {#snippet child({ props })}
                  <Button
                    {...props}
                    variant="ghost"
                    size="icon-sm"
                    class="size-7 text-muted-foreground"
                    aria-label="Monitor actions"
                  >
                    <Ellipsis />
                  </Button>
                {/snippet}
              </DropdownMenu.Trigger>
              <DropdownMenu.Content align="end" class="w-40">
                <DropdownMenu.Item onSelect={() => run(monitor.id)}>
                  <Play />Run now
                </DropdownMenu.Item>
                <DropdownMenu.Separator />
                <DropdownMenu.Item
                  variant="destructive"
                  onSelect={() => ((deleting = monitor), (deleteOpen = true))}
                >
                  <Trash2 />Delete
                </DropdownMenu.Item>
              </DropdownMenu.Content>
            </DropdownMenu.Root>
          </div>
        </li>
      {/each}
    </ul>
  </Panel>

  {#if runs.length}
    <Panel title="Recent checks" flush>
      <ul class="divide-y border-t">
        {#each runs.slice(0, 10) as entry (entry.id)}
          <li class="flex items-center gap-3 px-4 py-2 text-[0.8125rem]">
            {#if entry.status === "ok"}
              <CircleCheck class="size-3.5 shrink-0 text-success" aria-label="Up" />
            {:else}
              <OctagonX class="size-3.5 shrink-0 text-destructive" aria-label="Down" />
            {/if}
            <span class="font-medium">{entry.monitor_name}</span>
            {#if entry.http_status}
              <span class="tabular text-xs text-muted-foreground">HTTP {entry.http_status}</span>
            {/if}
            {#if entry.error}<span class="truncate text-xs text-destructive">
                {entry.error}
              </span>{/if}
            <span class="tabular ms-auto text-xs whitespace-nowrap text-muted-foreground">
              {formatDuration(entry.latency_ms)} · {relativeTime(entry.ts_us)}
            </span>
          </li>
        {/each}
      </ul>
    </Panel>
  {/if}
{/if}

{#if hover}
  <div
    class="pointer-events-none fixed z-50 -translate-x-1/2 -translate-y-full rounded-lg border bg-popover/95 px-3 py-2 text-xs shadow-float backdrop-blur-sm"
    style:left={`${hover.x}px`}
    style:top={`${hover.y - 8}px`}
  >
    <p class={["font-medium", hover.run.status === "ok" ? "text-success" : "text-destructive"]}>
      {hover.run.status === "ok" ? "Up" : "Down"}{hover.run.http_status
        ? ` · HTTP ${hover.run.http_status}`
        : ""}
    </p>
    <p class="tabular text-muted-foreground">
      {formatDuration(hover.run.latency_ms)} · {formatInstant(hover.run.ts_us)}
    </p>
    {#if hover.run.error}<p class="max-w-56 truncate text-destructive">{hover.run.error}</p>{/if}
  </div>
{/if}

<ConfirmDialog
  bind:open={deleteOpen}
  title={`Delete ${deleting?.name ?? "monitor"}?`}
  description="The monitor stops running and its history is removed."
  confirmLabel="Delete monitor"
  destructive
  onConfirm={remove}
/>

<FormDialog
  bind:open={createOpen}
  title="Add monitor"
  description="Check an endpoint on a schedule and record whether it is up."
  submitLabel="Add monitor"
  onSubmit={submit}
>
  <Field id="mon-name" label="Name">
    <Input id="mon-name" bind:value={name} placeholder="checkout-health" autocomplete="off" />
  </Field>
  <Field id="mon-kind" label="Check">
    <Choice
      id="mon-kind"
      bind:value={kind}
      options={[
        { value: "http", label: "HTTP request", hint: "Expects a status code" },
        { value: "tcp", label: "TCP connection", hint: "Expects the port to accept" },
      ]}
    />
  </Field>
  <Field id="mon-target" label={kind === "http" ? "URL" : "Host and port"}>
    <Input
      id="mon-target"
      bind:value={target}
      placeholder={kind === "http" ? "https://example.com/health" : "db.internal:5432"}
      autocomplete="off"
    />
  </Field>
  {#if kind === "http"}
    <Field id="mon-status" label="Expected status">
      <Input id="mon-status" bind:value={expected} inputmode="numeric" class="w-28" />
    </Field>
  {/if}
</FormDialog>

<style>
  .beat {
    transform-origin: bottom;
    animation: beat-in 500ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes beat-in {
    from {
      transform: scaleY(0.2);
      opacity: 0;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .beat {
      animation: none;
    }
  }
</style>
