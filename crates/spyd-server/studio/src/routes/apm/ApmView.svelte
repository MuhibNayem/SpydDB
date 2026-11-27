<script lang="ts">
  import Waypoints from "@lucide/svelte/icons/waypoints";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import Radio from "@lucide/svelte/icons/radio";
  import { Button } from "$lib/components/ui/button";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import TraceSheet from "./TraceSheet.svelte";
  import ServicesScreen from "./screens/ServicesScreen.svelte";
  import ServiceDetail from "./screens/ServiceDetail.svelte";
  import TracesScreen from "./screens/TracesScreen.svelte";
  import MapScreen from "./screens/MapScreen.svelte";
  import ErrorsScreen from "./screens/ErrorsScreen.svelte";
  import BrowserScreen from "./screens/BrowserScreen.svelte";
  import SyntheticsScreen from "./screens/SyntheticsScreen.svelte";
  import ProfilesScreen from "./screens/ProfilesScreen.svelte";
  import SamplingScreen from "./screens/SamplingScreen.svelte";
  import { RANGES, SECTIONS, apm, type Range } from "./apm.svelte";

  const DESCRIPTIONS: Record<string, string> = {
    services: "Request rate, errors and latency for every instrumented service.",
    traces: "Find individual requests by duration, outcome and service.",
    map: "How services call each other and the datastores behind them.",
    errors: "Failures grouped by cause, with stack traces and sample requests.",
    browser: "How pages feel to real visitors, measured by Core Web Vitals.",
    synthetics: "Scheduled checks that keep watch on your endpoints.",
    profiles: "Where services spend CPU and memory, frame by frame.",
    sampling: "Which traces are stored once they finish.",
  };

  const section = $derived(apm.section);
  const label = $derived(SECTIONS.find((s) => s.id === section)?.label ?? "Services");
  const timeless = $derived(
    section === "browser" ||
      section === "synthetics" ||
      section === "profiles" ||
      section === "sampling" ||
      section === "map",
  );

  // Live mode reloads the current screen every 30 seconds.
  $effect(() => {
    if (!apm.live) return;
    const timer = setInterval(() => apm.refresh(), 30_000);
    return () => clearInterval(timer);
  });
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <div class="flex flex-wrap items-start gap-x-6 gap-y-3">
    <div class="min-w-64 flex-1">
      <PageHeader
        title={section === "services" && apm.detail ? "Service" : label}
        description={DESCRIPTIONS[section]}
        icon={Waypoints}
        tone="coral"
      />
    </div>
    <div class="flex flex-wrap items-center gap-2">
      {#if !timeless}
        <ToggleGroup.Root
          type="single"
          variant="outline"
          size="sm"
          value={apm.range}
          onValueChange={(next) => next && apm.setRange(next as Range)}
          aria-label="Time range"
        >
          {#each RANGES as range (range.value)}
            <ToggleGroup.Item value={range.value} class="tabular px-2.5 text-xs">
              {range.label}
            </ToggleGroup.Item>
          {/each}
        </ToggleGroup.Root>
      {/if}
      {#if section !== "sampling"}
        <Tooltip.Root>
          <Tooltip.Trigger>
            {#snippet child({ props })}
              <Button
                {...props}
                variant={apm.live ? "secondary" : "ghost"}
                size="sm"
                class={["h-8 gap-1.5", apm.live ? "text-success" : "text-muted-foreground"]}
                aria-pressed={apm.live}
                onclick={() => (apm.live = !apm.live)}
              >
                <Radio />Live
              </Button>
            {/snippet}
          </Tooltip.Trigger>
          <Tooltip.Content>
            {apm.live ? "Refreshing every 30 seconds" : "Refresh every 30 seconds"}
          </Tooltip.Content>
        </Tooltip.Root>
        <Button
          variant="ghost"
          size="icon-sm"
          class="size-8"
          aria-label="Refresh"
          onclick={() => apm.refresh()}
        >
          <RefreshCw />
        </Button>
      {/if}
    </div>
  </div>

  <div class="flex min-w-0 flex-col gap-3">
    {#if section === "services" && apm.detail}
      {#key apm.detail}<ServiceDetail service={apm.detail} />{/key}
    {:else if section === "services"}
      <ServicesScreen />
    {:else if section === "traces"}
      <TracesScreen />
    {:else if section === "map"}
      <MapScreen />
    {:else if section === "errors"}
      <ErrorsScreen />
    {:else if section === "browser"}
      <BrowserScreen />
    {:else if section === "synthetics"}
      <SyntheticsScreen />
    {:else if section === "profiles"}
      <ProfilesScreen />
    {:else}
      <SamplingScreen />
    {/if}
  </div>
</div>

<TraceSheet bind:open={apm.traceOpen} traceId={apm.traceId} />
