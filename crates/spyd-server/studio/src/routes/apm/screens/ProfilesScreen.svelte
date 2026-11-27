<script lang="ts">
  import Search from "@lucide/svelte/icons/search";
  import { Input } from "$lib/components/ui/input";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import Choice from "$lib/components/common/Choice.svelte";
  import FlameGraph, { type FlameNode } from "$lib/components/charts/FlameGraph.svelte";
  import { api } from "$lib/api";
  import { formatCompact, formatDuration } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import Panel from "../Panel.svelte";
  import Empty from "../Empty.svelte";
  import { apm } from "../apm.svelte";
  import { serviceTone, type Profile } from "../types";

  let service = $state("");
  let services = $state<string[]>([]);
  let profiles = $state<Profile[] | null>(null);
  let flame = $state<FlameNode | null>(null);
  let failure = $state("");
  let find = $state("");

  $effect(() => {
    void apm.tick;
    const query = service ? `?service=${encodeURIComponent(service)}` : "";
    failure = "";
    api<{ profiles: Profile[]; flamegraph: FlameNode }>(`/v1/apm/profiles${query}`)
      .then((r) => {
        profiles = r.profiles;
        flame = r.flamegraph;
        if (!service) services = [...new Set(r.profiles.map((p) => p.service))].sort();
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load profiles.";
      });
  });

  /** The functions that spend the most time themselves (self time). */
  const hottest = $derived.by(() => {
    if (!flame) return [];
    const self: Record<string, number> = {};
    const walk = (node: FlameNode): void => {
      const childTotal = node.children.reduce((sum, c) => sum + c.value, 0);
      const own = node.value - childTotal;
      if (own > 0 && node !== flame) self[node.name] = (self[node.name] ?? 0) + own;
      node.children.forEach(walk);
    };
    walk(flame);
    return Object.entries(self)
      .sort((a, b) => b[1] - a[1])
      .slice(0, 8);
  });
  const unit = $derived(profiles?.[0]?.unit ?? "samples");
</script>

<div class="flex flex-wrap items-center gap-2">
  <div class="w-52">
    <Choice
      bind:value={service}
      options={[
        { value: "", label: "All services" },
        ...services.map((s) => ({ value: s, label: s })),
      ]}
      label="Service"
      class="h-8"
    />
  </div>
  <div class="relative">
    <Search
      class="pointer-events-none absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2 text-muted-foreground"
    />
    <Input
      bind:value={find}
      placeholder="Highlight a function"
      class="h-8 w-60 ps-8 text-[0.8125rem]"
    />
  </div>
</div>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !profiles || !flame}
  <Skeleton class="h-80 rounded-xl" />
{:else if !profiles.length || !flame.value}
  <Panel>
    <Empty
      art="profiles"
      title="No profiles yet"
      description="Send CPU or memory samples to /v1/profiles to see where services spend their time."
    />
  </Panel>
{:else}
  <Panel
    title="Flame graph"
    subtitle={`${formatCompact(flame.value)} ${unit} from ${profiles.length} profiles · click a frame to zoom`}
  >
    <FlameGraph root={flame} {unit} highlight={find} label="Flame graph of sampled stacks" />
  </Panel>
  <div class="grid gap-3 xl:grid-cols-2">
    <Panel title="Hottest functions" subtitle="By time spent in the function itself" flush>
      <ul class="divide-y border-t">
        {#each hottest as [name, value] (name)}
          <li class="flex items-center gap-3 px-4 py-2 text-[0.8125rem]">
            <button
              type="button"
              class="min-w-0 flex-1 truncate text-left font-mono text-xs hover:text-primary"
              onclick={() => (find = name)}
            >
              {name}
            </button>
            <span class="h-1.5 w-28 overflow-hidden rounded-full bg-muted">
              <span
                class="block h-full rounded-full bg-tone-coral"
                style:width={`${(value / flame.value) * 100}%`}
              ></span>
            </span>
            <span class="tabular w-12 text-right text-xs text-muted-foreground">
              {((value / flame.value) * 100).toFixed(1)}%
            </span>
          </li>
        {/each}
      </ul>
    </Panel>
    <Panel title="Profiles" subtitle="Most recent first" flush>
      <ul class="divide-y border-t">
        {#each profiles.slice(0, 8) as profile (profile.id)}
          <li class="flex items-center gap-3 px-4 py-2 text-[0.8125rem]">
            <span class={["size-2 shrink-0 rounded-full", serviceTone(profile.service).dot]}></span>
            <span class="font-medium">{profile.service}</span>
            <span class="text-xs text-muted-foreground">{profile.profile_type}</span>
            {#if profile.trace_id}
              <button
                type="button"
                class="text-xs text-primary hover:underline"
                onclick={() => apm.openTrace(profile.trace_id)}
              >
                Trace
              </button>
            {/if}
            <span class="tabular ms-auto text-xs whitespace-nowrap text-muted-foreground">
              {formatDuration(profile.duration_ms)} · {relativeTime(profile.ts_us)}
            </span>
          </li>
        {/each}
      </ul>
    </Panel>
  </div>
{/if}
