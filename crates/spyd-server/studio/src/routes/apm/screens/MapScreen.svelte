<script lang="ts">
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { api } from "$lib/api";
  import ServiceMap from "../ServiceMap.svelte";
  import Panel from "../Panel.svelte";
  import Empty from "../Empty.svelte";
  import { apm } from "../apm.svelte";
  import type { MapEdge, MapNode } from "../types";

  let nodes = $state<MapNode[] | null>(null);
  let edges = $state<MapEdge[]>([]);
  let failure = $state("");

  $effect(() => {
    void apm.tick;
    failure = "";
    api<{ nodes: MapNode[]; edges: MapEdge[] }>("/v1/apm/service-map")
      .then((m) => {
        nodes = m.nodes;
        edges = m.edges;
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load the service map.";
      });
  });
</script>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !nodes}
  <Skeleton class="h-[520px] rounded-xl" />
{:else if !nodes.length}
  <Panel>
    <Empty
      art="map"
      title="No dependencies yet"
      description="The map fills in as traces show services calling each other and their datastores."
    />
  </Panel>
{:else}
  <ServiceMap {nodes} {edges} onSelect={(id) => apm.go("services", id)} />
  <p class="px-1 text-xs text-muted-foreground">
    Hover a service to trace its neighbours, select it to open the service. Drag to pan; hold Ctrl
    and scroll to zoom.
  </p>
{/if}
