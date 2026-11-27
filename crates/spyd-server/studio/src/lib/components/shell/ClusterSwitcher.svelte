<script lang="ts">
  import Check from "@lucide/svelte/icons/check";
  import ChevronsUpDown from "@lucide/svelte/icons/chevrons-up-down";
  import Globe from "@lucide/svelte/icons/globe";
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import CircleDashed from "@lucide/svelte/icons/circle-dashed";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import KeyRound from "@lucide/svelte/icons/key-round";
  import { toast } from "svelte-sonner";
  import * as Popover from "$lib/components/ui/popover";
  import * as Command from "$lib/components/ui/command";
  import { Button } from "$lib/components/ui/button";
  import { auth } from "$lib/session.svelte";
  import {
    ENVIRONMENT_LABEL,
    fleet,
    type ClusterStatus,
    type FleetCluster,
  } from "$lib/fleet.svelte";

  let open = $state(false);
  const remote = $derived(fleet.clusters.filter((cluster) => !cluster.is_local));

  // Follow the fleet only while signed in to a server that has links.
  $effect(() => {
    if (!auth.hubSession?.can_manage) return;
    return fleet.use();
  });

  const STATUS: Record<ClusterStatus, { label: string; icon: typeof Check; tone: string }> = {
    connected: { label: "Connected", icon: CircleCheck, tone: "text-success" },
    connecting: { label: "Connecting", icon: CircleDashed, tone: "text-muted-foreground" },
    waiting: { label: "Waiting for it", icon: CircleDashed, tone: "text-muted-foreground" },
    reconnecting: { label: "Reconnecting", icon: CircleDashed, tone: "text-warning" },
    unreachable: { label: "Unreachable", icon: OctagonX, tone: "text-destructive" },
    auth_failed: { label: "Credential refused", icon: KeyRound, tone: "text-destructive" },
  };

  function detail(cluster: FleetCluster): string {
    const parts = [STATUS[cluster.status].label, ENVIRONMENT_LABEL[cluster.environment]];
    if (cluster.dial_in) parts.push("Watch only");
    return parts.join(" · ");
  }

  async function choose(name: string): Promise<void> {
    open = false;
    try {
      await auth.switchCluster(name);
      toast.success(name ? `Viewing ${name}` : "Back to this cluster");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not open that cluster.");
    }
  }
</script>

{#if remote.length || auth.cluster}
  <Popover.Root bind:open>
    <Popover.Trigger>
      {#snippet child({ props })}
        <Button
          {...props}
          variant="outline"
          size="sm"
          class="h-8 gap-2 font-normal"
          aria-label="Cluster"
        >
          <Globe class="text-muted-foreground" />
          <span class="max-w-40 truncate font-medium">{auth.cluster || "This cluster"}</span>
          <ChevronsUpDown class="text-muted-foreground" />
        </Button>
      {/snippet}
    </Popover.Trigger>
    <Popover.Content class="w-72 p-0" align="end">
      <Command.Root>
        {#if remote.length > 6}<Command.Input placeholder="Find a cluster" />{/if}
        <Command.List>
          <Command.Empty>No cluster found.</Command.Empty>
          <Command.Group heading="Clusters">
            <Command.Item value="this cluster" onSelect={() => choose("")}>
              <span class="truncate">This cluster</span>
              {#if !auth.cluster}<Check class="ms-auto" />{/if}
            </Command.Item>
            {#each remote as cluster (cluster.name)}
              {@const status = STATUS[cluster.status]}
              <Command.Item
                value={cluster.name}
                disabled={cluster.dial_in}
                onSelect={() => choose(cluster.name)}
              >
                <span class="flex min-w-0 flex-col">
                  <span class="truncate">{cluster.name}</span>
                  <span class="flex items-center gap-1 text-2xs text-muted-foreground">
                    <status.icon class={["size-3", status.tone]} />{detail(cluster)}
                  </span>
                </span>
                {#if auth.cluster === cluster.name}<Check class="ms-auto" />{/if}
              </Command.Item>
            {/each}
          </Command.Group>
        </Command.List>
      </Command.Root>
    </Popover.Content>
  </Popover.Root>
{/if}
