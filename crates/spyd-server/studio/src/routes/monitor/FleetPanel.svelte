<script lang="ts">
  import Radio from "@lucide/svelte/icons/radio";
  import ShieldCheck from "@lucide/svelte/icons/shield-check";
  import Globe from "@lucide/svelte/icons/globe";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Switch } from "$lib/components/ui/switch";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { api } from "$lib/api";
  import { formatCompact, formatDuration } from "$lib/format";
  import { relativeTime } from "$lib/time";
  import { auth } from "$lib/session.svelte";
  import { ENVIRONMENT_LABEL, fleet, type ClusterStatus } from "$lib/fleet.svelte";

  // The fleet always comes from this server, whichever cluster is browsed.
  $effect(() => fleet.use());

  const STATUS: Record<ClusterStatus, string> = {
    connected: "● Connected",
    connecting: "◌ Connecting",
    waiting: "◌ Waiting for it to dial in",
    reconnecting: "◌ Reconnecting",
    unreachable: "✕ Unreachable",
    auth_failed: "✕ Credential refused",
  };

  const columns: GridColumn[] = [
    { id: "name", label: "Cluster", width: 180 },
    { id: "status", label: "Status", width: 160 },
    { id: "environment", label: "Environment", width: 120 },
    { id: "nodes", label: "Nodes up", width: 100 },
    { id: "active", label: "Running", numeric: true, width: 90 },
    { id: "p99", label: "p99", numeric: true, width: 90 },
    { id: "rtt", label: "Round trip", numeric: true, width: 100 },
    { id: "security", label: "Shares security", width: 140 },
    { id: "seen", label: "Last update", width: 120 },
  ];

  const rows = $derived<GridRow[]>(
    fleet.clusters.map((cluster) => {
      const summary = cluster.summary;
      const topology = summary?.topology;
      return {
        name: cluster.is_local ? `${cluster.name} (this server)` : cluster.name,
        key: cluster.name,
        local: cluster.is_local,
        dial_in: cluster.dial_in,
        status: STATUS[cluster.status],
        environment: ENVIRONMENT_LABEL[cluster.environment],
        nodes: topology ? `${topology.healthy_nodes ?? 0} of ${topology.nodes ?? 0}` : null,
        active: summary?.active_queries ?? null,
        p99:
          summary?.p99_query_ms === undefined || summary?.p99_query_ms === null
            ? null
            : formatDuration(summary.p99_query_ms),
        rtt: cluster.rtt_ms === null ? null : `${cluster.rtt_ms} ms`,
        security: topology?.security
          ? topology.security.sync_enabled
            ? `On · v${topology.security.version}`
            : `Off · v${topology.security.version}`
          : null,
        seen: cluster.last_event_us ? relativeTime(cluster.last_event_us) : "never",
        error: cluster.last_error,
      };
    }),
  );

  const connected = $derived(fleet.clusters.filter((c) => c.status === "connected").length);

  async function open(row: GridRow): Promise<void> {
    if (row["dial_in"]) return;
    try {
      await auth.switchCluster(row["local"] ? "" : String(row["key"]));
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not open that cluster.");
    }
  }

  // ---- Security sharing --------------------------------------------------

  interface SyncView {
    state: { version: number; fingerprint: string; sync_enabled: boolean; local_node_id: string };
    nodes: { node_id: string; is_local: boolean; enabled: boolean; reachable: boolean }[];
    links: { name: string; enabled: boolean; dial_in?: boolean }[];
    peers: { peer: string; kind: string; ok: boolean; at_us: number; error: string | null }[];
  }

  let sync = $state<SyncView | null>(null);
  let saving = $state("");

  async function loadSync(): Promise<void> {
    try {
      sync = await api<SyncView>("/v1/cluster/security/sync", { hub: true });
    } catch {
      sync = null;
    }
  }

  $effect(() => {
    void loadSync();
  });

  async function setSharing(target: { node_id?: string; link?: string }, enabled: boolean) {
    saving = target.node_id ? `node:${target.node_id}` : `link:${target.link ?? ""}`;
    try {
      sync = await api<SyncView>("/v1/cluster/security/sync", {
        method: "PUT",
        body: { ...target, enabled },
        hub: true,
      });
      toast.success(enabled ? "Sharing turned on" : "Sharing turned off");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not change sharing.");
    } finally {
      saving = "";
    }
  }

  function peer(kind: "node" | "link", name: string) {
    return sync?.peers.find((entry) => entry.kind === kind && entry.peer === name) ?? null;
  }
</script>

<div class="flex flex-col gap-3">
  {#if fleet.problem}
    <p class="rounded-md bg-warning-soft px-3 py-2 text-[0.8125rem] text-warning">
      {fleet.problem}
    </p>
  {/if}
  <p class="flex items-center gap-2 text-xs text-muted-foreground">
    <Radio class={["size-3.5", fleet.live ? "text-success" : ""]} />
    {fleet.live ? "Live" : "Connecting to the fleet stream…"} · {connected} of {fleet.clusters
      .length}
    clusters connected
  </p>
  <div class="flex min-h-72 flex-col">
    <LocalGrid label="Fleet" {columns} {rows} rowKey={(row) => String(row["key"])} onRowOpen={open}>
      {#snippet rowActions(row)}
        {#if row["dial_in"]}
          <span
            class="px-2 text-xs text-muted-foreground"
            title="This cluster dials in to publish telemetry and cannot be browsed from the hub"
          >
            Dial-in
          </span>
        {:else}
          <Button
            variant="ghost"
            size="sm"
            class="h-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100"
            onclick={() => open(row)}
          >
            Open
          </Button>
        {/if}
      {/snippet}
      {#snippet empty()}
        <EmptyState
          icon={Globe}
          title="No linked clusters"
          description="Link another cluster under Cluster to watch and browse it from here."
        />
      {/snippet}
    </LocalGrid>
  </div>

  {#if sync}
    <section class="rounded-lg border bg-card shadow-panel">
      <header class="flex items-center gap-2 border-b px-4 py-3">
        <ShieldCheck class="size-4 text-muted-foreground" />
        <div class="min-w-0 flex-1">
          <h2 class="text-[0.8125rem] font-medium">Shared roles and policies</h2>
          <p class="text-xs text-muted-foreground">
            Nodes and linked clusters that opt in receive every role and policy change before it is
            acknowledged. Others keep their own, and are not asked to answer distributed reads under
            different rules.
          </p>
        </div>
        <span class="tabular text-xs text-muted-foreground">Version {sync.state.version}</span>
      </header>
      <ul class="divide-y">
        {#each sync.nodes as node (node.node_id)}
          {@const outcome = peer("node", node.node_id)}
          <li class="flex items-center gap-3 px-4 py-2.5 text-[0.8125rem]">
            <span class="min-w-0 flex-1">
              <span class="font-medium">{node.node_id}</span>
              <span class="text-xs text-muted-foreground">
                {node.is_local ? "this node" : "node"}{node.reachable ? "" : " · unreachable"}
              </span>
              {#if outcome && !node.is_local}
                <span
                  class={[
                    "block text-xs",
                    outcome.ok ? "text-muted-foreground" : "text-destructive",
                  ]}
                >
                  {outcome.ok ? `In step · ${relativeTime(outcome.at_us)}` : outcome.error}
                </span>
              {/if}
            </span>
            <Switch
              checked={node.enabled}
              disabled={saving === `node:${node.node_id}`}
              aria-label={`Share security with ${node.node_id}`}
              onCheckedChange={(enabled) => setSharing({ node_id: node.node_id }, enabled)}
            />
          </li>
        {/each}
        {#each sync.links as link (link.name)}
          {@const outcome = peer("link", link.name)}
          <li class="flex items-center gap-3 px-4 py-2.5 text-[0.8125rem]">
            <span class="min-w-0 flex-1">
              <span class="font-medium">{link.name}</span>
              <span class="text-xs text-muted-foreground">
                {link.dial_in ? "dial-in cluster · push unavailable" : "linked cluster"}
              </span>
              {#if outcome}
                <span
                  class={[
                    "block text-xs",
                    outcome.ok ? "text-muted-foreground" : "text-destructive",
                  ]}
                >
                  {outcome.ok ? `In step · ${relativeTime(outcome.at_us)}` : outcome.error}
                </span>
              {/if}
            </span>
            <Switch
              checked={link.enabled}
              disabled={Boolean(link.dial_in) || saving === `link:${link.name}`}
              aria-label={`Share security with ${link.name}`}
              onCheckedChange={(enabled) => setSharing({ link: link.name }, enabled)}
            />
          </li>
        {/each}
      </ul>
      <p class="border-t px-4 py-2 text-2xs text-muted-foreground">
        Concurrent changes on two nodes keep the newer one. {formatCompact(sync.nodes.length)} nodes,
        {formatCompact(sync.links.length)} links.
      </p>
    </section>
  {/if}
</div>
