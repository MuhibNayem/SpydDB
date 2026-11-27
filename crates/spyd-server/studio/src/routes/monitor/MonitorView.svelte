<script lang="ts">
  import { onDestroy, onMount } from "svelte";
  import Activity from "@lucide/svelte/icons/activity";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import Wrench from "@lucide/svelte/icons/wrench";
  import Server from "@lucide/svelte/icons/server";
  import Network from "@lucide/svelte/icons/network";
  import Plus from "@lucide/svelte/icons/plus";
  import Ellipsis from "@lucide/svelte/icons/ellipsis";
  import Square from "@lucide/svelte/icons/square";
  import Copy from "@lucide/svelte/icons/copy";
  import ShieldAlert from "@lucide/svelte/icons/shield-alert";
  import Crown from "@lucide/svelte/icons/crown";
  import FlaskConical from "@lucide/svelte/icons/flask-conical";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import ConfirmDialog from "$lib/components/common/ConfirmDialog.svelte";
  import FormDialog from "$lib/components/common/FormDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import Chart from "$lib/components/charts/Chart.svelte";
  import FleetPanel from "./FleetPanel.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { api, runQuery } from "$lib/api";
  import { auth } from "$lib/session.svelte";
  import { formatBytes, formatCompact, formatDuration, formatNumber } from "$lib/format";
  import { unwrap } from "$lib/spydql";
  import { formatInstant } from "$lib/time";

  interface Stats {
    active_connections: number;
    connections_total: number;
    authentication_failures_total: number;
    queries_total: number;
    queries_failed_total: number;
    queries_cancelled_total: number;
    bytes_in_total: number;
    bytes_out_total: number;
    http_requests_total: number;
    http_requests_failed_total: number;
    query_latency_buckets: number[];
    query_latency_count: number;
    query_latency_sum_micros: number;
    pool: { active: number; waiting: number; max_workers: number; max_waiting: number };
  }

  interface Health {
    status: string;
    draining: boolean;
    storage: string;
    version: string;
  }

  interface Replication {
    fencing: {
      fencing_epoch: number;
      role: string;
      primary_node_id: string;
      lease_until_us: number;
    };
    local_head_lsn: number;
    replica_applied_lsn: number | null;
    follower: unknown;
  }

  interface ClusterNode {
    node_id: string;
    http_url: string;
    role: string;
    status: string;
    zone: string | null;
    joined_us: number;
  }

  interface ShardedCollection {
    collection: string;
    shard_key: string;
    strategy: string;
    shards: { shard_id: number; primary_node: string; state: string; estimated_rows: number }[];
  }

  interface Topology {
    local_node_id: string;
    coordinator_leader: string | null;
    generation: number;
    nodes: ClusterNode[];
    collections: ShardedCollection[];
  }

  interface RaftGroup {
    group_id: string | number;
    leader: string | number | null;
    term: number;
    is_leader: boolean;
    peers: unknown[];
    committed: number;
    applied: number;
  }

  let stats = $state<Stats | null>(null);
  let health = $state<Health | null>(null);
  let replication = $state<Replication | null>(null);
  let topology = $state<Topology | null>(null);
  let raft = $state<RaftGroup[]>([]);
  let engine = $state<GridRow[]>([]);
  let activeQueries = $state<GridRow[]>([]);
  let loading = $state(false);
  let failure = $state("");
  let interval = $state("5");
  let tab = $state("engine");

  // Throughput samples, collected while this page is open.
  const MAX_SAMPLES = 60;
  let samples = $state<{ at: number; queries: number; failed: number }[]>([]);
  let previous: { at: number; queries: number; failed: number } | null = null;

  async function refresh(): Promise<void> {
    loading = true;
    try {
      const [
        nextStats,
        nextHealth,
        nextReplication,
        nextTopology,
        nextRaft,
        engineResult,
        activeResult,
      ] = await Promise.all([
        api<Stats>("/v1/stats"),
        api<Health>("/v1/health"),
        api<Replication>("/v1/replication/status").catch(() => null),
        api<Topology>("/v1/cluster/topology").catch(() => null),
        api<{ groups: RaftGroup[] }>("/v1/cluster/raft/groups").catch(() => ({ groups: [] })),
        runQuery("system | stats all"),
        runQuery("system | queries active"),
      ]);
      const now = Date.now();
      const current = {
        at: now,
        queries: nextStats.queries_total,
        failed: nextStats.queries_failed_total,
      };
      if (previous && now > previous.at) {
        const seconds = (now - previous.at) / 1000;
        samples = [
          ...samples,
          {
            at: now,
            queries: Math.max(0, (current.queries - previous.queries) / seconds),
            failed: Math.max(0, (current.failed - previous.failed) / seconds),
          },
        ].slice(-MAX_SAMPLES);
      }
      previous = current;
      stats = nextStats;
      health = nextHealth;
      replication = nextReplication;
      topology = nextTopology;
      raft = nextRaft.groups;
      engine = engineResult.rows.map((row) => {
        const metric = String(unwrap(row[0]));
        const [group, ...rest] = metric.split(".");
        return {
          area: humanize(rest.length ? (group ?? "") : "catalog"),
          metric: humanize(rest.length ? rest.join(" ") : metric),
          value: Number(unwrap(row[1])),
        };
      });
      activeQueries = activeResult.rows
        .map((row) => ({
          id: Number(unwrap(row[0])),
          elapsed: Number(unwrap(row[1])),
          statement: String(unwrap(row[2])),
        }))
        .filter((row) => row.statement !== "system | queries active");
      failure = "";
    } catch (error) {
      failure = error instanceof Error ? error.message : "Could not load metrics.";
    } finally {
      loading = false;
    }
  }

  // Plain names for engine internals.
  const WORDS: Record<string, string> = {
    wal: "write-ahead log",
    lsn: "log position",
    ilm: "lifecycle",
    hnsw: "vector",
    rls: "row policies",
  };

  function humanize(text: string): string {
    const words = text
      .replace(/[._]/g, " ")
      .trim()
      .split(/\s+/)
      .map((word) => WORDS[word.toLowerCase()] ?? word)
      .join(" ");
    return words.charAt(0).toUpperCase() + words.slice(1);
  }

  let timer: ReturnType<typeof setInterval> | null = null;
  $effect(() => {
    if (timer) clearInterval(timer);
    timer = interval === "off" ? null : setInterval(() => void refresh(), Number(interval) * 1000);
  });
  onMount(() => void refresh());
  onDestroy(() => {
    if (timer) clearInterval(timer);
  });

  // ---- Derived figures -------------------------------------------------------

  const avgLatency = $derived(
    stats && stats.query_latency_count
      ? stats.query_latency_sum_micros / stats.query_latency_count / 1000
      : null,
  );
  const latestRate = $derived(samples.at(-1)?.queries ?? null);
  const failureRate = $derived(
    stats && stats.queries_total ? (stats.queries_failed_total / stats.queries_total) * 100 : 0,
  );

  const BUCKET_LABELS = [
    "≤ 1 ms",
    "1–5 ms",
    "5–10 ms",
    "10–50 ms",
    "50–100 ms",
    "0.1–0.5 s",
    "0.5–1 s",
    "1–5 s",
    "> 5 s",
  ];
  // The server reports cumulative buckets: each holds every query at or under its bound.
  const latencyCounts = $derived.by(() => {
    if (!stats) return [];
    const counts: number[] = [];
    let below = 0;
    for (const bucket of stats.query_latency_buckets) {
      counts.push(Math.max(0, bucket - below));
      below = bucket;
    }
    counts.push(Math.max(0, stats.query_latency_count - below));
    return counts;
  });

  const throughputLabels = $derived(
    samples.map((sample) =>
      new Date(sample.at).toLocaleTimeString([], { minute: "2-digit", second: "2-digit" }),
    ),
  );

  const engineColumns: GridColumn[] = [
    { id: "area", label: "Area", width: 160 },
    { id: "metric", label: "Metric", width: 260 },
    { id: "value", label: "Value", numeric: true, width: 140 },
  ];

  const queryColumns: GridColumn[] = [
    { id: "id", label: "ID", numeric: true, width: 90 },
    { id: "elapsed", label: "Running for (ms)", numeric: true, width: 150 },
    { id: "statement", label: "Statement", width: 520 },
  ];

  const nodeColumns: GridColumn[] = [
    { id: "node", label: "Node", width: 160 },
    { id: "role", label: "Role", width: 120 },
    { id: "status", label: "Status", width: 120 },
    { id: "zone", label: "Zone", width: 120 },
    { id: "address", label: "Address", width: 260 },
    { id: "joined", label: "Joined", width: 180 },
  ];
  const nodeRows = $derived<GridRow[]>(
    (topology?.nodes ?? []).map((node) => ({
      node: node.node_id,
      role: humanize(String(node.role)),
      status: humanize(String(node.status)),
      zone: node.zone,
      address: node.http_url,
      joined: formatInstant(node.joined_us),
    })),
  );

  const shardColumns: GridColumn[] = [
    { id: "collection", label: "Collection", width: 160 },
    { id: "key", label: "Shard key", width: 140 },
    { id: "strategy", label: "Strategy", width: 110 },
    { id: "shard", label: "Shard", numeric: true, width: 90 },
    { id: "node", label: "Primary node", width: 160 },
    { id: "state", label: "State", width: 120 },
    { id: "rows", label: "Rows (est.)", numeric: true, width: 120 },
  ];
  const shardRows = $derived<GridRow[]>(
    (topology?.collections ?? []).flatMap((entry) =>
      entry.shards.map((shard) => ({
        key: `${entry.collection}:${shard.shard_id}`,
        collection: entry.collection,
        shard_key: entry.shard_key,
        strategy: humanize(String(entry.strategy)),
        shard: shard.shard_id,
        node: shard.primary_node,
        state: humanize(shard.state),
        rows: shard.estimated_rows,
      })),
    ),
  );

  // ---- Actions ---------------------------------------------------------------

  let confirm = $state<{
    title: string;
    description: string;
    statement?: string;
    label: string;
    destructive: boolean;
    run: () => Promise<void>;
  } | null>(null);
  let confirmOpen = $state(false);

  function ask(next: NonNullable<typeof confirm>): void {
    confirm = next;
    confirmOpen = true;
  }

  function cancelQuery(row: GridRow): void {
    ask({
      title: `Cancel query ${row["id"]}?`,
      description: "The statement stops and its caller receives an error.",
      statement: String(row["statement"]),
      label: "Cancel query",
      destructive: true,
      run: async () => {
        await api(`/v1/cancel/${row["id"]}`, { method: "POST" });
        toast.success("Cancel requested");
        await refresh();
      },
    });
  }

  function maintenance(): void {
    ask({
      title: "Run maintenance now?",
      description:
        "Reclaims space from old record versions and compacts storage. It runs in the background on its own schedule too.",
      statement: "maintain",
      label: "Run maintenance",
      destructive: false,
      run: async () => {
        await runQuery("maintain");
        toast.success("Maintenance finished");
        await refresh();
      },
    });
  }

  function drill(): void {
    ask({
      title: "Run a disaster-recovery drill?",
      description:
        "Checks how far the standby lags and how long a failover would take. No traffic is moved.",
      label: "Run drill",
      destructive: false,
      run: async () => {
        const result = await api<{
          ok: boolean;
          wal_lag_lsn: number;
          rpo_lag_events: number;
          rto_ms: number;
        }>("/v1/cluster/dr/drill", { body: {} });
        const message = `Lag ${formatNumber(result.wal_lag_lsn)} log entries, ${formatNumber(result.rpo_lag_events)} events behind, failover in ${formatDuration(result.rto_ms)}`;
        if (result.ok) toast.success(`Drill passed. ${message}`);
        else toast.warning(`Drill found problems. ${message}`);
      },
    });
  }

  async function syncCcr(): Promise<void> {
    try {
      await api("/v1/cluster/ccr/sync", { method: "POST" });
      toast.success("Cross-cluster replication synced");
      await refresh();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Sync failed.");
    }
  }

  type FormKind = "node" | "shard" | "promote" | "fence";
  let form = $state<FormKind>("node");
  let formOpen = $state(false);
  let nodeId = $state("");
  let nodeUrl = $state("");
  let nodeRole = $state("hybrid");
  let shardCollection = $state("");
  let shardKey = $state("");
  let shardStrategy = $state("hash");
  let shardCount = $state("4");
  let leaseMs = $state("15000");
  let epoch = $state("");

  function openForm(kind: FormKind): void {
    form = kind;
    nodeId = "";
    nodeUrl = "";
    nodeRole = "hybrid";
    shardCollection = "";
    shardKey = "";
    shardStrategy = "hash";
    shardCount = "4";
    leaseMs = "15000";
    epoch = String((replication?.fencing.fencing_epoch ?? 0) + 1);
    formOpen = true;
  }

  const formMeta = $derived(
    {
      node: {
        title: "Register a node",
        submit: "Register node",
        description: "Add a server to this cluster.",
      },
      shard: {
        title: "Shard a collection",
        submit: "Create shards",
        description: "Spread a collection's records across nodes by a key.",
      },
      promote: {
        title: "Promote a standby",
        submit: "Promote",
        description: "Make a standby the primary. Writes move to it once its lease starts.",
      },
      fence: {
        title: "Fence the old primary",
        submit: "Fence",
        description:
          "Reject writes from any node below this epoch, so two primaries never accept writes.",
      },
    }[form],
  );

  async function submitForm(): Promise<void> {
    if (form === "node") {
      if (!nodeId.trim() || !nodeUrl.trim())
        throw new Error("Enter the node name and its address.");
      await api("/v1/cluster/nodes", {
        body: { node_id: nodeId.trim(), http_url: nodeUrl.trim(), role: nodeRole },
      });
      toast.success("Node registered");
    } else if (form === "shard") {
      const count = Number(shardCount);
      if (!shardCollection.trim() || !shardKey.trim())
        throw new Error("Enter the collection and its shard key.");
      if (!Number.isInteger(count) || count < 2) throw new Error("Use at least 2 shards.");
      await api("/v1/cluster/shards", {
        body: {
          collection: shardCollection.trim(),
          shard_key: shardKey.trim(),
          strategy: shardStrategy,
          shard_count: count,
        },
      });
      toast.success("Collection sharded");
    } else if (form === "promote") {
      if (!nodeId.trim()) throw new Error("Enter the node to promote.");
      await api("/v1/replication/promote", {
        body: { node_id: nodeId.trim(), lease_ttl_ms: Number(leaseMs) || 15000 },
      });
      toast.success("Standby promoted");
    } else {
      const value = Number(epoch);
      if (!Number.isInteger(value) || value < 1) throw new Error("Enter a whole-number epoch.");
      await api("/v1/replication/fence", { body: { epoch: value, fenced_by: "studio" } });
      toast.success("Old primary fenced");
    }
    await refresh();
  }

  async function copy(text: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      toast.success("Statement copied");
    } catch {
      toast.error("The browser blocked clipboard access.");
    }
  }

  const healthStatus = $derived(
    !health
      ? "neutral"
      : health.status !== "ok" || health.storage !== "ok"
        ? "error"
        : health.draining
          ? "warning"
          : "ok",
  );
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <PageHeader
    title="Monitor"
    description="Engine health, load, and cluster state."
    icon={Activity}
    tone="sky"
  >
    {#snippet actions()}
      <ToggleGroup.Root
        type="single"
        variant="outline"
        size="sm"
        value={interval}
        onValueChange={(next) => next && (interval = next)}
        aria-label="Refresh every"
      >
        <ToggleGroup.Item value="off" class="px-2.5 text-xs">Paused</ToggleGroup.Item>
        <ToggleGroup.Item value="5" class="px-2.5 text-xs">5 s</ToggleGroup.Item>
        <ToggleGroup.Item value="15" class="px-2.5 text-xs">15 s</ToggleGroup.Item>
        <ToggleGroup.Item value="60" class="px-2.5 text-xs">1 min</ToggleGroup.Item>
      </ToggleGroup.Root>
      <Button
        variant="ghost"
        size="icon-sm"
        class="size-8"
        aria-label="Refresh now"
        onclick={refresh}
      >
        <RefreshCw class={loading ? "animate-spin" : ""} />
      </Button>
      <Button variant="outline" size="sm" class="h-8" onclick={maintenance}>
        <Wrench />Maintenance
      </Button>
    {/snippet}
  </PageHeader>

  {#if failure}
    <p class="rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive" role="alert">
      {failure}
    </p>
  {/if}

  <div class="flex flex-wrap items-center gap-x-5 gap-y-2 text-[0.8125rem]">
    <StatusBadge
      status={healthStatus}
      label={!health
        ? "Checking"
        : healthStatus === "ok"
          ? "Healthy"
          : healthStatus === "warning"
            ? "Draining"
            : "Unhealthy"}
    />
    {#if health}<span class="text-muted-foreground">
        Storage <span class="font-medium text-foreground">{health.storage}</span>
      </span>{/if}
    {#if replication}
      <span class="text-muted-foreground">
        Role <span class="font-medium text-foreground">{humanize(replication.fencing.role)}</span>
      </span>
      <span class="text-muted-foreground">
        Epoch <span class="tabular font-medium text-foreground">
          {replication.fencing.fencing_epoch}
        </span>
      </span>
      <span class="text-muted-foreground">
        Log position <span class="tabular font-medium text-foreground">
          {formatNumber(replication.local_head_lsn)}
        </span>
      </span>
    {/if}
    {#if health}<span class="ms-auto text-xs text-muted-foreground">
        Version {health.version}
      </span>{/if}
  </div>

  {#if stats}
    <div class="grid grid-cols-2 gap-3 lg:grid-cols-5">
      {#each [{ label: "Queries per second", value: latestRate === null ? "—" : formatNumber(Math.round(latestRate * 10) / 10), note: "latest sample" }, { label: "Average latency", value: avgLatency === null ? "—" : formatDuration(avgLatency), note: `${formatCompact(stats.query_latency_count)} queries` }, { label: "Failed queries", value: `${formatNumber(Math.round(failureRate * 10) / 10)}%`, note: `${formatCompact(stats.queries_failed_total)} of ${formatCompact(stats.queries_total)}` }, { label: "Connections", value: formatNumber(stats.active_connections), note: `${formatCompact(stats.authentication_failures_total)} failed sign-ins` }, { label: "Workers busy", value: `${stats.pool.active} / ${stats.pool.max_workers}`, note: `${stats.pool.waiting} waiting` }] as metric (metric.label)}
        <div class="rounded-lg border bg-card px-4 py-3 shadow-panel">
          <p class="text-xs text-muted-foreground">{metric.label}</p>
          <p class="tabular mt-1 text-xl font-semibold">{metric.value}</p>
          <p class="tabular mt-0.5 text-xs text-muted-foreground">{metric.note}</p>
        </div>
      {/each}
    </div>

    <div class="grid gap-3 lg:grid-cols-2">
      <section
        class="rounded-lg border bg-card p-4 shadow-panel"
        aria-labelledby="throughput-title"
      >
        <div class="mb-3 flex items-baseline justify-between">
          <h2 id="throughput-title" class="text-sm font-medium">Throughput</h2>
          <span class="text-xs text-muted-foreground">Since this page opened</span>
        </div>
        {#if samples.length >= 2}
          <Chart
            type="line"
            label="Queries per second over time"
            labels={throughputLabels}
            unit="/s"
            legend
            series={[
              {
                label: "Queries",
                data: samples.map((sample) => Math.round(sample.queries * 100) / 100),
                color: "chart-1",
              },
              {
                label: "Failures",
                data: samples.map((sample) => Math.round(sample.failed * 100) / 100),
                color: "chart-5",
              },
            ]}
          />
        {:else}
          <div class="grid h-50 place-items-center text-xs text-muted-foreground">
            {interval === "off" ? "Resume refreshing to draw throughput." : "Collecting samples…"}
          </div>
        {/if}
      </section>
      <section class="rounded-lg border bg-card p-4 shadow-panel" aria-labelledby="latency-title">
        <div class="mb-3 flex items-baseline justify-between">
          <h2 id="latency-title" class="text-sm font-medium">Query latency</h2>
          <span class="tabular text-xs text-muted-foreground">
            {formatCompact(stats.query_latency_count)} queries since start
          </span>
        </div>
        <Chart
          type="bar"
          label="Number of queries by duration"
          labels={BUCKET_LABELS}
          series={[{ label: "Queries", data: latencyCounts, color: "chart-2" }]}
        />
      </section>
    </div>

    <p class="tabular text-xs text-muted-foreground">
      Received {formatBytes(stats.bytes_in_total)} · sent {formatBytes(stats.bytes_out_total)} · {formatCompact(
        stats.http_requests_total,
      )} HTTP requests ({formatCompact(stats.http_requests_failed_total)} failed)
    </p>
  {/if}

  <Tabs.Root bind:value={tab} class="flex flex-col gap-3">
    <Tabs.List class="h-9 w-fit">
      <Tabs.Trigger value="engine">Engine</Tabs.Trigger>
      <Tabs.Trigger value="queries">
        Active queries{#if activeQueries.length}<span
            class="tabular ms-1 text-xs text-muted-foreground"
          >
            {activeQueries.length}
          </span>{/if}
      </Tabs.Trigger>
      <Tabs.Trigger value="cluster">Cluster</Tabs.Trigger>
      <Tabs.Trigger value="replication">Replication</Tabs.Trigger>
      {#if auth.hubSession?.can_manage && !auth.cluster}
        <Tabs.Trigger value="fleet">Fleet</Tabs.Trigger>
      {/if}
    </Tabs.List>
    {#if auth.hubSession?.can_manage && !auth.cluster}
      <Tabs.Content value="fleet">
        {#if tab === "fleet"}<FleetPanel />{/if}
      </Tabs.Content>
    {/if}

    <Tabs.Content value="engine" class="flex min-h-96 flex-col">
      <LocalGrid
        label="Engine metrics"
        columns={engineColumns}
        rows={engine}
        rowKey={(row) => `${row["area"]}:${row["metric"]}`}
        pageSize={50}
      />
    </Tabs.Content>

    <Tabs.Content value="queries" class="flex min-h-80 flex-col">
      <LocalGrid
        label="Active queries"
        columns={queryColumns}
        rows={activeQueries}
        rowKey={(row) => String(row["id"])}
      >
        {#snippet rowActions(row)}
          <DropdownMenu.Root>
            <DropdownMenu.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  variant="ghost"
                  size="icon-sm"
                  class="size-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100"
                  aria-label="Query actions"
                >
                  <Ellipsis />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="end" class="w-44">
              <DropdownMenu.Item onSelect={() => copy(String(row["statement"]))}>
                <Copy />Copy statement
              </DropdownMenu.Item>
              <DropdownMenu.Item variant="destructive" onSelect={() => cancelQuery(row)}>
                <Square />Cancel query
              </DropdownMenu.Item>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
        {/snippet}
        {#snippet empty()}<EmptyState
            icon={Activity}
            title="Nothing running"
            description="No other statements are running right now."
          />{/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="cluster" class="flex flex-col gap-3">
      <div class="flex flex-wrap items-center gap-2">
        <p class="text-[0.8125rem] text-muted-foreground">
          This node <span class="font-medium text-foreground">
            {topology?.local_node_id ?? "—"}
          </span>
          {#if topology?.coordinator_leader}
            · coordinator <span class="font-medium text-foreground">
              {topology.coordinator_leader}
            </span>{/if}
          · generation <span class="tabular">{topology?.generation ?? 0}</span>
        </p>
        <div class="ms-auto flex gap-2">
          <Button variant="outline" size="sm" class="h-8" onclick={syncCcr}>
            Sync cross-cluster
          </Button>
          <Button variant="outline" size="sm" class="h-8" onclick={() => openForm("shard")}>
            Shard a collection
          </Button>
          <Button size="sm" class="h-8" onclick={() => openForm("node")}>
            <Plus />Register node
          </Button>
        </div>
      </div>
      <div class="flex min-h-64 flex-col">
        <LocalGrid
          label="Cluster nodes"
          columns={nodeColumns}
          rows={nodeRows}
          rowKey={(row) => String(row["node"])}
        >
          {#snippet empty()}<EmptyState
              icon={Server}
              title="Single-node deployment"
              description="Register other servers to spread data and load across a cluster."
            />{/snippet}
        </LocalGrid>
      </div>
      {#if shardRows.length}
        <div class="flex min-h-64 flex-col">
          <LocalGrid
            label="Shards"
            columns={shardColumns}
            rows={shardRows}
            rowKey={(row) => String(row["key"])}
          />
        </div>
      {/if}
      {#if raft.length}
        <ul class="divide-y rounded-lg border bg-card shadow-panel">
          {#each raft as group (String(group.group_id))}
            <li class="flex items-center gap-4 px-4 py-2.5 text-[0.8125rem]">
              <Network class="size-4 text-tone-sky" />
              <span class="font-medium">Group {group.group_id}</span>
              <StatusBadge
                status={group.is_leader ? "ok" : "neutral"}
                label={group.is_leader ? "Leader here" : "Follower"}
              />
              <span class="tabular text-muted-foreground">
                Term {group.term} · applied {formatNumber(group.applied)} of {formatNumber(
                  group.committed,
                )}
              </span>
            </li>
          {/each}
        </ul>
      {/if}
    </Tabs.Content>

    <Tabs.Content value="replication" class="flex flex-col gap-3">
      {#if replication}
        <div class="grid gap-3 md:grid-cols-3">
          <div class="rounded-lg border bg-card p-4 shadow-panel">
            <p class="text-xs text-muted-foreground">This node</p>
            <p class="mt-1 text-lg font-semibold">{humanize(replication.fencing.role)}</p>
            <p class="text-xs text-muted-foreground">
              Primary is {replication.fencing.primary_node_id}
            </p>
          </div>
          <div class="rounded-lg border bg-card p-4 shadow-panel">
            <p class="text-xs text-muted-foreground">Log position</p>
            <p class="tabular mt-1 text-lg font-semibold">
              {formatNumber(replication.local_head_lsn)}
            </p>
            <p class="tabular text-xs text-muted-foreground">
              {replication.replica_applied_lsn === null
                ? "No replica attached"
                : `Replica applied ${formatNumber(replication.replica_applied_lsn)}`}
            </p>
          </div>
          <div class="rounded-lg border bg-card p-4 shadow-panel">
            <p class="text-xs text-muted-foreground">Fencing epoch</p>
            <p class="tabular mt-1 text-lg font-semibold">{replication.fencing.fencing_epoch}</p>
            <p class="text-xs text-muted-foreground">
              {replication.fencing.lease_until_us
                ? `Lease until ${formatInstant(replication.fencing.lease_until_us)}`
                : "No lease held"}
            </p>
          </div>
        </div>
        <div class="flex flex-wrap gap-2">
          <Button variant="outline" size="sm" class="h-8" onclick={drill}>
            <FlaskConical />Run recovery drill
          </Button>
          <Button variant="outline" size="sm" class="h-8" onclick={() => openForm("promote")}>
            <Crown />Promote a standby
          </Button>
          <Button
            variant="outline"
            size="sm"
            class="h-8 text-destructive hover:text-destructive"
            onclick={() => openForm("fence")}
          >
            <ShieldAlert />Fence old primary
          </Button>
        </div>
      {:else}
        <div class="rounded-lg border border-dashed py-12">
          <EmptyState
            icon={Network}
            title="Replication is not set up"
            description="This server runs without a standby."
          />
        </div>
      {/if}
    </Tabs.Content>
  </Tabs.Root>
</div>

{#if confirm}
  <ConfirmDialog
    bind:open={confirmOpen}
    title={confirm.title}
    description={confirm.description}
    statement={confirm.statement}
    confirmLabel={confirm.label}
    destructive={confirm.destructive}
    onConfirm={confirm.run}
  />
{/if}

<FormDialog
  bind:open={formOpen}
  title={formMeta.title}
  description={formMeta.description}
  submitLabel={formMeta.submit}
  onSubmit={submitForm}
>
  {#if form === "node"}
    <Field id="node-id" label="Node name">
      <Input id="node-id" bind:value={nodeId} placeholder="node-2" autocomplete="off" />
    </Field>
    <Field id="node-url" label="HTTP address">
      <Input
        id="node-url"
        bind:value={nodeUrl}
        placeholder="https://node-2.internal:8080"
        autocomplete="off"
      />
    </Field>
    <Field id="node-role" label="Role">
      <Choice
        id="node-role"
        bind:value={nodeRole}
        options={[
          { value: "hybrid", label: "Hybrid", hint: "Stores data and coordinates" },
          { value: "data", label: "Data", hint: "Stores data only" },
          { value: "coordinator", label: "Coordinator", hint: "Routes queries only" },
        ]}
      />
    </Field>
  {:else if form === "shard"}
    <div class="grid grid-cols-2 gap-3">
      <Field id="shard-col" label="Collection">
        <Input
          id="shard-col"
          bind:value={shardCollection}
          placeholder="orders"
          autocomplete="off"
        />
      </Field>
      <Field id="shard-key" label="Shard key">
        <Input id="shard-key" bind:value={shardKey} placeholder="tenant_id" autocomplete="off" />
      </Field>
    </div>
    <div class="grid grid-cols-2 gap-3">
      <Field id="shard-strategy" label="Strategy">
        <Choice
          id="shard-strategy"
          bind:value={shardStrategy}
          options={[
            { value: "hash", label: "Hash", hint: "Even spread" },
            { value: "range", label: "Range", hint: "Keeps nearby keys together" },
          ]}
        />
      </Field>
      <Field id="shard-count" label="Shards">
        <Input id="shard-count" bind:value={shardCount} inputmode="numeric" />
      </Field>
    </div>
  {:else if form === "promote"}
    <Field id="promote-node" label="Standby to promote">
      <Input id="promote-node" bind:value={nodeId} placeholder="node-2" autocomplete="off" />
    </Field>
    <Field
      id="promote-lease"
      label="Lease (ms)"
      hint="How long the new primary holds writes before it must renew."
    >
      <Input id="promote-lease" bind:value={leaseMs} inputmode="numeric" />
    </Field>
  {:else}
    <Field
      id="fence-epoch"
      label="Minimum epoch"
      hint="Nodes below this epoch can no longer accept writes."
    >
      <Input id="fence-epoch" bind:value={epoch} inputmode="numeric" />
    </Field>
  {/if}
</FormDialog>
