<script lang="ts">
  import ShieldCheck from "@lucide/svelte/icons/shield-check";
  import ShieldAlert from "@lucide/svelte/icons/shield-alert";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import ScrollText from "@lucide/svelte/icons/scroll-text";
  import { Button } from "$lib/components/ui/button";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { api, ApiError } from "$lib/api";
  import { formatNumber } from "$lib/format";
  import { formatInstant } from "$lib/time";

  interface AuditEvent {
    seq: number;
    time: number;
    user: string;
    roles: string[];
    tenant: number | null;
    action: string;
    target: string;
    outcome: string;
  }

  interface Verification {
    verified: boolean;
    chain?: { records: number; last_sequence: number; sealed_segments: number };
    error?: { message: string };
  }

  let events = $state<AuditEvent[]>([]);
  let loading = $state(false);
  let failure = $state("");
  let check = $state<Verification | null>(null);
  let checking = $state(false);

  async function load(): Promise<void> {
    loading = true;
    failure = "";
    try {
      events = (await api<{ events: AuditEvent[] }>("/v1/admin/audit/events?limit=500")).events;
    } catch (error) {
      failure = error instanceof Error ? error.message : "Could not read the audit log.";
    } finally {
      loading = false;
    }
  }

  async function verify(): Promise<void> {
    checking = true;
    try {
      check = await api<Verification>("/v1/admin/audit/verify");
    } catch (error) {
      // A broken chain answers 409 with a verification body.
      check = {
        verified: false,
        error: {
          message:
            error instanceof ApiError && error.status === 409
              ? "A record was changed or removed after it was written."
              : error instanceof Error
                ? error.message
                : "Verification failed.",
        },
      };
    } finally {
      checking = false;
    }
  }

  $effect(() => {
    void load();
    void verify();
  });

  const columns: GridColumn[] = [
    { id: "time", label: "When", width: 170 },
    { id: "user", label: "Who", width: 130 },
    { id: "action", label: "Action", width: 140 },
    { id: "outcome", label: "Outcome", width: 110 },
    { id: "target", label: "Statement or object", width: 520 },
    { id: "seq", label: "Record", numeric: true, width: 90 },
  ];

  // Each statement is recorded when it starts and when it ends. Show the end
  // only; a start without an end (the server stopped mid-statement) stays.
  const finished = $derived.by(() => {
    const ended = new Set(
      events
        .filter((event) => event.outcome !== "started")
        .map((event) => `${event.user}\u0000${event.action}\u0000${event.target}`),
    );
    return events.filter(
      (event) =>
        event.outcome !== "started" ||
        !ended.has(`${event.user}\u0000${event.action}\u0000${event.target}`),
    );
  });

  const SECURITY =
    /^(create_role|drop_role|create_policy|drop_policy|create_rule_policy|policy|grant|revoke|audit|login|logout)/;
  let view = $state("security");
  const shown = $derived(
    finished.filter((event) =>
      view === "all"
        ? true
        : view === "failed"
          ? event.outcome === "error" || event.outcome === "denied"
          : SECURITY.test(event.action),
    ),
  );

  const OUTCOME: Record<string, string> = {
    ok: "Succeeded",
    error: "Failed",
    denied: "Denied",
    started: "Did not finish",
    deny: "Rows hidden",
    audit: "Rows recorded",
  };
  const ACTION: Record<string, string> = {
    query: "Query",
    create_role: "Role created or changed",
    drop_role: "Role deleted",
    create_policy: "Row policy created or changed",
    create_rule_policy: "Access rule created or changed",
    drop_policy: "Policy deleted",
    policy: "Policy decision",
    global_search: "Search",
    suggest: "Suggest",
    explain: "Explain",
  };

  const rows = $derived<GridRow[]>(
    shown.map((event) => ({
      seq: event.seq,
      time: formatInstant(event.time),
      user: event.user,
      action: ACTION[event.action] ?? event.action.replaceAll("_", " "),
      outcome: OUTCOME[event.outcome] ?? event.outcome,
      target: event.target,
    })),
  );
</script>

<div class="flex min-h-0 flex-1 flex-col gap-3">
  <div class="flex flex-wrap items-center gap-3 rounded-lg border bg-card px-4 py-3 shadow-panel">
    {#if checking && !check}
      <LoaderCircle class="size-4 animate-spin text-muted-foreground" />
      <span class="text-[0.8125rem] text-muted-foreground">Checking the log…</span>
    {:else if check?.verified}
      <ShieldCheck class="size-4 text-success" />
      <span class="text-[0.8125rem]">
        <span class="font-medium">Intact.</span>
        <span class="text-muted-foreground">
          Every one of {formatNumber(check.chain?.records ?? 0)} records matches its hash chain.
        </span>
      </span>
    {:else if check}
      <ShieldAlert class="size-4 text-destructive" />
      <span class="text-[0.8125rem]">
        <span class="font-medium text-destructive">Not intact.</span>
        <span class="text-muted-foreground">{check.error?.message}</span>
      </span>
    {/if}
    <ToggleGroup.Root
      type="single"
      variant="outline"
      size="sm"
      bind:value={
        () => view,
        (next) => {
          if (next) view = next;
        }
      }
      aria-label="Show"
      class="ms-auto"
    >
      <ToggleGroup.Item value="security" class="px-3 text-xs">Security changes</ToggleGroup.Item>
      <ToggleGroup.Item value="failed" class="px-3 text-xs">Failures</ToggleGroup.Item>
      <ToggleGroup.Item value="all" class="px-3 text-xs">Everything</ToggleGroup.Item>
    </ToggleGroup.Root>
    <Button
      variant="outline"
      size="sm"
      class="h-8"
      disabled={checking}
      onclick={() => (void verify(), void load())}
    >
      {#if checking}<LoaderCircle class="animate-spin" />{:else}<RefreshCw />{/if}
      Verify again
    </Button>
  </div>

  {#if failure}
    <p class="rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
  {/if}

  <div class="flex min-h-80 flex-1 flex-col">
    <LocalGrid
      label="Audit log"
      {columns}
      {rows}
      {loading}
      rowKey={(row) => String(row["seq"])}
      status={`Newest first, from the latest ${formatNumber(events.length)} records.`}
    >
      {#snippet empty()}
        <EmptyState
          icon={ScrollText}
          title={events.length ? "Nothing matches this view" : "No audit records yet"}
          description={events.length
            ? "Choose another view to see more records."
            : "Statements are recorded as people run them. Auditing is turned on in the server configuration."}
        />
      {/snippet}
    </LocalGrid>
  </div>
</div>
