<script lang="ts">
  import BellRing from "@lucide/svelte/icons/bell-ring";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import Plus from "@lucide/svelte/icons/plus";
  import Play from "@lucide/svelte/icons/play";
  import Ellipsis from "@lucide/svelte/icons/ellipsis";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import BellOff from "@lucide/svelte/icons/bell-off";
  import Send from "@lucide/svelte/icons/send";
  import Target from "@lucide/svelte/icons/target";
  import Siren from "@lucide/svelte/icons/siren";
  import Webhook from "@lucide/svelte/icons/webhook";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Textarea } from "$lib/components/ui/textarea";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import StatusBadge, { type Status } from "$lib/components/common/StatusBadge.svelte";
  import ConfirmDialog from "$lib/components/common/ConfirmDialog.svelte";
  import FormDialog from "$lib/components/common/FormDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { api } from "$lib/api";
  import { formatNumber } from "$lib/format";
  import { formatInstant, formatWindow, relativeTime } from "$lib/time";
  import { cn } from "$lib/utils";

  interface Slo {
    id: number;
    name: string;
    service: string;
    sli_kind: string;
    objective_pct: number;
    window_secs: number;
    fast_burn_threshold: number;
    slow_burn_threshold: number;
    latency_threshold_ms: number | null;
    status: {
      sli_pct: number;
      good_events: number;
      bad_events: number;
      total_events: number;
      error_budget_remaining_pct: number;
      fast_burn_rate: number;
      slow_burn_rate: number;
    };
  }

  interface Rule {
    id: number;
    name: string;
    rule_kind: string;
    query: string;
    comparator: string;
    threshold: number;
    zscore_threshold: number | null;
    severity: string;
    state: string;
    enabled: boolean;
    last_value: number | null;
    last_eval_us: number | null;
    silenced_until_us: number | null;
    eval_interval_secs: number;
  }

  interface AlertEvent {
    id: number;
    rule_name: string;
    severity: string;
    state: string;
    summary: string;
    value: number;
    ts_us: number;
  }

  interface Channel {
    id: number;
    name: string;
    kind: string;
    target_url: string;
    enabled: boolean;
    has_secret: boolean;
    has_routing_key: boolean;
  }

  let tab = $state("slos");
  let loading = $state(false);
  let slos = $state<Slo[]>([]);
  let rules = $state<Rule[]>([]);
  let events = $state<AlertEvent[]>([]);
  let channels = $state<Channel[]>([]);

  async function refresh(): Promise<void> {
    loading = true;
    try {
      const [s, r, e, c] = await Promise.all([
        api<{ slos: Slo[] }>("/v1/slos"),
        api<{ rules: Rule[] }>("/v1/alerts/rules"),
        api<{ events: AlertEvent[] }>("/v1/alerts/events"),
        api<{ channels: Channel[] }>("/v1/alerts/channels"),
      ]);
      slos = s.slos;
      rules = r.rules;
      events = e.events;
      channels = c.channels;
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not load alerting.");
    } finally {
      loading = false;
    }
  }

  $effect(() => {
    void refresh();
  });

  async function evaluate(): Promise<void> {
    try {
      const result = await api<{ evaluated: { state: string }[] }>("/v1/alerts/evaluate", {
        method: "POST",
      });
      const firing = result.evaluated.filter((entry) => entry.state === "firing").length;
      toast.success(`Checked ${result.evaluated.length} rules · ${firing} firing`);
      await refresh();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Evaluation failed.");
    }
  }

  // ---- Objectives ------------------------------------------------------------

  function sloHealth(slo: Slo): { status: Status; label: string } {
    if (!slo.status.total_events) return { status: "neutral", label: "No data" };
    if (slo.status.error_budget_remaining_pct <= 0)
      return { status: "error", label: "Budget spent" };
    if (slo.status.fast_burn_rate >= slo.fast_burn_threshold)
      return { status: "error", label: "Burning fast" };
    if (slo.status.slow_burn_rate >= slo.slow_burn_threshold)
      return { status: "warning", label: "Burning" };
    return { status: "ok", label: "Healthy" };
  }

  const firingRules = $derived(rules.filter((rule) => rule.state === "firing").length);

  // ---- Rules -----------------------------------------------------------------

  const COMPARATORS: Record<string, string> = { gt: ">", gte: "≥", lt: "<", lte: "≤" };

  function ruleState(rule: Rule): { status: Status; label: string } {
    if (rule.silenced_until_us && rule.silenced_until_us * 1 > Date.now() * 1000)
      return { status: "neutral", label: "Silenced" };
    if (!rule.enabled) return { status: "neutral", label: "Off" };
    if (rule.state === "firing") return { status: "error", label: "Firing" };
    if (rule.state === "pending") return { status: "pending", label: "Pending" };
    return { status: "ok", label: "OK" };
  }

  const ruleColumns: GridColumn[] = [
    { id: "name", label: "Rule", width: 180 },
    { id: "state", label: "State", width: 100 },
    { id: "severity", label: "Severity", width: 100 },
    { id: "condition", label: "Alerts when", width: 160 },
    { id: "last_value", label: "Last value", numeric: true, width: 110 },
    { id: "checked", label: "Checked", width: 120 },
    { id: "query", label: "Query", width: 360 },
  ];
  const ruleRows = $derived<GridRow[]>(
    rules.map((rule) => ({
      id: rule.id,
      name: rule.name,
      state: ruleState(rule).label,
      severity: rule.severity.charAt(0).toUpperCase() + rule.severity.slice(1),
      condition:
        rule.rule_kind === "ml_anomaly"
          ? `z-score > ${rule.zscore_threshold ?? 3}`
          : `value ${COMPARATORS[rule.comparator] ?? rule.comparator} ${formatNumber(rule.threshold)}`,
      last_value: rule.last_value,
      checked: relativeTime(rule.last_eval_us),
      query: rule.query,
    })),
  );

  const eventColumns: GridColumn[] = [
    { id: "time", label: "Time", width: 180 },
    { id: "rule", label: "Rule", width: 180 },
    { id: "state", label: "State", width: 100 },
    { id: "severity", label: "Severity", width: 100 },
    { id: "summary", label: "Details", width: 280 },
  ];
  const eventRows = $derived<GridRow[]>(
    events.map((event) => ({
      id: event.id,
      time: formatInstant(event.ts_us),
      rule: event.rule_name,
      state:
        event.state === "firing" ? "Firing" : event.state === "resolved" ? "Resolved" : event.state,
      severity: event.severity.charAt(0).toUpperCase() + event.severity.slice(1),
      summary: event.summary,
    })),
  );

  const channelColumns: GridColumn[] = [
    { id: "name", label: "Channel", width: 180 },
    { id: "kind", label: "Type", width: 120 },
    { id: "target", label: "Delivers to", width: 340 },
    { id: "signed", label: "Signed", width: 100 },
  ];
  const KINDS: Record<string, string> = {
    webhook: "Webhook",
    slack: "Slack",
    pagerduty: "PagerDuty",
  };
  const channelRows = $derived<GridRow[]>(
    channels.map((channel) => ({
      id: channel.id,
      name: channel.name,
      kind: KINDS[channel.kind] ?? channel.kind,
      target: channel.target_url,
      signed: channel.has_secret || channel.has_routing_key ? "Yes" : "No",
    })),
  );

  // ---- Actions -----------------------------------------------------------------

  let confirm = $state<{
    title: string;
    description: string;
    label: string;
    run: () => Promise<void>;
  } | null>(null);
  let confirmOpen = $state(false);

  function remove(kind: "slo" | "rule" | "channel", id: unknown, name: unknown): void {
    const path =
      kind === "slo"
        ? `/v1/slos/${id}`
        : kind === "rule"
          ? `/v1/alerts/rules/${id}`
          : `/v1/alerts/channels/${id}`;
    const noun = kind === "slo" ? "objective" : kind === "rule" ? "rule" : "channel";
    confirm = {
      title: `Delete ${name}?`,
      description: `The ${noun} is removed. Past incidents stay in the history.`,
      label: `Delete ${noun}`,
      run: async () => {
        await api(path, { method: "DELETE" });
        toast.success(`${noun.charAt(0).toUpperCase() + noun.slice(1)} deleted`);
        await refresh();
      },
    };
    confirmOpen = true;
  }

  async function silence(id: unknown): Promise<void> {
    try {
      await api(`/v1/alerts/rules/${id}/silence`, { body: { duration_secs: 3600 } });
      toast.success("Silenced for 1 hour");
      await refresh();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not silence the rule.");
    }
  }

  async function testChannel(id: unknown): Promise<void> {
    try {
      await api(`/v1/alerts/channels/${id}/test`, { method: "POST" });
      toast.success("Test notification sent");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "The test notification failed.");
    }
  }

  type FormKind = "slo" | "rule" | "channel";
  let form = $state<FormKind>("slo");
  let formOpen = $state(false);
  let name = $state("");
  let service = $state("");
  let sliKind = $state("availability");
  let objective = $state("99.9");
  let windowSecs = $state("86400");
  let ruleKind = $state("spydql_threshold");
  let query = $state("");
  let comparator = $state("gt");
  let threshold = $state("0");
  let severity = $state("critical");
  let channelKind = $state("webhook");
  let target = $state("");
  let secret = $state("");

  function openForm(kind: FormKind): void {
    form = kind;
    name = "";
    service = "";
    sliKind = "availability";
    objective = "99.9";
    windowSecs = "86400";
    ruleKind = "spydql_threshold";
    query = 'otel_traces | where status == "ERROR" | count';
    comparator = "gt";
    threshold = "0";
    severity = "critical";
    channelKind = "webhook";
    target = "";
    secret = "";
    formOpen = true;
  }

  const formMeta = $derived(
    {
      slo: {
        title: "New objective",
        submit: "Create objective",
        description: "A target for how reliable a service should be over a window of time.",
      },
      rule: {
        title: "New alert rule",
        submit: "Create rule",
        description: "Runs a query on a schedule and alerts when the result crosses a threshold.",
      },
      channel: {
        title: "New notification channel",
        submit: "Add channel",
        description: "Where alerts are delivered.",
      },
    }[form],
  );

  async function submit(): Promise<void> {
    if (!name.trim()) throw new Error("Give it a name.");
    if (form === "slo") {
      const pct = Number(objective);
      if (!service.trim()) throw new Error("Enter the service this objective covers.");
      if (!(pct > 0 && pct < 100))
        throw new Error("The objective is a percentage between 0 and 100.");
      await api("/v1/slos", {
        body: {
          name: name.trim(),
          service: service.trim(),
          sli_kind: sliKind,
          objective_pct: pct,
          window_secs: Number(windowSecs),
        },
      });
      toast.success("Objective created");
    } else if (form === "rule") {
      if (!query.trim()) throw new Error("Write the query the rule checks.");
      const value = Number(threshold);
      if (!Number.isFinite(value)) throw new Error("The threshold must be a number.");
      await api("/v1/alerts/rules", {
        body: {
          name: name.trim(),
          rule_kind: ruleKind,
          query: query.trim(),
          comparator,
          threshold: value,
          zscore_threshold: ruleKind === "ml_anomaly" ? value || 3 : null,
          severity,
          for_secs: 0,
        },
      });
      toast.success("Rule created");
    } else {
      if (!/^https?:\/\//.test(target.trim())) throw new Error("Enter the URL alerts are sent to.");
      const body: Record<string, unknown> = {
        name: name.trim(),
        kind: channelKind,
        target_url: target.trim(),
      };
      if (secret.trim())
        body[channelKind === "pagerduty" ? "routing_key" : "secret"] = secret.trim();
      await api("/v1/alerts/channels", { body });
      toast.success("Channel added");
    }
    await refresh();
  }
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <PageHeader
    title="Alerts"
    description="Service objectives, alert rules, and where notifications go."
    icon={BellRing}
    tone="rose"
  >
    {#snippet actions()}
      <Button variant="ghost" size="icon-sm" class="size-8" aria-label="Refresh" onclick={refresh}>
        <RefreshCw class={loading ? "animate-spin" : ""} />
      </Button>
      <Button variant="outline" size="sm" class="h-8" onclick={evaluate}>
        <Play />Check rules now
      </Button>
    {/snippet}
  </PageHeader>

  <Tabs.Root bind:value={tab} class="flex min-h-0 flex-1 flex-col gap-3">
    <Tabs.List class="h-9 w-fit">
      <Tabs.Trigger value="slos">Objectives</Tabs.Trigger>
      <Tabs.Trigger value="rules">
        Rules{#if firingRules}<span class="tabular ms-1 text-xs text-destructive">
            {firingRules} firing
          </span>{/if}
      </Tabs.Trigger>
      <Tabs.Trigger value="incidents">Incidents</Tabs.Trigger>
      <Tabs.Trigger value="channels">Channels</Tabs.Trigger>
    </Tabs.List>

    <Tabs.Content value="slos" class="flex flex-col gap-3">
      <div class="flex">
        <Button size="sm" class="h-8" onclick={() => openForm("slo")}><Plus />New objective</Button>
      </div>
      {#if slos.length}
        <div class="grid gap-3 lg:grid-cols-2">
          {#each slos as slo (slo.id)}
            {@const health = sloHealth(slo)}
            {@const budget = Math.max(0, Math.min(100, slo.status.error_budget_remaining_pct))}
            <article class="rounded-lg border bg-card p-4 shadow-panel">
              <header class="flex items-start gap-3">
                <div class="min-w-0 flex-1">
                  <h3 class="truncate text-sm font-semibold">{slo.name}</h3>
                  <p class="text-xs text-muted-foreground">
                    {slo.service} · {slo.sli_kind === "latency" ? "Latency" : "Availability"} · {formatWindow(
                      slo.window_secs,
                    )} window
                  </p>
                </div>
                <StatusBadge status={health.status} label={health.label} />
                <DropdownMenu.Root>
                  <DropdownMenu.Trigger>
                    {#snippet child({ props })}
                      <Button
                        {...props}
                        variant="ghost"
                        size="icon-sm"
                        class="-me-1.5 size-7"
                        aria-label={`Actions for ${slo.name}`}
                      >
                        <Ellipsis />
                      </Button>
                    {/snippet}
                  </DropdownMenu.Trigger>
                  <DropdownMenu.Content align="end" class="w-40">
                    <DropdownMenu.Item
                      variant="destructive"
                      onSelect={() => remove("slo", slo.id, slo.name)}
                    >
                      <Trash2 />Delete
                    </DropdownMenu.Item>
                  </DropdownMenu.Content>
                </DropdownMenu.Root>
              </header>
              <div class="mt-4 flex items-end gap-6">
                <div>
                  <p class="tabular text-2xl font-semibold">
                    {slo.status.total_events
                      ? `${formatNumber(Math.round(slo.status.sli_pct * 100) / 100)}%`
                      : "—"}
                  </p>
                  <p class="text-xs text-muted-foreground">Current · target {slo.objective_pct}%</p>
                </div>
                <div class="tabular text-xs text-muted-foreground">
                  <p>
                    {formatNumber(slo.status.good_events)} good · {formatNumber(
                      slo.status.bad_events,
                    )} bad
                  </p>
                  <p>
                    Burn rate {slo.status.fast_burn_rate.toFixed(1)}× fast · {slo.status.slow_burn_rate.toFixed(
                      1,
                    )}× slow
                  </p>
                </div>
              </div>
              <div class="mt-4">
                <div class="flex justify-between text-xs">
                  <span class="text-muted-foreground">Error budget left</span>
                  <span
                    class={cn(
                      "tabular font-medium",
                      slo.status.error_budget_remaining_pct <= 0 && "text-destructive",
                    )}
                  >
                    {slo.status.error_budget_remaining_pct <= 0
                      ? "Spent"
                      : `${formatNumber(Math.round(slo.status.error_budget_remaining_pct))}%`}
                  </span>
                </div>
                <div
                  class="mt-1.5 h-2 overflow-hidden rounded-full bg-muted"
                  role="meter"
                  aria-valuemin={0}
                  aria-valuemax={100}
                  aria-valuenow={budget}
                  aria-label={`Error budget left for ${slo.name}`}
                >
                  <div
                    class={cn(
                      "h-full rounded-full",
                      health.status === "ok"
                        ? "bg-success"
                        : health.status === "warning"
                          ? "bg-warning"
                          : "bg-destructive",
                    )}
                    style:width={`${budget}%`}
                  ></div>
                </div>
              </div>
            </article>
          {/each}
        </div>
      {:else}
        <div class="rounded-lg border border-dashed py-12">
          <EmptyState
            icon={Target}
            title="No objectives"
            description="Set a reliability target per service and watch how fast its error budget burns."
          >
            <Button size="sm" onclick={() => openForm("slo")}><Plus />New objective</Button>
          </EmptyState>
        </div>
      {/if}
    </Tabs.Content>

    <Tabs.Content value="rules" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Alert rules"
        columns={ruleColumns}
        rows={ruleRows}
        rowKey={(row) => String(row["id"])}
      >
        {#snippet toolbar()}<Button size="sm" class="h-7" onclick={() => openForm("rule")}>
            <Plus />New rule
          </Button>{/snippet}
        {#snippet rowActions(row)}
          <DropdownMenu.Root>
            <DropdownMenu.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  variant="ghost"
                  size="icon-sm"
                  class="size-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100 data-[state=open]:opacity-100"
                  aria-label="Rule actions"
                >
                  <Ellipsis />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="end" class="w-44">
              <DropdownMenu.Item onSelect={() => silence(row["id"])}>
                <BellOff />Silence for 1 hour
              </DropdownMenu.Item>
              <DropdownMenu.Separator />
              <DropdownMenu.Item
                variant="destructive"
                onSelect={() => remove("rule", row["id"], row["name"])}
              >
                <Trash2 />Delete
              </DropdownMenu.Item>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
        {/snippet}
        {#snippet empty()}
          <EmptyState
            icon={Siren}
            title="No alert rules"
            description="A rule runs a query on a schedule and alerts when its result crosses a threshold."
          >
            <Button size="sm" onclick={() => openForm("rule")}><Plus />New rule</Button>
          </EmptyState>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="incidents" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Incidents"
        columns={eventColumns}
        rows={eventRows}
        rowKey={(row) => String(row["id"])}
      >
        {#snippet empty()}<EmptyState
            icon={BellRing}
            title="No incidents"
            description="When a rule fires or recovers, it is recorded here."
          />{/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="channels" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Notification channels"
        columns={channelColumns}
        rows={channelRows}
        rowKey={(row) => String(row["id"])}
      >
        {#snippet toolbar()}<Button size="sm" class="h-7" onclick={() => openForm("channel")}>
            <Plus />New channel
          </Button>{/snippet}
        {#snippet rowActions(row)}
          <DropdownMenu.Root>
            <DropdownMenu.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  variant="ghost"
                  size="icon-sm"
                  class="size-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100 data-[state=open]:opacity-100"
                  aria-label="Channel actions"
                >
                  <Ellipsis />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="end" class="w-44">
              <DropdownMenu.Item onSelect={() => testChannel(row["id"])}>
                <Send />Send a test
              </DropdownMenu.Item>
              <DropdownMenu.Separator />
              <DropdownMenu.Item
                variant="destructive"
                onSelect={() => remove("channel", row["id"], row["name"])}
              >
                <Trash2 />Delete
              </DropdownMenu.Item>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
        {/snippet}
        {#snippet empty()}
          <EmptyState
            icon={Webhook}
            title="No channels"
            description="Send alerts to a webhook, Slack, or PagerDuty."
          >
            <Button size="sm" onclick={() => openForm("channel")}><Plus />New channel</Button>
          </EmptyState>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>
  </Tabs.Root>
</div>

{#if confirm}
  <ConfirmDialog
    bind:open={confirmOpen}
    title={confirm.title}
    description={confirm.description}
    confirmLabel={confirm.label}
    destructive
    onConfirm={confirm.run}
  />
{/if}

<FormDialog
  bind:open={formOpen}
  title={formMeta.title}
  description={formMeta.description}
  submitLabel={formMeta.submit}
  onSubmit={submit}
>
  <Field id="al-name" label="Name">
    <Input
      id="al-name"
      bind:value={name}
      placeholder={form === "slo"
        ? "checkout-availability"
        : form === "rule"
          ? "payment-errors"
          : "ops-webhook"}
      autocomplete="off"
    />
  </Field>
  {#if form === "slo"}
    <Field id="al-service" label="Service">
      <Input id="al-service" bind:value={service} placeholder="checkout-api" autocomplete="off" />
    </Field>
    <div class="grid grid-cols-3 gap-3">
      <Field id="al-kind" label="Measures">
        <Choice
          id="al-kind"
          bind:value={sliKind}
          options={[
            {
              value: "availability",
              label: "Availability",
              hint: "Share of requests without errors",
            },
            { value: "latency", label: "Latency", hint: "Share of requests fast enough" },
          ]}
        />
      </Field>
      <Field id="al-objective" label="Target %">
        <Input id="al-objective" bind:value={objective} inputmode="decimal" />
      </Field>
      <Field id="al-window" label="Window">
        <Choice
          id="al-window"
          bind:value={windowSecs}
          options={[
            { value: "3600", label: "1 hour" },
            { value: "86400", label: "1 day" },
            { value: "604800", label: "7 days" },
            { value: "2592000", label: "30 days" },
          ]}
        />
      </Field>
    </div>
  {:else if form === "rule"}
    <Field id="al-rule-kind" label="Kind">
      <Choice
        id="al-rule-kind"
        bind:value={ruleKind}
        options={[
          {
            value: "spydql_threshold",
            label: "Threshold",
            hint: "Alert when the query result crosses a value",
          },
          {
            value: "ml_anomaly",
            label: "Anomaly",
            hint: "Alert when the result is unusual for its history",
          },
          {
            value: "slo_burn_rate",
            label: "Objective burn rate",
            hint: "Alert when an error budget burns too fast",
          },
        ]}
      />
    </Field>
    <Field id="al-query" label="Query" hint="A SpydQL query that returns one number.">
      <Textarea
        id="al-query"
        bind:value={query}
        rows={3}
        class="font-mono text-xs"
        spellcheck={false}
      />
    </Field>
    <div class="grid grid-cols-3 gap-3">
      {#if ruleKind !== "ml_anomaly"}
        <Field id="al-cmp" label="Alert when">
          <Choice
            id="al-cmp"
            bind:value={comparator}
            options={[
              { value: "gt", label: "Above" },
              { value: "gte", label: "At or above" },
              { value: "lt", label: "Below" },
              { value: "lte", label: "At or below" },
            ]}
          />
        </Field>
      {/if}
      <Field
        id="al-threshold"
        label={ruleKind === "ml_anomaly" ? "Sensitivity (z-score)" : "Threshold"}
      >
        <Input id="al-threshold" bind:value={threshold} inputmode="decimal" />
      </Field>
      <Field id="al-severity" label="Severity">
        <Choice
          id="al-severity"
          bind:value={severity}
          options={[
            { value: "critical", label: "Critical" },
            { value: "warning", label: "Warning" },
            { value: "info", label: "Info" },
          ]}
        />
      </Field>
    </div>
  {:else}
    <Field id="al-ch-kind" label="Type">
      <Choice
        id="al-ch-kind"
        bind:value={channelKind}
        options={[
          { value: "webhook", label: "Webhook", hint: "Signed JSON POST to any URL" },
          { value: "slack", label: "Slack", hint: "Incoming webhook" },
          { value: "pagerduty", label: "PagerDuty", hint: "Events API v2" },
        ]}
      />
    </Field>
    <Field id="al-target" label="URL">
      <Input
        id="al-target"
        bind:value={target}
        placeholder="https://hooks.example.com/alerts"
        autocomplete="off"
      />
    </Field>
    <Field
      id="al-secret"
      label={channelKind === "pagerduty" ? "Routing key" : "Signing secret"}
      optional
    >
      <Input id="al-secret" type="password" bind:value={secret} autocomplete="off" />
    </Field>
  {/if}
</FormDialog>
