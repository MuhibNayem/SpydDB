<script lang="ts">
  import ShieldCheck from "@lucide/svelte/icons/shield-check";
  import Plus from "@lucide/svelte/icons/plus";
  import UserRound from "@lucide/svelte/icons/user-round";
  import Filter from "@lucide/svelte/icons/filter";
  import Gavel from "@lucide/svelte/icons/gavel";
  import ScrollText from "@lucide/svelte/icons/scroll-text";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Badge } from "$lib/components/ui/badge";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as Sheet from "$lib/components/ui/sheet";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import StatementDialog from "$lib/components/common/StatementDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { runQuery, type PrivilegeRule, type Role } from "$lib/api";
  import { formatNumber } from "$lib/format";
  import { ident, unwrap } from "$lib/spydql";
  import { auth } from "$lib/session.svelte";
  import { isSystemCollection } from "$lib/catalog";
  import { cn } from "$lib/utils";

  let tab = $state("roles");
  const catalog = $derived(auth.catalog);
  const userCollections = $derived(
    (catalog?.collections ?? []).filter((entry) => !isSystemCollection(entry.schema, entry.name)),
  );

  // ---- Readable summaries --------------------------------------------------

  function scope(rule: PrivilegeRule): string {
    const objects =
      rule.objects.length && !rule.objects.includes("*") ? rule.objects.join(", ") : "";
    switch (rule.object_kind.toLowerCase()) {
      case "database":
        return "the database";
      case "system":
        return "system operations";
      case "all":
        return "everything";
      default:
        return objects ? objects : "all collections";
    }
  }

  function describeRule(rule: PrivilegeRule): string {
    const privileges = rule.privileges.map((entry) => entry.toLowerCase()).join(", ");
    return `${rule.grant ? "Allow" : "Deny"} ${privileges} on ${scope(rule)}`;
  }

  const roleColumns: GridColumn[] = [
    { id: "name", label: "Role", width: 200 },
    { id: "access", label: "Access", width: 440 },
    { id: "rules", label: "Rules", numeric: true, width: 90 },
  ];
  const roleRows = $derived<GridRow[]>(
    (catalog?.roles ?? []).map((role) => ({
      name: role.name,
      access: role.rules.map(describeRule).join("; "),
      rules: role.rules.length,
    })),
  );

  const policyColumns: GridColumn[] = [
    { id: "name", label: "Policy", width: 180 },
    { id: "collection", label: "Collection", width: 160 },
    { id: "filter", label: "Rows visible when", width: 260 },
    { id: "deny", label: "Writes denied when", width: 220 },
    { id: "masks", label: "Masked fields", width: 160 },
  ];
  const policyRows = $derived<GridRow[]>(
    (catalog?.policies ?? []).map((policy) => ({
      name: policy.name,
      collection:
        policy.schema && policy.schema !== "public"
          ? `${policy.schema}.${policy.collection}`
          : policy.collection,
      filter: policy.filter,
      deny: policy.deny,
      masks: policy.masks.map((mask) => mask.field).join(", ") || null,
    })),
  );

  const ruleColumns: GridColumn[] = [
    { id: "name", label: "Rule", width: 180 },
    { id: "when", label: "When", width: 360 },
    { id: "then", label: "Then", width: 120 },
    { id: "log", label: "Logged", width: 100 },
  ];
  const ruleRows = $derived<GridRow[]>(
    (catalog?.rule_policies ?? []).flatMap((policy) =>
      policy.rules.map((rule, index) => ({
        key: `${policy.name}:${index}`,
        name: policy.name,
        when: rule.condition,
        then: rule.action,
        log: policy.log ? "Yes" : "No",
      })),
    ),
  );

  // ---- Security posture (real counts from the engine) ----------------------

  let posture = $state<{ metric: string; value: number }[]>([]);
  let postureLoading = $state(false);

  async function loadPosture(): Promise<void> {
    postureLoading = true;
    try {
      const result = await runQuery("system | stats security");
      posture = result.rows.map((row) => ({
        metric: String(unwrap(row[0])),
        value: Number(unwrap(row[1])),
      }));
    } catch {
      posture = [];
    } finally {
      postureLoading = false;
    }
  }

  $effect(() => {
    void auth.database;
    void loadPosture();
  });

  const POSTURE_LABELS: Record<string, string> = {
    roles: "Roles",
    policies: "Row policies",
    masked_fields: "Masked fields",
    encrypted_fields: "Encrypted fields",
    field_grants: "Field-level grants",
  };

  // ---- Role detail ---------------------------------------------------------

  let detail = $state<Role | null>(null);
  let detailOpen = $state(false);

  function openRole(row: GridRow): void {
    detail = catalog?.roles.find((role) => role.name === row["name"]) ?? null;
    detailOpen = detail !== null;
  }

  // ---- Create dialogs --------------------------------------------------------

  type Mode = "role" | "policy" | "rule" | "audit";
  let mode = $state<Mode>("role");
  let dialogOpen = $state(false);

  let name = $state("");
  let ruleEffect = $state<"grant" | "deny">("grant");
  const PRIVILEGES = ["select", "insert", "update", "delete", "manage"];
  let privileges = $state<string[]>(["select"]);
  let objectKind = $state("collection");
  let objects = $state<string[]>([]);
  let collection = $state("");
  let filter = $state("");
  let denyWhen = $state("");
  let maskField = $state("");
  let maskExpression = $state("");
  let condition = $state("");
  let action = $state("deny");
  let log = $state(true);
  let tracked = $state<string[]>(["insert", "update", "delete"]);

  function open(next: Mode): void {
    mode = next;
    name = "";
    ruleEffect = "grant";
    privileges = ["select"];
    objectKind = "collection";
    objects = [];
    collection = userCollections[0]?.name ?? "";
    filter = "";
    denyWhen = "";
    maskField = "";
    maskExpression = '"***"';
    condition = "";
    action = "deny";
    log = true;
    tracked = ["insert", "update", "delete"];
    dialogOpen = true;
  }

  function toggle(list: string[], value: string): string[] {
    return list.includes(value) ? list.filter((entry) => entry !== value) : [...list, value];
  }

  const NAME = /^[A-Za-z_]\w*$/;
  const DENY_EXAMPLE = 'status == "locked"';

  function compile(): string {
    switch (mode) {
      case "role": {
        if (!NAME.test(name.trim()))
          throw new Error("Name the role (letters, digits, underscores).");
        if (!privileges.length) throw new Error("Choose at least one permission.");
        const targets =
          objectKind === "collection" ? (objects.length ? objects.join(", ") : "*") : "*";
        return `create role ${ident(name.trim())} {\n  ${ruleEffect} ${privileges.join(", ")} on ${objectKind}(${targets})\n}`;
      }
      case "policy": {
        if (!NAME.test(name.trim())) throw new Error("Name the policy.");
        if (!collection) throw new Error("Choose a collection.");
        const lines: string[] = [];
        if (filter.trim()) lines.push(`  filter: ${filter.trim()}`);
        if (denyWhen.trim()) lines.push(`  deny where ${denyWhen.trim()}`);
        if (maskField.trim() && maskExpression.trim())
          lines.push(`  mask ${ident(maskField.trim())}: ${maskExpression.trim()}`);
        if (!lines.length)
          throw new Error("Add a visibility filter, a write restriction, or a mask.");
        return `policy ${ident(name.trim())} on ${ident(collection)} {\n${lines.join("\n")}\n}`;
      }
      case "rule":
        if (!NAME.test(name.trim())) throw new Error("Name the rule.");
        if (!condition.trim()) throw new Error("Write the condition.");
        return `create policy ${ident(name.trim())} {\n  when ${condition.trim()} then ${action}${log ? "\n  log: true" : ""}\n}`;
      case "audit":
        if (!collection) throw new Error("Choose a collection.");
        if (!tracked.length) throw new Error("Choose at least one action to record.");
        return `audit on ${ident(collection)} {\n  track: ${tracked.join(", ")}\n}`;
    }
  }

  const meta = $derived(
    {
      role: { title: "New role", submit: "Create role", success: "Role created" },
      policy: { title: "New row policy", submit: "Create policy", success: "Policy created" },
      rule: { title: "New access rule", submit: "Create rule", success: "Rule created" },
      audit: { title: "Record changes", submit: "Turn on auditing", success: "Auditing turned on" },
    }[mode],
  );

  const collectionOptions = $derived(
    userCollections.map((entry) => ({ value: entry.name, label: entry.name })),
  );
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <PageHeader
    title="Security"
    description="Who can read and change what, row by row and field by field."
    icon={ShieldCheck}
    tone="sage"
  />

  {#if posture.length}
    <p
      class="flex flex-wrap items-center gap-x-4 gap-y-1 text-[0.8125rem] text-muted-foreground"
      aria-busy={postureLoading}
    >
      {#each posture.filter( (item) => ["encrypted_fields", "masked_fields", "field_grants"].includes(item.metric) ) as item (item.metric)}
        <span>
          <span class="tabular font-medium text-foreground">{formatNumber(item.value)}</span>
          {(POSTURE_LABELS[item.metric] ?? item.metric).toLowerCase()}
        </span>
      {/each}
    </p>
  {/if}

  <Tabs.Root bind:value={tab} class="flex min-h-0 flex-1 flex-col gap-3">
    <div class="flex items-center gap-2">
      <Tabs.List class="h-9 w-fit">
        <Tabs.Trigger value="roles"><UserRound />Roles</Tabs.Trigger>
        <Tabs.Trigger value="policies"><Filter />Row policies</Tabs.Trigger>
        <Tabs.Trigger value="rules"><Gavel />Access rules</Tabs.Trigger>
        <Tabs.Trigger value="audit"><ScrollText />Audit</Tabs.Trigger>
      </Tabs.List>
      <Button
        variant="ghost"
        size="icon-sm"
        class="ms-auto size-8"
        aria-label="Refresh"
        onclick={() => (auth.refreshCatalog(), loadPosture())}
      >
        <RefreshCw />
      </Button>
    </div>

    <Tabs.Content value="roles" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Roles"
        columns={roleColumns}
        rows={roleRows}
        rowKey={(row) => String(row["name"])}
        onRowOpen={openRole}
      >
        {#snippet toolbar()}<Button size="sm" class="h-7" onclick={() => open("role")}>
            <Plus />New role
          </Button>{/snippet}
        {#snippet rowActions(row)}
          <Button
            variant="ghost"
            size="sm"
            class="h-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100"
            onclick={() => openRole(row)}
          >
            Details
          </Button>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="policies" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Row policies"
        columns={policyColumns}
        rows={policyRows}
        rowKey={(row) => String(row["name"])}
      >
        {#snippet toolbar()}<Button size="sm" class="h-7" onclick={() => open("policy")}>
            <Plus />New policy
          </Button>{/snippet}
        {#snippet empty()}
          <EmptyState
            icon={Filter}
            title="No row policies"
            description="Row policies limit which records a person sees or changes, and can mask sensitive fields."
          >
            <Button size="sm" onclick={() => open("policy")}><Plus />New policy</Button>
          </EmptyState>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="rules" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Access rules"
        columns={ruleColumns}
        rows={ruleRows}
        rowKey={(row) => String(row["key"])}
      >
        {#snippet toolbar()}<Button size="sm" class="h-7" onclick={() => open("rule")}>
            <Plus />New rule
          </Button>{/snippet}
        {#snippet empty()}
          <EmptyState
            icon={Gavel}
            title="No access rules"
            description="Rules apply everywhere: deny or record any operation that matches a condition."
          >
            <Button size="sm" onclick={() => open("rule")}><Plus />New rule</Button>
          </EmptyState>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="audit">
      <div class="rounded-lg border bg-card p-6 shadow-panel">
        <EmptyState
          icon={ScrollText}
          title="Record changes to a collection"
          description="Auditing writes who changed what, and when, to a tamper-evident log."
        >
          <Button size="sm" onclick={() => open("audit")}><Plus />Turn on auditing</Button>
        </EmptyState>
      </div>
    </Tabs.Content>
  </Tabs.Root>
</div>

<Sheet.Root bind:open={detailOpen}>
  <Sheet.Content class="flex w-full flex-col gap-0 p-0 sm:max-w-lg">
    <Sheet.Header class="border-b px-5 py-4">
      <Sheet.Title>{detail?.name}</Sheet.Title>
      <Sheet.Description>
        {detail?.rules.length}
        {detail?.rules.length === 1 ? "rule" : "rules"}
      </Sheet.Description>
    </Sheet.Header>
    <ul class="flex-1 divide-y overflow-y-auto">
      {#each detail?.rules ?? [] as rule, index (index)}
        <li class="flex flex-col gap-2 px-5 py-4">
          <div class="flex items-center gap-2">
            <StatusBadge
              status={rule.grant ? "ok" : "error"}
              label={rule.grant ? "Allow" : "Deny"}
            />
            <span class="text-sm font-medium">{scope(rule)}</span>
          </div>
          <div class="flex flex-wrap gap-1.5">
            {#each rule.privileges as privilege (privilege)}<Badge
                variant="secondary"
                class="font-normal"
              >
                {privilege.toLowerCase()}
              </Badge>{/each}
          </div>
          {#each Object.entries(rule.fields) as [object, fields] (object)}
            <p class="text-xs text-muted-foreground">Only fields {fields.join(", ")} of {object}</p>
          {/each}
        </li>
      {/each}
    </ul>
  </Sheet.Content>
</Sheet.Root>

<StatementDialog
  bind:open={dialogOpen}
  title={meta.title}
  submitLabel={meta.submit}
  success={meta.success}
  {compile}
  onDone={async () => (await auth.refreshCatalog(), await loadPosture())}
>
  {#if mode === "role"}
    <Field id="role-name" label="Name">
      <Input
        id="role-name"
        bind:value={name}
        placeholder="analyst"
        spellcheck={false}
        autocomplete="off"
      />
    </Field>
    <div class="grid gap-1.5">
      <p class="text-sm font-medium">Effect</p>
      <ToggleGroup.Root
        type="single"
        variant="outline"
        class="w-fit"
        value={ruleEffect}
        onValueChange={(next) => next && (ruleEffect = next as "grant" | "deny")}
      >
        <ToggleGroup.Item value="grant" class="px-3">Allow</ToggleGroup.Item>
        <ToggleGroup.Item value="deny" class="px-3">Deny</ToggleGroup.Item>
      </ToggleGroup.Root>
    </div>
    <div class="grid gap-1.5">
      <p class="text-sm font-medium">Permissions</p>
      <div class="flex flex-wrap gap-1.5">
        {#each PRIVILEGES as privilege (privilege)}
          <button
            type="button"
            aria-pressed={privileges.includes(privilege)}
            class={cn(
              "h-7 rounded-md border px-2.5 text-xs font-medium",
              privileges.includes(privilege)
                ? "border-primary/40 bg-accent text-accent-foreground"
                : "hover:bg-muted",
            )}
            onclick={() => (privileges = toggle(privileges, privilege))}
          >
            {privilege}
          </button>
        {/each}
      </div>
    </div>
    <Field id="role-scope" label="Applies to">
      <Choice
        id="role-scope"
        bind:value={objectKind}
        options={[
          { value: "collection", label: "Collections" },
          { value: "database", label: "The whole database" },
        ]}
      />
    </Field>
    {#if objectKind === "collection"}
      <div class="grid gap-1.5">
        <p class="text-sm font-medium">
          Collections <span class="font-normal text-muted-foreground">(none chosen means all)</span>
        </p>
        <div class="flex flex-wrap gap-1.5">
          {#each userCollections as entry (entry.name)}
            <button
              type="button"
              aria-pressed={objects.includes(entry.name)}
              class={cn(
                "h-7 rounded-md border px-2.5 text-xs font-medium",
                objects.includes(entry.name)
                  ? "border-primary/40 bg-accent text-accent-foreground"
                  : "hover:bg-muted",
              )}
              onclick={() => (objects = toggle(objects, entry.name))}
            >
              {entry.name}
            </button>
          {/each}
        </div>
      </div>
    {/if}
  {:else if mode === "policy"}
    <div class="grid grid-cols-2 gap-3">
      <Field id="pol-name" label="Name">
        <Input
          id="pol-name"
          bind:value={name}
          placeholder="tenant_isolation"
          spellcheck={false}
          autocomplete="off"
        />
      </Field>
      <Field id="pol-col" label="Collection">
        <Choice id="pol-col" bind:value={collection} options={collectionOptions} />
      </Field>
    </div>
    <Field
      id="pol-filter"
      label="Rows visible when"
      optional
      hint="Records that do not match are hidden from everyone this policy covers."
    >
      <Input
        id="pol-filter"
        bind:value={filter}
        placeholder="tenant == session.tenant"
        class="font-mono text-xs"
        spellcheck={false}
      />
    </Field>
    <Field id="pol-deny" label="Writes denied when" optional>
      <Input
        id="pol-deny"
        bind:value={denyWhen}
        placeholder={DENY_EXAMPLE}
        class="font-mono text-xs"
        spellcheck={false}
      />
    </Field>
    <div class="grid grid-cols-2 gap-3">
      <Field id="pol-mask" label="Mask field" optional>
        <Input id="pol-mask" bind:value={maskField} placeholder="email" spellcheck={false} />
      </Field>
      <Field id="pol-mask-expr" label="Shown as">
        <Input
          id="pol-mask-expr"
          bind:value={maskExpression}
          class="font-mono text-xs"
          spellcheck={false}
        />
      </Field>
    </div>
  {:else if mode === "rule"}
    <Field id="rule-name" label="Name">
      <Input
        id="rule-name"
        bind:value={name}
        placeholder="block_cross_tenant"
        spellcheck={false}
        autocomplete="off"
      />
    </Field>
    <Field id="rule-when" label="When">
      <Input
        id="rule-when"
        bind:value={condition}
        placeholder="session.tenant != row.tenant"
        class="font-mono text-xs"
        spellcheck={false}
      />
    </Field>
    <Field id="rule-then" label="Then">
      <Choice
        id="rule-then"
        bind:value={action}
        options={[
          { value: "deny", label: "Deny the operation" },
          { value: "audit", label: "Allow and record it" },
        ]}
      />
    </Field>
    <label class="flex items-center gap-2 text-sm">
      <Checkbox bind:checked={log} />Write every match to the audit log
    </label>
  {:else}
    <Field id="audit-col" label="Collection">
      <Choice id="audit-col" bind:value={collection} options={collectionOptions} />
    </Field>
    <div class="grid gap-1.5">
      <p class="text-sm font-medium">Record</p>
      <div class="flex flex-wrap gap-1.5">
        {#each ["select", "insert", "update", "delete"] as verb (verb)}
          <button
            type="button"
            aria-pressed={tracked.includes(verb)}
            class={cn(
              "h-7 rounded-md border px-2.5 text-xs font-medium",
              tracked.includes(verb)
                ? "border-primary/40 bg-accent text-accent-foreground"
                : "hover:bg-muted",
            )}
            onclick={() => (tracked = toggle(tracked, verb))}
          >
            {verb === "select" ? "reads" : `${verb}s`}
          </button>
        {/each}
      </div>
    </div>
  {/if}
</StatementDialog>
