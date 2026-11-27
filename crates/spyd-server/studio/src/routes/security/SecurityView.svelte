<script lang="ts">
  import ShieldCheck from "@lucide/svelte/icons/shield-check";
  import Plus from "@lucide/svelte/icons/plus";
  import UserRound from "@lucide/svelte/icons/user-round";
  import UsersRound from "@lucide/svelte/icons/users-round";
  import Filter from "@lucide/svelte/icons/filter";
  import Gavel from "@lucide/svelte/icons/gavel";
  import ScrollText from "@lucide/svelte/icons/scroll-text";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import Pencil from "@lucide/svelte/icons/pencil";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import Lock from "@lucide/svelte/icons/lock";
  import TriangleAlert from "@lucide/svelte/icons/triangle-alert";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as Sheet from "$lib/components/ui/sheet";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import StatusBadge from "$lib/components/common/StatusBadge.svelte";
  import ConfirmDialog from "$lib/components/common/ConfirmDialog.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { api, runQuery, type Policy, type Role, type RulePolicy } from "$lib/api";
  import { ident } from "$lib/spydql";
  import { auth } from "$lib/session.svelte";
  import RoleDialog from "./RoleDialog.svelte";
  import PolicyDialog from "./PolicyDialog.svelte";
  import RuleDialog from "./RuleDialog.svelte";
  import AuditPanel from "./AuditPanel.svelte";
  import { describeRule, literal, managesSecurity, permissionLabel } from "./security";

  interface Identity {
    user: string;
    roles: string[];
    tenant: number | null;
    sign_in: "token" | "password";
  }

  let tab = $state("roles");
  const catalog = $derived(auth.catalog);
  const canManage = $derived(!!auth.session?.can_manage);
  const roles = $derived(catalog?.roles ?? []);
  const policies = $derived(catalog?.policies ?? []);
  const rules = $derived(catalog?.rule_policies ?? []);
  const collections = $derived(catalog?.collections ?? []);

  // ---- People (from the server configuration; managers only) --------------

  let people = $state<Identity[]>([]);
  let directories = $state<string[]>([]);

  async function loadPeople(): Promise<void> {
    if (!canManage) return;
    try {
      const reply = await api<{ identities: Identity[]; external_directories: string[] }>(
        "/v1/admin/identities",
      );
      people = reply.identities;
      directories = reply.external_directories;
    } catch {
      people = [];
    }
  }

  $effect(() => {
    void auth.database;
    void loadPeople();
  });

  function membersOf(role: string): Identity[] {
    return people.filter((person) => person.roles.includes(role));
  }

  // Roles people hold that were never defined: their requests are refused.
  const undefinedRoles = $derived(
    [...new Set(people.flatMap((person) => person.roles))].filter(
      (name) => !roles.some((role) => role.name === name),
    ),
  );

  async function refresh(): Promise<void> {
    await Promise.all([auth.refreshCatalog(), loadPeople()]);
  }

  // ---- Grids --------------------------------------------------------------

  const roleColumns = $derived<GridColumn[]>([
    { id: "name", label: "Role", width: 180 },
    { id: "access", label: "Allows and denies", width: 520 },
    ...(canManage ? [{ id: "members", label: "People", numeric: true, width: 90 }] : []),
    { id: "rules", label: "Rules", numeric: true, width: 80 },
  ]);
  const roleRows = $derived<GridRow[]>(
    roles.map((role) => ({
      name: role.name,
      access: role.rules.map(describeRule).join("; "),
      members: canManage ? membersOf(role.name).length : null,
      rules: role.rules.length,
    })),
  );

  const policyColumns: GridColumn[] = [
    { id: "name", label: "Policy", width: 170 },
    { id: "collection", label: "Collection", width: 150 },
    { id: "filter", label: "Rows visible when", width: 240 },
    { id: "deny", label: "Rows hidden when", width: 220 },
    { id: "masks", label: "Masked fields", width: 200 },
  ];
  const policyRows = $derived<GridRow[]>(
    policies.map((policy) => ({
      name: policy.name,
      collection:
        policy.schema && policy.schema !== "public"
          ? `${policy.schema}.${policy.collection}`
          : policy.collection,
      filter: policy.filter ?? "Always",
      deny: policy.deny ?? "Never",
      masks:
        policy.masks
          .map((mask) =>
            mask.roles.length ? `${mask.field} (${mask.roles.join(", ")})` : mask.field,
          )
          .join(", ") || "None",
    })),
  );

  const ruleColumns: GridColumn[] = [
    { id: "name", label: "Rule", width: 180 },
    { id: "when", label: "Conditions", width: 440 },
    { id: "log", label: "Recorded", width: 110 },
  ];
  const ruleRows = $derived<GridRow[]>(
    rules.map((rule) => ({
      name: rule.name,
      when: rule.rules
        .map(
          (entry) =>
            `${entry.condition} → ${entry.action === "audit" ? "allow and record" : "hide"}`,
        )
        .join("; "),
      log: rule.log !== null ? "Yes" : "No",
    })),
  );

  const peopleColumns: GridColumn[] = [
    { id: "user", label: "Person", width: 180 },
    { id: "sign_in", label: "Signs in with", width: 140 },
    { id: "roles", label: "Roles", width: 320 },
    { id: "tenant", label: "Tenant", width: 100 },
  ];
  const peopleRows = $derived<GridRow[]>(
    people.map((person, index) => ({
      key: `${person.user}:${index}`,
      user: person.user,
      sign_in: person.sign_in === "password" ? "Password" : "Access token",
      roles: person.roles.join(", ") || "No roles",
      tenant: person.tenant === null ? "None" : String(person.tenant),
    })),
  );

  // ---- Details, edit, delete ------------------------------------------------

  type Kind = "role" | "policy" | "rule";
  let detailKind = $state<Kind>("role");
  let detailName = $state("");
  let detailOpen = $state(false);

  const detailRole = $derived(roles.find((role) => role.name === detailName) ?? null);
  const detailPolicy = $derived(policies.find((policy) => policy.name === detailName) ?? null);
  const detailRule = $derived(rules.find((rule) => rule.name === detailName) ?? null);

  function show(kind: Kind, name: string): void {
    detailKind = kind;
    detailName = name;
    detailOpen = true;
  }

  let roleEdit = $state<Role | null>(null);
  let roleOpen = $state(false);
  let policyEdit = $state<Policy | null>(null);
  let policyOpen = $state(false);
  let ruleEdit = $state<RulePolicy | null>(null);
  let ruleOpen = $state(false);

  function edit(kind: Kind, name: string | null): void {
    detailOpen = false;
    if (kind === "role") {
      roleEdit = name ? (roles.find((role) => role.name === name) ?? null) : null;
      roleOpen = true;
    } else if (kind === "policy") {
      policyEdit = name ? (policies.find((policy) => policy.name === name) ?? null) : null;
      policyOpen = true;
    } else {
      ruleEdit = name ? (rules.find((rule) => rule.name === name) ?? null) : null;
      ruleOpen = true;
    }
  }

  let deleteOpen = $state(false);
  let deleteKind = $state<Kind>("role");
  let deleteName = $state("");

  function askDelete(kind: Kind, name: string): void {
    detailOpen = false;
    deleteKind = kind;
    deleteName = name;
    deleteOpen = true;
  }

  const deleteStatement = $derived(
    deleteKind === "role" ? `drop role ${ident(deleteName)}` : `drop policy ${ident(deleteName)}`,
  );
  const deleteText = $derived.by(() => {
    if (deleteKind === "role") {
      const holders = membersOf(deleteName).length;
      return holders
        ? `${holders} ${holders === 1 ? "person holds" : "people hold"} this role. Their requests are refused until the role is created again or removed from them in the server configuration.`
        : "Nobody is assigned this role in the server configuration.";
    }
    if (deleteKind === "policy") {
      const target = policies.find((policy) => policy.name === deleteName);
      const effects: string[] = [];
      if (target?.filter || target?.deny) effects.push("rows it hides become visible again");
      if (target?.masks.length) effects.push("masked fields show their real values");
      return effects.length
        ? `For everyone it applies to, ${effects.join(", and ")}.`
        : "It stops applying to the collection.";
    }
    return "Rows it hides become visible again, and it stops recording decisions.";
  });

  async function remove(): Promise<void> {
    await runQuery(deleteStatement);
    toast.success(
      `${deleteKind === "role" ? "Role" : deleteKind === "policy" ? "Policy" : "Rule"} deleted`,
    );
    await refresh();
  }

  // A role the last manager depends on cannot be deleted; say so up front.
  function isLastManager(role: Role): boolean {
    return (
      managesSecurity(role) && !roles.some((other) => other !== role && managesSecurity(other))
    );
  }
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <PageHeader
    title="Security"
    description="Who can read and change what, row by row and field by field."
    icon={ShieldCheck}
    tone="sage"
  />

  {#if !canManage}
    <p
      class="flex items-center gap-2 rounded-lg border bg-card px-4 py-2.5 text-[0.8125rem] text-muted-foreground"
    >
      <Lock class="size-4 shrink-0" />
      {#if auth.session?.roles.length}
        You are signed in with the {auth.session.roles.join(", ")}
        {auth.session.roles.length === 1 ? "role" : "roles"}. Only people who can administer
        security see roles and policies in full and can change them.
      {:else}
        Only people who can administer security see roles and policies in full and can change them.
      {/if}
    </p>
  {:else if undefinedRoles.length}
    <p
      class="flex items-start gap-2 rounded-lg bg-warning-soft px-4 py-2.5 text-[0.8125rem] text-warning"
      role="note"
    >
      <TriangleAlert class="mt-0.5 size-4 shrink-0" />
      <span>
        {undefinedRoles.length === 1 ? "The role" : "The roles"}
        <span class="font-medium">{undefinedRoles.join(", ")}</span>
        {undefinedRoles.length === 1 ? "is" : "are"} given to people but not defined, so their requests
        are refused. Create {undefinedRoles.length === 1 ? "it" : "them"} here.
      </span>
    </p>
  {/if}

  <Tabs.Root bind:value={tab} class="flex min-h-0 flex-1 flex-col gap-3">
    <div class="flex items-center gap-2">
      <Tabs.List class="h-9 w-fit">
        <Tabs.Trigger value="roles"><UserRound />Roles</Tabs.Trigger>
        <Tabs.Trigger value="policies"><Filter />Row policies</Tabs.Trigger>
        <Tabs.Trigger value="rules"><Gavel />Access rules</Tabs.Trigger>
        {#if canManage}
          <Tabs.Trigger value="people"><UsersRound />People</Tabs.Trigger>
          <Tabs.Trigger value="audit"><ScrollText />Audit log</Tabs.Trigger>
        {/if}
      </Tabs.List>
      <Button
        variant="ghost"
        size="icon-sm"
        class="ms-auto size-8"
        aria-label="Refresh"
        onclick={refresh}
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
        onRowOpen={(row) => show("role", String(row["name"]))}
      >
        {#snippet toolbar()}
          {#if canManage}
            <Button size="sm" class="h-7" onclick={() => edit("role", null)}>
              <Plus />New role
            </Button>
          {/if}
        {/snippet}
        {#snippet rowActions(row)}
          <Button
            variant="ghost"
            size="sm"
            class="h-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100"
            onclick={() => show("role", String(row["name"]))}
          >
            Details
          </Button>
        {/snippet}
        {#snippet empty()}
          <EmptyState
            icon={UserRound}
            title={canManage ? "No roles" : "No roles you can see"}
            description="A role is a set of permissions that people receive in the server configuration."
          />
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="policies" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Row policies"
        columns={policyColumns}
        rows={policyRows}
        rowKey={(row) => String(row["name"])}
        onRowOpen={(row) => show("policy", String(row["name"]))}
      >
        {#snippet toolbar()}
          {#if canManage}
            <Button size="sm" class="h-7" onclick={() => edit("policy", null)}>
              <Plus />New policy
            </Button>
          {/if}
        {/snippet}
        {#snippet rowActions(row)}
          <Button
            variant="ghost"
            size="sm"
            class="h-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100"
            onclick={() => show("policy", String(row["name"]))}
          >
            Details
          </Button>
        {/snippet}
        {#snippet empty()}
          <EmptyState
            icon={Filter}
            title="No row policies"
            description="Row policies decide which records people see or change, and can mask sensitive fields."
          >
            {#if canManage}
              <Button size="sm" onclick={() => edit("policy", null)}><Plus />New policy</Button>
            {/if}
          </EmptyState>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    <Tabs.Content value="rules" class="flex min-h-80 flex-1 flex-col">
      <LocalGrid
        label="Access rules"
        columns={ruleColumns}
        rows={ruleRows}
        rowKey={(row) => String(row["name"])}
        onRowOpen={(row) => show("rule", String(row["name"]))}
      >
        {#snippet toolbar()}
          {#if canManage}
            <Button size="sm" class="h-7" onclick={() => edit("rule", null)}>
              <Plus />New rule
            </Button>
          {/if}
        {/snippet}
        {#snippet rowActions(row)}
          <Button
            variant="ghost"
            size="sm"
            class="h-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100"
            onclick={() => show("rule", String(row["name"]))}
          >
            Details
          </Button>
        {/snippet}
        {#snippet empty()}
          <EmptyState
            icon={Gavel}
            title="No access rules"
            description="Access rules apply to every collection: hide rows that match a condition, or allow and record them."
          >
            {#if canManage}
              <Button size="sm" onclick={() => edit("rule", null)}><Plus />New rule</Button>
            {/if}
          </EmptyState>
        {/snippet}
      </LocalGrid>
    </Tabs.Content>

    {#if canManage}
      <Tabs.Content value="people" class="flex min-h-80 flex-1 flex-col gap-3">
        <p class="text-[0.8125rem] text-muted-foreground">
          People and their roles are set in the server configuration{directories.length
            ? `, and by your ${directories.map((entry) => entry.toUpperCase()).join(", ")} directory`
            : ""}. Tokens and passwords are never shown.
        </p>
        <LocalGrid
          label="People"
          columns={peopleColumns}
          rows={peopleRows}
          rowKey={(row) => String(row["key"])}
        >
          {#snippet empty()}
            <EmptyState
              icon={UsersRound}
              title="No people in the configuration"
              description={directories.length
                ? "Everyone signs in through an external directory."
                : "Add access tokens or password users to the server configuration."}
            />
          {/snippet}
        </LocalGrid>
      </Tabs.Content>

      <Tabs.Content value="audit" class="flex min-h-80 flex-1 flex-col">
        <!-- Mounted only while open, so it always shows the latest records. -->
        {#if tab === "audit"}<AuditPanel />{/if}
      </Tabs.Content>
    {/if}
  </Tabs.Root>
</div>

<Sheet.Root bind:open={detailOpen}>
  <Sheet.Content
    class="flex flex-col gap-0 p-0 data-[side=right]:w-full data-[side=right]:sm:max-w-lg"
  >
    <Sheet.Header class="border-b px-5 py-4">
      <Sheet.Title>{detailName}</Sheet.Title>
      <Sheet.Description>
        {detailKind === "role" ? "Role" : detailKind === "policy" ? "Row policy" : "Access rule"}
      </Sheet.Description>
    </Sheet.Header>

    <div class="flex-1 overflow-y-auto">
      {#if detailKind === "role" && detailRole}
        <section class="border-b px-5 py-4">
          <h3 class="mb-3 text-xs font-medium text-muted-foreground">Rules</h3>
          <ul class="grid gap-3">
            {#each detailRole.rules as rule, index (index)}
              <li class="grid gap-2 rounded-lg border px-3 py-2.5">
                <div class="flex items-center gap-2">
                  <StatusBadge
                    status={rule.grant ? "ok" : "error"}
                    label={rule.grant ? "Allow" : "Deny"}
                  />
                  <span class="text-[0.8125rem]">
                    {describeRule(rule).replace(/^(Allow|Deny) /, "")}
                  </span>
                </div>

                {#each Object.entries(rule.fields) as [privilege, fields] (privilege)}
                  <p class="text-xs text-muted-foreground">
                    {permissionLabel(privilege)} only fields {fields.join(", ")}
                  </p>
                {/each}
              </li>
            {/each}
          </ul>
        </section>
        {#if canManage}
          <section class="px-5 py-4">
            <h3 class="mb-2 text-xs font-medium text-muted-foreground">People with this role</h3>
            {#if membersOf(detailRole.name).length}
              <ul class="grid gap-1.5">
                {#each membersOf(detailRole.name) as person (person.user + person.sign_in)}
                  <li class="flex items-center gap-2 text-[0.8125rem]">
                    <span class="font-medium">{person.user}</span>
                    <span class="text-xs text-muted-foreground">
                      {person.sign_in === "password"
                        ? "password"
                        : "access token"}{person.tenant !== null
                        ? ` · tenant ${person.tenant}`
                        : ""}
                    </span>
                  </li>
                {/each}
              </ul>
            {:else}
              <p class="text-[0.8125rem] text-muted-foreground">
                Nobody in the server configuration{directories.length
                  ? "; directory users may still hold it"
                  : ""}.
              </p>
            {/if}
          </section>
        {/if}
      {:else if detailKind === "policy" && detailPolicy}
        <dl class="grid gap-4 px-5 py-4 text-[0.8125rem]">
          <div>
            <dt class="text-xs text-muted-foreground">Collection</dt>
            <dd class="mt-0.5 font-medium">{detailPolicy.collection}</dd>
          </div>
          <div>
            <dt class="text-xs text-muted-foreground">Rows visible when</dt>
            <dd class="mt-0.5 font-mono text-xs">{detailPolicy.filter ?? "Always"}</dd>
          </div>
          <div>
            <dt class="text-xs text-muted-foreground">Rows hidden and protected when</dt>
            <dd class="mt-0.5 font-mono text-xs">{detailPolicy.deny ?? "Never"}</dd>
          </div>
          <div>
            <dt class="text-xs text-muted-foreground">Masked fields</dt>
            <dd class="mt-1 grid gap-1.5">
              {#each detailPolicy.masks as mask (mask.field)}
                <p>
                  <span class="font-medium">{mask.field}</span>
                  <span class="text-muted-foreground">
                    shown as <span class="font-mono text-xs text-foreground">
                      {literal(mask.expression)}
                    </span>
                    to {mask.roles.length ? mask.roles.join(", ") : "everyone"}
                  </span>
                </p>
              {:else}
                <p class="text-muted-foreground">None</p>
              {/each}
            </dd>
          </div>
          <p class="text-xs text-muted-foreground">
            Applies to everyone who reads or writes {detailPolicy.collection}, administrators
            included.
          </p>
        </dl>
      {:else if detailKind === "rule" && detailRule}
        <div class="grid gap-3 px-5 py-4 text-[0.8125rem]">
          {#each detailRule.rules as entry, index (index)}
            <div class="rounded-lg border px-3 py-2.5">
              <p class="text-xs text-muted-foreground">When</p>
              <p class="font-mono text-xs">{entry.condition}</p>
              <p class="mt-2 text-xs text-muted-foreground">Then</p>
              <p>{entry.action === "audit" ? "Allow and record" : "Hide the row"}</p>
            </div>
          {/each}
          <p class="text-xs text-muted-foreground">
            {detailRule.log !== null
              ? "Decisions are written to the audit log."
              : "Decisions are not written to the audit log."}
          </p>
        </div>
      {/if}
    </div>

    {#if canManage}
      <div class="flex items-center justify-end gap-2 border-t px-5 py-3">
        {#if detailKind === "role" && detailRole && isLastManager(detailRole)}
          <p class="me-auto text-xs text-muted-foreground">
            The only role that can administer security.
          </p>
        {/if}
        <Button
          variant="outline"
          size="sm"
          disabled={detailKind === "role" && !!detailRole && isLastManager(detailRole)}
          onclick={() => askDelete(detailKind, detailName)}
        >
          <Trash2 />Delete
        </Button>
        <Button size="sm" onclick={() => edit(detailKind, detailName)}><Pencil />Edit</Button>
      </div>
    {/if}
  </Sheet.Content>
</Sheet.Root>

<RoleDialog bind:open={roleOpen} role={roleEdit} {collections} onDone={refresh} />
<PolicyDialog bind:open={policyOpen} policy={policyEdit} {collections} {roles} onDone={refresh} />
<RuleDialog bind:open={ruleOpen} rule={ruleEdit} onDone={refresh} />

<ConfirmDialog
  bind:open={deleteOpen}
  title={`Delete ${deleteName}?`}
  description={deleteText}
  statement={deleteStatement}
  confirmLabel={`Delete ${deleteKind === "role" ? "role" : deleteKind === "policy" ? "policy" : "rule"}`}
  destructive
  onConfirm={remove}
/>
