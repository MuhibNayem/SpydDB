<script lang="ts">
  import { untrack } from "svelte";
  import Plus from "@lucide/svelte/icons/plus";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import StatementDialog from "$lib/components/common/StatementDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import type { Collection, Role } from "$lib/api";
  import { isSystemCollection } from "$lib/catalog";
  import Chips from "./Chips.svelte";
  import {
    FIELD_PERMISSIONS,
    PERMISSIONS,
    SCOPES,
    compileRole,
    draftFromRule,
    emptyRule,
    type RuleDraft,
  } from "./security";

  let {
    open = $bindable(false),
    role,
    collections,
    onDone,
  }: {
    open?: boolean;
    /** The role being edited, or null to create one. */
    role: Role | null;
    collections: Collection[];
    onDone: () => void | Promise<void>;
  } = $props();

  let name = $state("");
  let rules = $state<RuleDraft[]>([emptyRule()]);

  // Reset the form each time the dialog opens.
  // Reset the form when the dialog opens, and only then: reading the form's
  // own state here must not make later edits re-run the reset.
  $effect(() => {
    if (!open) return;
    untrack(() => {
      name = role?.name ?? "";
      rules = role?.rules.length ? role.rules.map(draftFromRule) : [emptyRule()];
    });
  });

  // Drop field limits that no longer belong to the rule's selected single collection.
  $effect(() => {
    if (!open) return;
    for (const rule of rules) {
      if (rule.scope !== "collections" || rule.objects.length !== 1) {
        if (untrack(() => rule.fields.length)) untrack(() => (rule.fields = []));
        continue;
      }
      const valid = new Set(fieldsOf(rule.objects).map((entry) => entry.value));
      if (!valid.size) continue;
      const current = untrack(() => rule.fields);
      const kept = current.filter((field) => valid.has(field));
      if (kept.length !== current.length) {
        untrack(() => (rule.fields = kept));
      }
    }
  });

  const userCollections = $derived(
    collections.filter((entry) => !isSystemCollection(entry.schema, entry.name)),
  );
  const systemCollections = $derived(
    collections.filter((entry) => isSystemCollection(entry.schema, entry.name)),
  );

  function fieldsOf(names: string[]): { value: string; label: string }[] {
    if (names.length !== 1) return [];
    const collection = collections.find((entry) => entry.name === names[0]);
    return (collection?.fields ?? []).map((field) => ({ value: field.name, label: field.name }));
  }

  function compile(): string {
    return compileRole(name, rules, role !== null);
  }
</script>

<StatementDialog
  bind:open
  title={role ? `Edit ${role.name}` : "New role"}
  description={role
    ? "Changes apply to everyone who holds this role, on their next request."
    : "A role is a set of permissions. People get roles in the server configuration."}
  submitLabel={role ? "Save role" : "Create role"}
  success={role ? "Role saved" : "Role created"}
  wide
  {compile}
  {onDone}
>
  <Field id="role-name" label="Name">
    <Input
      id="role-name"
      bind:value={name}
      placeholder="analyst"
      spellcheck={false}
      autocomplete="off"
      disabled={role !== null}
    />
  </Field>

  <div class="grid gap-3">
    <div class="flex items-center justify-between">
      <p class="text-sm font-medium">Rules</p>
      <p class="text-xs text-muted-foreground">A matching deny always wins over an allow.</p>
    </div>
    {#each rules as rule, index (index)}
      <section class="grid gap-3 rounded-lg border bg-muted/30 p-3">
        <div class="flex items-center gap-2">
          <ToggleGroup.Root
            type="single"
            variant="outline"
            size="sm"
            bind:value={
              () => rule.effect,
              (next) => {
                if (next) rule.effect = next as "grant" | "deny";
              }
            }
            aria-label="Effect"
          >
            <ToggleGroup.Item value="grant" class="px-3 text-xs">Allow</ToggleGroup.Item>
            <ToggleGroup.Item value="deny" class="px-3 text-xs">Deny</ToggleGroup.Item>
          </ToggleGroup.Root>
          <span class="text-xs text-muted-foreground">Rule {index + 1}</span>
          {#if rules.length > 1}
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              class="ms-auto size-7 text-muted-foreground"
              aria-label={`Remove rule ${index + 1}`}
              onclick={() => (rules = rules.filter((_, at) => at !== index))}
            >
              <Trash2 />
            </Button>
          {/if}
        </div>
        <div class="grid gap-1.5">
          <p class="text-xs font-medium text-muted-foreground">Permissions</p>
          <Chips label="Permissions" options={PERMISSIONS} bind:selected={rule.privileges} />
        </div>
        <div class="grid gap-1.5">
          <p class="text-xs font-medium text-muted-foreground">Applies to</p>
          <Choice bind:value={rule.scope} options={SCOPES} label="Applies to" class="h-8" />
        </div>
        {#if rule.scope === "collections"}
          <div class="grid gap-1.5">
            {#if userCollections.length}
              <p class="text-xs font-medium text-muted-foreground">Your collections</p>
              <Chips
                label="Collections"
                options={userCollections.map((entry) => ({
                  value: entry.name,
                  label: entry.name,
                }))}
                bind:selected={rule.objects}
              />
            {:else}
              <p class="text-xs text-muted-foreground">
                This database has no collections of its own yet. Create one in Schema, or choose
                "Every collection".
              </p>
            {/if}
            {#if systemCollections.length}
              <p class="mt-1 text-xs font-medium text-muted-foreground">
                Built-in collections <span class="font-normal">(APM, alerts)</span>
              </p>
              <Chips
                label="Built-in collections"
                options={systemCollections.map((entry) => ({
                  value: entry.name,
                  label: entry.name,
                }))}
                bind:selected={rule.objects}
              />
            {/if}
          </div>
          {#if fieldsOf(rule.objects).length && rule.privileges.some( (privilege) => FIELD_PERMISSIONS.includes(privilege) )}
            <div class="grid gap-1.5">
              <p class="text-xs font-medium text-muted-foreground">
                Only these fields <span class="font-normal">
                  (optional; applies to read, add and edit)
                </span>
              </p>
              <Chips label="Fields" options={fieldsOf(rule.objects)} bind:selected={rule.fields} />
            </div>
          {/if}
        {/if}
      </section>
    {/each}
    <Button
      type="button"
      variant="outline"
      size="sm"
      class="w-fit"
      onclick={() => (rules = [...rules, emptyRule()])}
    >
      <Plus />Add rule
    </Button>
  </div>
</StatementDialog>
