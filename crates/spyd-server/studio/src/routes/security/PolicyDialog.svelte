<script lang="ts">
  import { untrack } from "svelte";
  import Plus from "@lucide/svelte/icons/plus";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import TriangleAlert from "@lucide/svelte/icons/triangle-alert";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import StatementDialog from "$lib/components/common/StatementDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import type { Collection, Policy, Role } from "$lib/api";
  import { auth } from "$lib/session.svelte";
  import { isSystemCollection } from "$lib/catalog";
  import Chips from "./Chips.svelte";
  import { compilePolicy, type MaskDraft } from "./security";

  let {
    open = $bindable(false),
    policy,
    collections,
    roles,
    onDone,
  }: {
    open?: boolean;
    /** The policy being edited, or null to create one. */
    policy: Policy | null;
    collections: Collection[];
    roles: Role[];
    onDone: () => void | Promise<void>;
  } = $props();

  let name = $state("");
  let collection = $state("");
  let filter = $state("");
  let hideWhen = $state("");
  let masks = $state<MaskDraft[]>([]);
  let maskAudience = $state<string[]>([]);

  // Reset the form when the dialog opens, and only then: reading the form's
  // own state here must not make later edits re-run the reset.
  $effect(() => {
    if (!open) return;
    untrack(() => {
      name = policy?.name ?? "";
      collection =
        policy?.collection ??
        (
          collections.find((entry) => !isSystemCollection(entry.schema, entry.name)) ??
          collections[0]
        )?.name ??
        "";
      filter = policy?.filter ?? "";
      hideWhen = policy?.deny ?? "";
      masks = (policy?.masks ?? []).map((mask) => ({
        field: mask.field,
        shownAs: mask.expression,
        roles: [...mask.roles],
      }));
      maskAudience = masks.map((mask) => (mask.roles.length ? "roles" : "everyone"));
    });
  });

  // Clear mask fields that do not exist on the newly chosen collection.
  $effect(() => {
    if (!open || !fields.length) return;
    const valid = new Set(fields.map((entry) => entry.value));
    untrack(() => {
      for (const mask of masks) {
        if (mask.field && !valid.has(mask.field)) {
          mask.field = "";
        }
      }
    });
  });

  const fields = $derived(
    (collections.find((entry) => entry.name === collection)?.fields ?? []).map((field) => ({
      value: field.name,
      label: field.name,
    })),
  );
  const roleOptions = $derived(roles.map((role) => ({ value: role.name, label: role.name })));

  function addMask(): void {
    masks = [...masks, { field: fields[0]?.value ?? "", shownAs: '"***"', roles: [] }];
    maskAudience = [...maskAudience, "everyone"];
  }

  function removeMask(index: number): void {
    masks = masks.filter((_, at) => at !== index);
    maskAudience = maskAudience.filter((_, at) => at !== index);
  }

  // The engine applies a policy to every session, administrators included.
  // Spell out the cases that would hide data from the person writing it.
  const noTenant = $derived(auth.session?.tenant === null || auth.session?.tenant === undefined);
  const tenantLockout = $derived(noTenant && /session\.tenant/.test(filter));
  const maskedForEveryone = $derived(
    masks.some((mask, index) => mask.field && maskAudience[index] !== "roles"),
  );

  function compile(): string {
    const resolved = masks.map((mask, index) => {
      if (maskAudience[index] === "roles" && !mask.roles.length)
        throw new Error(`Choose who sees the mask on ${mask.field || `mask ${index + 1}`}.`);
      return { ...mask, roles: maskAudience[index] === "roles" ? mask.roles : [] };
    });
    return compilePolicy(name, collection, filter, hideWhen, resolved, policy !== null);
  }

  const collectionOptions = $derived(
    collections.map((entry) => ({ value: entry.name, label: entry.name })),
  );
</script>

<StatementDialog
  bind:open
  title={policy ? `Edit ${policy.name}` : "New row policy"}
  description="A row policy applies to everyone who reads or writes the collection, administrators included."
  submitLabel={policy ? "Save policy" : "Create policy"}
  success={policy ? "Policy saved" : "Policy created"}
  wide
  {compile}
  {onDone}
>
  <div class="grid gap-3 sm:grid-cols-2">
    <Field id="pol-name" label="Name">
      <Input
        id="pol-name"
        bind:value={name}
        placeholder="tenant_rows"
        spellcheck={false}
        autocomplete="off"
        disabled={policy !== null}
      />
    </Field>
    <Field id="pol-col" label="Collection">
      {#if collectionOptions.length}
        <Choice id="pol-col" bind:value={collection} options={collectionOptions} />
      {:else}
        <p class="text-xs text-muted-foreground">Create a collection in Schema first.</p>
      {/if}
    </Field>
  </div>

  <Field
    id="pol-filter"
    label="Rows visible when"
    optional
    hint="Only rows where this holds can be read or changed. Example: session.tenant == row.tenant"
  >
    <Input id="pol-filter" bind:value={filter} class="font-mono text-xs" spellcheck={false} />
  </Field>
  {#if tenantLockout}
    <p
      class="flex items-start gap-2 rounded-md bg-warning-soft px-3 py-2 text-xs text-warning"
      role="note"
    >
      <TriangleAlert class="mt-0.5 size-3.5 shrink-0" />
      You have no tenant, so this filter hides every row from you too. You can still edit or delete the
      policy here afterwards.
    </p>
  {/if}

  <Field
    id="pol-hide"
    label="Rows hidden and protected when"
    optional
    hint="Matching rows are hidden and cannot be changed. Example: row.status == &quot;locked&quot;"
  >
    <Input id="pol-hide" bind:value={hideWhen} class="font-mono text-xs" spellcheck={false} />
  </Field>

  <div class="grid gap-2">
    <div class="flex items-center justify-between">
      <p class="text-sm font-medium">Masked fields</p>
      <Button
        type="button"
        variant="outline"
        size="sm"
        class="h-7"
        disabled={!fields.length}
        onclick={addMask}
      >
        <Plus />Add mask
      </Button>
    </div>
    {#if !masks.length}
      <p class="text-xs text-muted-foreground">
        A mask shows a replacement value instead of the real one, for example *** for an email.
      </p>
    {/if}
    {#each masks as mask, index (index)}
      <section class="grid gap-3 rounded-lg border bg-muted/30 p-3">
        <div class="grid gap-3 sm:grid-cols-[1fr_1fr_auto] sm:items-end">
          <Field id={`mask-field-${index}`} label="Field">
            <Choice id={`mask-field-${index}`} bind:value={mask.field} options={fields} />
          </Field>
          <Field id={`mask-as-${index}`} label="Shown as">
            <Input
              id={`mask-as-${index}`}
              bind:value={mask.shownAs}
              class="font-mono text-xs"
              spellcheck={false}
            />
          </Field>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            class="size-9 text-muted-foreground"
            aria-label={mask.field ? `Remove mask on ${mask.field}` : `Remove mask ${index + 1}`}
            onclick={() => removeMask(index)}
          >
            <Trash2 />
          </Button>
        </div>
        <div class="grid gap-1.5">
          <p class="text-xs font-medium text-muted-foreground">Masked for</p>
          <ToggleGroup.Root
            type="single"
            variant="outline"
            size="sm"
            bind:value={
              () => maskAudience[index] ?? "everyone",
              (next) => {
                if (next) maskAudience[index] = next;
              }
            }
            aria-label="Masked for"
            class="w-fit"
          >
            <ToggleGroup.Item value="everyone" class="px-3 text-xs">Everyone</ToggleGroup.Item>
            <ToggleGroup.Item value="roles" class="px-3 text-xs">Chosen roles</ToggleGroup.Item>
          </ToggleGroup.Root>
          {#if maskAudience[index] === "roles"}
            <Chips
              label="Roles that see the mask"
              options={roleOptions}
              bind:selected={mask.roles}
            />
            <p class="text-xs text-muted-foreground">Everyone else sees the real value.</p>
          {/if}
        </div>
      </section>
    {/each}
    {#if maskedForEveryone}
      <p class="flex items-start gap-2 text-xs text-muted-foreground" role="note">
        <TriangleAlert class="mt-0.5 size-3.5 shrink-0 text-warning" />
        A mask for everyone hides the real value from administrators as well.
      </p>
    {/if}
  </div>
</StatementDialog>
