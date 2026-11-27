<script lang="ts">
  import { untrack } from "svelte";
  import Plus from "@lucide/svelte/icons/plus";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Switch } from "$lib/components/ui/switch";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import StatementDialog from "$lib/components/common/StatementDialog.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import type { RulePolicy } from "$lib/api";
  import { compileAccessRule, type ConditionDraft } from "./security";

  let {
    open = $bindable(false),
    rule,
    onDone,
  }: {
    open?: boolean;
    /** The rule being edited, or null to create one. */
    rule: RulePolicy | null;
    onDone: () => void | Promise<void>;
  } = $props();

  let name = $state("");
  let conditions = $state<ConditionDraft[]>([]);
  let log = $state(true);

  // Reset the form when the dialog opens, and only then: reading the form's
  // own state here must not make later edits re-run the reset.
  $effect(() => {
    if (!open) return;
    untrack(() => {
      name = rule?.name ?? "";
      conditions = rule?.rules.length
        ? rule.rules.map((entry) => ({
            when: entry.condition,
            then: entry.action === "audit" ? "audit" : "deny",
          }))
        : [{ when: "", then: "deny" }];
      log = rule ? rule.log !== null : true;
    });
  });

  function compile(): string {
    return compileAccessRule(name, conditions, log, rule !== null);
  }
</script>

<StatementDialog
  bind:open
  title={rule ? `Edit ${rule.name}` : "New access rule"}
  description="An access rule applies to every collection that has the fields its conditions name, for everyone, administrators included."
  submitLabel={rule ? "Save rule" : "Create rule"}
  success={rule ? "Rule saved" : "Rule created"}
  wide
  {compile}
  {onDone}
>
  <Field id="rule-name" label="Name">
    <Input
      id="rule-name"
      bind:value={name}
      placeholder="hide_archived"
      spellcheck={false}
      autocomplete="off"
      disabled={rule !== null}
    />
  </Field>

  <div class="grid gap-3">
    <p class="text-sm font-medium">Conditions</p>
    {#each conditions as condition, index (index)}
      <section class="grid gap-3 rounded-lg border bg-muted/30 p-3">
        <div class="flex items-end gap-2">
          <div class="min-w-0 flex-1">
            <Field id={`rule-when-${index}`} label="When">
              <Input
                id={`rule-when-${index}`}
                bind:value={condition.when}
                placeholder="row.archived == true"
                class="font-mono text-xs"
                spellcheck={false}
              />
            </Field>
          </div>
          {#if conditions.length > 1}
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              class="size-9 text-muted-foreground"
              aria-label={`Remove condition ${index + 1}`}
              onclick={() => (conditions = conditions.filter((_, at) => at !== index))}
            >
              <Trash2 />
            </Button>
          {/if}
        </div>
        <div class="flex flex-wrap items-center gap-3">
          <span class="text-xs font-medium text-muted-foreground">Then</span>
          <ToggleGroup.Root
            type="single"
            variant="outline"
            size="sm"
            bind:value={
              () => condition.then,
              (next) => {
                if (next) condition.then = next as "deny" | "audit";
              }
            }
            aria-label="Then"
          >
            <ToggleGroup.Item value="deny" class="px-3 text-xs">Hide the row</ToggleGroup.Item>
            <ToggleGroup.Item value="audit" class="px-3 text-xs">Allow and record</ToggleGroup.Item>
          </ToggleGroup.Root>
        </div>
      </section>
    {/each}
    <Button
      type="button"
      variant="outline"
      size="sm"
      class="w-fit"
      onclick={() => (conditions = [...conditions, { when: "", then: "deny" }])}
    >
      <Plus />Add condition
    </Button>
  </div>

  <label class="flex items-center justify-between gap-4 rounded-lg border px-3 py-2.5">
    <span>
      <span class="block text-sm font-medium">Write decisions to the audit log</span>
      <span class="block text-xs text-muted-foreground">
        Records how many rows each rule hid or allowed, per statement.
      </span>
    </span>
    <Switch bind:checked={log} />
  </label>
  <p class="text-xs text-muted-foreground">
    Conditions read the row as <code class="font-mono">row.field</code> and the person as
    <code class="font-mono">session.user</code> or <code class="font-mono">session.tenant</code>.
  </p>
</StatementDialog>
