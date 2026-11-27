<script lang="ts">
  import Plus from "@lucide/svelte/icons/plus";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import { Input } from "$lib/components/ui/input";
  import { Button } from "$lib/components/ui/button";
  import { Switch } from "$lib/components/ui/switch";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import { Label } from "$lib/components/ui/label";
  import StatementDialog from "$lib/components/common/StatementDialog.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import { ident, target } from "$lib/spydql";
  import { auth } from "$lib/session.svelte";
  import { FIELD_TYPES, SIZED, typeSpec, type TypeId } from "./types";

  let { open = $bindable(false), onDone }: { open?: boolean; onDone: (name: string) => void } =
    $props();

  interface Draft {
    id: number;
    name: string;
    type: TypeId;
    size: string;
    primary: boolean;
    required: boolean;
    auto: boolean;
  }

  let nextId = 1;
  const blank = (overrides: Partial<Draft> = {}): Draft => ({
    id: nextId++,
    name: "",
    type: "string",
    size: "",
    primary: false,
    required: false,
    auto: false,
    ...overrides,
  });

  let name = $state("");
  let schema = $state("public");
  let flexible = $state(false);
  let fields = $state<Draft[]>([]);

  const schemas = $derived(
    (auth.catalog?.schemas.length ? auth.catalog.schemas : ["public"]).map((value) => ({
      value,
      label: value,
    })),
  );

  $effect(() => {
    if (!open) return;
    name = "";
    schema = "public";
    flexible = false;
    fields = [
      blank({ name: "id", type: "u64", primary: true, required: true, auto: true }),
      blank({ name: "name" }),
    ];
  });

  function compile(): string {
    if (!/^[A-Za-z_][\w]*$/.test(name.trim()))
      throw new Error("Give the collection a name (letters, digits, underscores).");
    const used = fields.filter((field) => field.name.trim());
    if (!used.length) throw new Error("Add at least one field.");
    if (!used.some((field) => field.primary)) throw new Error("Mark one field as the primary key.");
    const seen: string[] = [];
    const lines = used.map((field) => {
      const fieldName = field.name.trim();
      if (seen.includes(fieldName)) throw new Error(`The field “${fieldName}” appears twice.`);
      seen.push(fieldName);
      let line = `  ${ident(fieldName)}: ${typeSpec(field.type, field.size)}`;
      if (field.primary) line += " primary";
      if (field.auto && (field.type === "u64" || field.type === "i64")) line += " auto_increment";
      if (field.required && !field.primary) line += " not_null";
      return line;
    });
    if (flexible) lines.push("  schemaless");
    return `create collection ${target(schema, name.trim())} {\n${lines.join(",\n")}\n}`;
  }
</script>

<StatementDialog
  bind:open
  title="New collection"
  description="Define the fields. You can add, rename, and drop fields later."
  submitLabel="Create collection"
  success="Collection created"
  {compile}
  wide
  onDone={() => onDone(schema === "public" ? name.trim() : `${schema}.${name.trim()}`)}
>
  <div class="grid grid-cols-[1fr_10rem] gap-3">
    <Field id="cc-name" label="Name">
      <Input
        id="cc-name"
        bind:value={name}
        placeholder="orders"
        autocomplete="off"
        spellcheck={false}
      />
    </Field>
    <Field id="cc-schema" label="Schema">
      <Choice id="cc-schema" bind:value={schema} options={schemas} />
    </Field>
  </div>

  <div class="grid gap-2">
    <p class="text-sm font-medium">Fields</p>
    <div class="overflow-hidden rounded-md border">
      <div
        class="grid grid-cols-[1fr_9rem_6rem_4.5rem_4.5rem_2rem] items-center gap-2 border-b bg-muted/60 px-2.5 py-1.5 text-xs font-medium text-muted-foreground"
      >
        <span>Name</span><span>Type</span><span>Size</span><span class="text-center">Key</span><span
          class="text-center"
        >
          Required
        </span><span></span>
      </div>
      {#each fields as field, index (field.id)}
        <div
          class="grid grid-cols-[1fr_9rem_6rem_4.5rem_4.5rem_2rem] items-center gap-2 border-b px-2.5 py-1.5 last:border-b-0"
        >
          <Input
            bind:value={field.name}
            placeholder="field_name"
            class="h-8"
            aria-label={`Field ${index + 1} name`}
            spellcheck={false}
          />
          <Choice
            bind:value={field.type}
            options={FIELD_TYPES}
            class="h-8"
            label={`Field ${index + 1} type`}
          />
          {#if SIZED[field.type]}
            <Input
              bind:value={field.size}
              placeholder={SIZED[field.type]?.fallback}
              class="h-8"
              aria-label={SIZED[field.type]?.label}
            />
          {:else}
            <span class="text-center text-xs text-subtle">—</span>
          {/if}
          <span class="flex justify-center">
            <Checkbox
              checked={field.primary}
              onCheckedChange={(checked) => {
                for (const other of fields) other.primary = false;
                field.primary = Boolean(checked);
              }}
              aria-label={`Field ${index + 1} is the primary key`}
            />
          </span>
          <span class="flex justify-center">
            <Checkbox
              bind:checked={field.required}
              disabled={field.primary}
              aria-label={`Field ${index + 1} is required`}
            />
          </span>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            class="size-8 text-muted-foreground"
            aria-label={`Remove field ${index + 1}`}
            onclick={() => fields.splice(index, 1)}
            disabled={fields.length === 1}
          >
            <Trash2 />
          </Button>
        </div>
      {/each}
    </div>
    <Button
      type="button"
      variant="ghost"
      size="sm"
      class="w-fit"
      onclick={() => fields.push(blank())}
    >
      <Plus />Add field
    </Button>
  </div>

  <div class="flex items-start gap-3 rounded-md border px-3 py-2.5">
    <Switch id="cc-flexible" bind:checked={flexible} />
    <div>
      <Label for="cc-flexible">Flexible schema</Label>
      <p class="mt-0.5 text-xs text-muted-foreground">
        Accept fields beyond the ones defined here, like a document store.
      </p>
    </div>
  </div>
</StatementDialog>
