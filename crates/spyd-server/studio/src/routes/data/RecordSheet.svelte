<script lang="ts">
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import KeyRound from "@lucide/svelte/icons/key-round";
  import Lock from "@lucide/svelte/icons/lock";
  import { toast } from "svelte-sonner";
  import * as Sheet from "$lib/components/ui/sheet";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Label } from "$lib/components/ui/label";
  import { Textarea } from "$lib/components/ui/textarea";
  import { Switch } from "$lib/components/ui/switch";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import { runQuery, type Collection, type Field } from "$lib/api";
  import { formatType } from "$lib/format";
  import { ident, isNumericType, literal, rowPredicate, target, unwrap } from "$lib/spydql";

  type Mode = "view" | "edit" | "insert";

  let {
    open = $bindable(false),
    mode = $bindable("view"),
    collection,
    row,
    readonly = false,
    onSaved,
  }: {
    open?: boolean;
    mode?: Mode;
    collection: Collection;
    row: Record<string, unknown> | null;
    readonly?: boolean;
    onSaved: () => void;
  } = $props();

  interface Draft {
    text: string;
    bool: boolean;
    isNull: boolean;
  }

  let drafts = $state<Record<string, Draft>>({});
  let extras = $state("");
  let busy = $state(false);
  let error = $state("");

  const kindOf = (field: Field): "bool" | "number" | "json" | "text" => {
    const type = formatType(field.data_type);
    if (type === "bool") return "bool";
    if (isNumericType(type)) return "number";
    if (type === "json" || type.startsWith("vector") || type === "hstore") return "json";
    return "text";
  };

  function toText(value: unknown): string {
    const plain = unwrap(value);
    if (plain === null || plain === undefined) return "";
    if (typeof plain === "object") return JSON.stringify(plain, null, 2);
    return String(plain);
  }

  $effect(() => {
    if (!open) return;
    error = "";
    const next: Record<string, Draft> = {};
    for (const field of collection.fields) {
      const value = mode === "insert" ? null : row?.[field.name];
      next[field.name] = {
        text: toText(value),
        bool: unwrap(value) === true,
        isNull: mode !== "insert" && (value === null || value === undefined) && field.nullable,
      };
    }
    drafts = next;
    const known = new Set(collection.fields.map((field) => field.name));
    const rest = Object.fromEntries(
      Object.entries(row ?? {}).filter(([key]) => !known.has(key) && key !== "__doc"),
    );
    extras = mode !== "insert" && Object.keys(rest).length ? JSON.stringify(rest, null, 2) : "";
  });

  function parse(field: Field, draft: Draft): unknown {
    if (draft.isNull) return null;
    const kind = kindOf(field);
    if (kind === "bool") return draft.bool;
    if (kind === "number") {
      const value = Number(draft.text.trim());
      if (!Number.isFinite(value)) throw new Error(`${field.name} must be a number.`);
      return value;
    }
    if (kind === "json") {
      try {
        return JSON.parse(draft.text);
      } catch {
        throw new Error(`${field.name} must be valid JSON.`);
      }
    }
    return draft.text;
  }

  const statement = $derived.by(() => {
    try {
      return { text: compile(), problem: "" };
    } catch (cause) {
      return { text: "", problem: cause instanceof Error ? cause.message : String(cause) };
    }
  });

  function compile(): string {
    const into = target(collection.schema, collection.name);
    const record: string[] = [];
    const changes: string[] = [];
    for (const field of collection.fields) {
      const draft = drafts[field.name];
      if (!draft) continue;
      const blank = !draft.isNull && kindOf(field) !== "bool" && draft.text.trim() === "";
      if (mode === "insert" && blank && (field.auto_increment || field.default !== null)) continue;
      if (blank && !field.nullable && kindOf(field) !== "text") {
        throw new Error(`${field.name} is required.`);
      }
      const value = parse(field, draft);
      record.push(`${ident(field.name)}: ${literal(value)}`);
      const before = unwrap(row?.[field.name]);
      if (mode === "edit" && JSON.stringify(value) !== JSON.stringify(before ?? null)) {
        changes.push(`${ident(field.name)}: ${literal(value)}`);
      }
    }
    if (collection.schemaless && extras.trim()) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(extras);
      } catch {
        throw new Error("Additional fields must be valid JSON.");
      }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new Error("Additional fields must be a JSON object.");
      }
      for (const [key, value] of Object.entries(parsed)) {
        record.push(`${ident(key)}: ${literal(value)}`);
        changes.push(`${ident(key)}: ${literal(value)}`);
      }
    }
    if (mode === "insert") return `${into} | insert [{ ${record.join(", ")} }]`;
    const where = row ? rowPredicate(collection, row) : null;
    if (!where) throw new Error("This record has no key to identify it.");
    if (!changes.length) return "";
    return `${into} | where ${where} | set { ${changes.join(", ")} }`;
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (statement.problem) {
      error = statement.problem;
      return;
    }
    if (!statement.text) {
      open = false;
      return;
    }
    busy = true;
    error = "";
    try {
      await runQuery(statement.text);
      toast.success(mode === "insert" ? "Record added" : "Record updated");
      open = false;
      onSaved();
    } catch (cause) {
      error = cause instanceof Error ? cause.message : "Saving failed.";
    } finally {
      busy = false;
    }
  }

  const title = $derived(
    mode === "insert" ? "New record" : mode === "edit" ? "Edit record" : "Record",
  );
</script>

<Sheet.Root bind:open>
  <Sheet.Content class="flex w-full flex-col gap-0 p-0 sm:max-w-xl">
    <Sheet.Header class="border-b px-5 py-4">
      <Sheet.Title>{title}</Sheet.Title>
      <Sheet.Description>{collection.name}</Sheet.Description>
    </Sheet.Header>

    <form id="record-form" class="flex-1 overflow-y-auto px-5 py-4" onsubmit={save}>
      {#if mode === "view"}
        <dl class="divide-y">
          {#each collection.fields as field (field.name)}
            <div class="grid grid-cols-[minmax(0,10rem)_1fr] gap-4 py-2.5">
              <dt class="flex items-center gap-1.5 text-[0.8125rem] text-muted-foreground">
                <span class="truncate">{field.name}</span>
                {#if field.primary_key}<KeyRound
                    class="size-3.5 shrink-0 text-warning"
                    aria-label="Primary key"
                  />{/if}
              </dt>
              <dd class="min-w-0 text-[0.8125rem] break-words">
                {#if row?.[field.name] === null || row?.[field.name] === undefined}
                  <span class="text-subtle">—</span>
                {:else if kindOf(field) === "json"}
                  <pre
                    class="overflow-auto rounded-md bg-recessed px-2 py-1.5 font-mono text-xs">{toText(
                      row[field.name],
                    )}</pre>
                {:else}
                  {toText(row[field.name])}
                {/if}
              </dd>
            </div>
          {/each}
          {#if extras}
            <div class="py-2.5">
              <dt class="mb-1.5 text-[0.8125rem] text-muted-foreground">Additional fields</dt>
              <dd>
                <pre
                  class="overflow-auto rounded-md bg-recessed px-2 py-1.5 font-mono text-xs">{extras}</pre>
              </dd>
            </div>
          {/if}
        </dl>
      {:else}
        <div class="flex flex-col gap-4">
          {#each collection.fields as field (field.name)}
            {@const draft = drafts[field.name]}
            {#if draft}
              <div class="grid gap-1.5">
                <div class="flex items-center gap-2">
                  <Label for={`f-${field.name}`} class="flex items-center gap-1.5">
                    {field.name}
                    {#if field.primary_key}<KeyRound
                        class="size-3.5 text-warning"
                        aria-label="Primary key"
                      />{/if}
                    {#if field.encrypted}<Lock
                        class="size-3.5 text-muted-foreground"
                        aria-label="Encrypted"
                      />{/if}
                  </Label>
                  <span class="font-mono text-xs text-muted-foreground">
                    {formatType(field.data_type)}
                  </span>
                  {#if field.nullable}
                    <label class="ms-auto flex items-center gap-1.5 text-xs text-muted-foreground">
                      <Checkbox
                        bind:checked={draft.isNull}
                        aria-label={`Set ${field.name} to null`}
                      />Null
                    </label>
                  {/if}
                </div>
                {#if kindOf(field) === "bool"}
                  <Switch
                    id={`f-${field.name}`}
                    bind:checked={draft.bool}
                    disabled={draft.isNull}
                  />
                {:else if kindOf(field) === "json"}
                  <Textarea
                    id={`f-${field.name}`}
                    bind:value={draft.text}
                    rows={4}
                    class="font-mono text-xs"
                    disabled={draft.isNull}
                    spellcheck={false}
                  />
                {:else}
                  <Input
                    id={`f-${field.name}`}
                    bind:value={draft.text}
                    inputmode={kindOf(field) === "number" ? "decimal" : "text"}
                    disabled={draft.isNull || (mode === "edit" && field.primary_key)}
                    placeholder={field.auto_increment
                      ? "Assigned automatically"
                      : field.default !== null
                        ? `Default: ${field.default}`
                        : ""}
                  />
                {/if}
              </div>
            {/if}
          {/each}
          {#if collection.schemaless}
            <div class="grid gap-1.5">
              <Label for="f-extras">Additional fields</Label>
              <Textarea
                id="f-extras"
                bind:value={extras}
                rows={4}
                class="font-mono text-xs"
                spellcheck={false}
                placeholder={'{"category": "research"}'}
              />
              <p class="text-xs text-muted-foreground">
                A JSON object. This collection accepts fields beyond its schema.
              </p>
            </div>
          {/if}
          {#if statement.text}
            <div class="grid gap-1.5">
              <p class="text-xs font-medium text-muted-foreground">Statement</p>
              <pre
                class="overflow-auto rounded-md border bg-recessed px-3 py-2 font-mono text-xs whitespace-pre-wrap">{statement.text}</pre>
            </div>
          {/if}
        </div>
      {/if}
    </form>

    {#if error}
      <p
        class="mx-5 mb-3 rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive"
        role="alert"
      >
        {error}
      </p>
    {/if}
    <Sheet.Footer class="flex-row justify-end gap-2 border-t px-5 py-3">
      {#if mode === "view"}
        <Sheet.Close>
          {#snippet child({ props })}<Button {...props} variant="outline">Close</Button>{/snippet}
        </Sheet.Close>
        {#if !readonly}<Button onclick={() => (mode = "edit")}>Edit</Button>{/if}
      {:else}
        <Sheet.Close>
          {#snippet child({ props })}<Button {...props} variant="outline" disabled={busy}>
              Cancel
            </Button>{/snippet}
        </Sheet.Close>
        <Button type="submit" form="record-form" disabled={busy}>
          {#if busy}<LoaderCircle class="animate-spin" />{/if}
          {mode === "insert" ? "Add record" : "Save changes"}
        </Button>
      {/if}
    </Sheet.Footer>
  </Sheet.Content>
</Sheet.Root>
