<script lang="ts">
  import Plus from "@lucide/svelte/icons/plus";
  import Ellipsis from "@lucide/svelte/icons/ellipsis";
  import Database from "@lucide/svelte/icons/database";
  import Eye from "@lucide/svelte/icons/eye";
  import Table2 from "@lucide/svelte/icons/table-2";
  import Copy from "@lucide/svelte/icons/copy";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import Pencil from "@lucide/svelte/icons/pencil";
  import KeyRound from "@lucide/svelte/icons/key-round";
  import Lock from "@lucide/svelte/icons/lock";
  import Link2 from "@lucide/svelte/icons/link-2";
  import ListTree from "@lucide/svelte/icons/list-tree";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Badge } from "$lib/components/ui/badge";
  import { Input } from "$lib/components/ui/input";
  import { Textarea } from "$lib/components/ui/textarea";
  import { Switch } from "$lib/components/ui/switch";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import { Label } from "$lib/components/ui/label";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import StatementDialog from "$lib/components/common/StatementDialog.svelte";
  import CollectionList from "$lib/components/common/CollectionList.svelte";
  import Choice from "$lib/components/common/Choice.svelte";
  import Field from "$lib/components/common/Field.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import CreateCollectionDialog from "./CreateCollectionDialog.svelte";
  import { FIELD_TYPES, INDEX_KINDS, SIZED, typeSpec, type TypeId } from "./types";
  import type { Collection } from "$lib/api";
  import { formatType } from "$lib/format";
  import { ident, target } from "$lib/spydql";
  import { auth } from "$lib/session.svelte";
  import { router } from "$lib/router.svelte";
  import { firstUserSource, sourcesOf } from "$lib/sources";

  const sources = $derived(sourcesOf(auth.catalog));
  const selected = $derived(sources.find((source) => source.key === router.rest[0]) ?? null);
  const collection = $derived(selected?.collection ?? null);
  let tab = $state("fields");

  $effect(() => {
    // Only while this screen owns the route, so leaving it is never undone.
    const first = firstUserSource(sources);
    if (router.id === "schema" && !router.rest[0] && first) router.replace("schema", first.key);
  });

  // ---- Definition ---------------------------------------------------------

  function definition(source: Collection): string {
    const lines = source.fields.map((field) => {
      let line = `  ${ident(field.name)}: ${formatType(field.data_type)}`;
      if (field.primary_key) line += " primary";
      if (!field.nullable && !field.primary_key) line += " not_null";
      if (field.auto_increment) line += " auto_increment";
      if (field.encrypted) line += " encrypted";
      if (field.default !== null) line += ` default (${field.default})`;
      return line;
    });
    if (source.schemaless) lines.push("  schemaless");
    const columnar = source.fields
      .filter((field) => field.layout === "column")
      .map((field) => ident(field.name));
    if (columnar.length) lines.push(`  store column for (${columnar.join(", ")})`);
    for (const index of source.indexes) {
      lines.push(
        `  ${index.unique ? "unique " : ""}index ${ident(index.name)} on (${index.fields.map(ident).join(", ")}) using ${index.kind}`,
      );
    }
    return `create collection ${target(source.schema, source.name)} {\n${lines.join(",\n")}\n}`;
  }

  async function copy(text: string, what: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      toast.success(`${what} copied`);
    } catch {
      toast.error("The browser blocked clipboard access.");
    }
  }

  // ---- Grids ----------------------------------------------------------------

  const fieldColumns: GridColumn[] = [
    { id: "name", label: "Name", width: 200 },
    { id: "type", label: "Type", width: 150 },
    { id: "required", label: "Required", width: 110 },
    { id: "default", label: "Default", width: 160 },
    { id: "storage", label: "Storage", width: 110 },
    { id: "traits", label: "Traits", width: 220, sortable: false },
  ];

  const fieldRows = $derived<GridRow[]>(
    (collection?.fields ?? []).map((field) => ({
      name: field.name,
      type: formatType(field.data_type),
      required: field.nullable ? "No" : "Yes",
      default: field.default,
      storage: field.layout === "column" ? "Columnar" : "Row",
      traits: [
        field.primary_key && "Primary key",
        field.auto_increment && "Auto-increment",
        field.encrypted && "Encrypted",
      ]
        .filter(Boolean)
        .join(" · "),
      primary: field.primary_key,
      encrypted: field.encrypted,
    })),
  );

  const indexColumns: GridColumn[] = [
    { id: "name", label: "Name", width: 200 },
    { id: "fields", label: "Fields", width: 220 },
    { id: "kind", label: "Kind", width: 140 },
    { id: "unique", label: "Unique", width: 100 },
    { id: "state", label: "State", width: 120 },
  ];

  const indexRows = $derived<GridRow[]>(
    (collection?.indexes ?? []).map((index) => ({
      name: index.name,
      fields: index.fields.join(", "),
      kind: INDEX_KINDS.find((kind) => kind.value === index.kind)?.label ?? index.kind,
      unique: index.unique ? "Yes" : "No",
      state: index.building ? "Building" : "Ready",
    })),
  );

  // ---- Statement dialogs ---------------------------------------------------

  type Mode =
    | "add_field"
    | "rename_field"
    | "drop_field"
    | "create_index"
    | "drop_index"
    | "drop_collection"
    | "create_view"
    | "drop_view";

  let mode = $state<Mode>("add_field");
  let dialogOpen = $state(false);
  let createOpen = $state(false);

  // Form state, reset by `open()`.
  let fieldName = $state("");
  let fieldType = $state<TypeId>("string");
  let fieldSize = $state("");
  let fieldRequired = $state(false);
  let renameTo = $state("");
  let indexName = $state("");
  let indexFields = $state<string[]>([]);
  let indexKind = $state("btree");
  let indexUnique = $state(false);
  let viewName = $state("");
  let viewQuery = $state("");
  let viewMaterialized = $state(false);
  let targetName = $state("");

  function open(next: Mode, subject = ""): void {
    mode = next;
    targetName = subject;
    fieldName = "";
    fieldType = "string";
    fieldSize = "";
    fieldRequired = false;
    renameTo = subject;
    indexName = "";
    indexFields = [];
    indexKind = "btree";
    indexUnique = false;
    viewName = "";
    viewQuery = collection ? `${target(collection.schema, collection.name)} | where ` : "";
    viewMaterialized = false;
    dialogOpen = true;
  }

  const meta = $derived.by(() => {
    switch (mode) {
      case "add_field":
        return {
          title: "Add field",
          submit: "Add field",
          success: "Field added",
          destructive: false,
        };
      case "rename_field":
        return {
          title: `Rename ${targetName}`,
          submit: "Rename",
          success: "Field renamed",
          destructive: false,
        };
      case "drop_field":
        return {
          title: `Drop ${targetName}?`,
          submit: "Drop field",
          success: "Field dropped",
          destructive: true,
        };
      case "create_index":
        return {
          title: "Create index",
          submit: "Create index",
          success: "Index created",
          destructive: false,
        };
      case "drop_index":
        return {
          title: `Drop index ${targetName}?`,
          submit: "Drop index",
          success: "Index dropped",
          destructive: true,
        };
      case "drop_collection":
        return {
          title: `Drop ${selected?.key}?`,
          submit: "Drop collection",
          success: "Collection dropped",
          destructive: true,
        };
      case "create_view":
        return {
          title: "New view",
          submit: "Create view",
          success: "View created",
          destructive: false,
        };
      case "drop_view":
        return {
          title: `Drop view ${selected?.key}?`,
          submit: "Drop view",
          success: "View dropped",
          destructive: true,
        };
    }
  });

  function compile(): string {
    const on = collection ? target(collection.schema, collection.name) : "";
    switch (mode) {
      case "add_field": {
        if (!/^[A-Za-z_]\w*$/.test(fieldName.trim()))
          throw new Error("Name the field (letters, digits, underscores).");
        return `alter collection ${on} { add ${ident(fieldName.trim())}: ${typeSpec(fieldType, fieldSize)}${fieldRequired ? " not_null" : ""} }`;
      }
      case "rename_field":
        if (!renameTo.trim() || renameTo.trim() === targetName)
          throw new Error("Enter a new name.");
        return `alter collection ${on} { rename ${ident(targetName)} to ${ident(renameTo.trim())} }`;
      case "drop_field":
        return `alter collection ${on} { drop ${ident(targetName)} }`;
      case "create_index":
        if (!/^[A-Za-z_]\w*$/.test(indexName.trim())) throw new Error("Name the index.");
        if (!indexFields.length) throw new Error("Choose at least one field.");
        return `create ${indexUnique ? "unique " : ""}index ${ident(indexName.trim())} on ${on} (${indexFields.map(ident).join(", ")}) using ${indexKind}`;
      case "drop_index":
        return `drop index ${ident(targetName)} on ${on}`;
      case "drop_collection":
        return `drop collection ${on}`;
      case "create_view":
        if (!/^[A-Za-z_]\w*$/.test(viewName.trim())) throw new Error("Name the view.");
        if (!viewQuery.trim()) throw new Error("Write the query the view returns.");
        return `create ${viewMaterialized ? "materialized " : ""}view ${ident(viewName.trim())} as ${viewQuery.trim()}`;
      case "drop_view": {
        const view = selected?.view;
        if (!view) throw new Error("No view selected.");
        return `drop ${view.materialized ? "materialized " : ""}view ${target(view.schema, view.name)}`;
      }
    }
  }

  async function afterChange(): Promise<void> {
    await auth.refreshCatalog();
    if (mode === "drop_collection" || mode === "drop_view") router.go("schema");
    if (mode === "create_view") router.go("schema", viewName.trim());
  }

  function toggleIndexField(name: string): void {
    indexFields = indexFields.includes(name)
      ? indexFields.filter((entry) => entry !== name)
      : [...indexFields, name];
    if (!indexName && collection) indexName = `idx_${collection.name}_${name}`;
  }
</script>

<div class="flex min-h-0 flex-1">
  <CollectionList
    {sources}
    selected={selected?.key ?? null}
    onSelect={(key) => router.go("schema", key)}
  >
    {#snippet actions()}
      <div class="grid grid-cols-2 gap-1.5">
        <Button size="sm" class="h-8" onclick={() => (createOpen = true)}>
          <Plus />Collection
        </Button>
        <Button size="sm" variant="outline" class="h-8" onclick={() => open("create_view")}>
          <Plus />View
        </Button>
      </div>
    {/snippet}
  </CollectionList>

  <section class="flex min-w-0 flex-1 flex-col gap-4 overflow-y-auto p-5">
    {#if !auth.catalog}
      <p class="p-10 text-center text-sm text-muted-foreground">Loading…</p>
    {:else if !sources.length}
      <div class="grid flex-1 place-items-center">
        <EmptyState
          icon={Database}
          title="No collections yet"
          description="Design your first collection field by field."
        >
          <Button onclick={() => (createOpen = true)}><Plus />New collection</Button>
        </EmptyState>
      </div>
    {:else if selected?.view}
      {@const view = selected.view}
      <PageHeader
        title={selected.key}
        description="A saved query you can read like a collection."
        icon={Eye}
        tone="violet"
      >
        {#snippet meta()}
          <Badge variant="secondary" class="font-normal">
            {view.materialized ? "Materialized" : "Live"}
          </Badge>
        {/snippet}
        {#snippet actions()}
          <Button
            variant="outline"
            size="sm"
            class="h-8"
            onclick={() => router.go("data", selected.key)}
          >
            <Table2 />Browse rows
          </Button>
          <Button
            variant="outline"
            size="sm"
            class="h-8 text-destructive hover:text-destructive"
            onclick={() => open("drop_view")}
          >
            <Trash2 />Drop view
          </Button>
        {/snippet}
      </PageHeader>
      <div class="rounded-lg border bg-card shadow-panel">
        <div class="flex items-center justify-between border-b px-4 py-2.5">
          <p class="text-sm font-medium">Query</p>
          <Button variant="ghost" size="sm" class="h-7" onclick={() => copy(view.source, "Query")}>
            <Copy />Copy
          </Button>
        </div>
        <pre
          class="overflow-auto p-4 font-mono text-xs leading-relaxed whitespace-pre-wrap">{view.source}</pre>
      </div>
      {#if view.materialized}
        <p class="text-xs text-muted-foreground">
          Materialized views store their result and refresh on the server's schedule.
        </p>
      {/if}
    {:else if collection && selected}
      <PageHeader title={selected.key} icon={Database} tone="violet">
        {#snippet meta()}
          <Badge variant="secondary" class="tabular font-normal">
            {collection.fields.length} fields
          </Badge>
          <Badge variant="secondary" class="tabular font-normal">
            {collection.indexes.length} indexes
          </Badge>
          {#if collection.schemaless}<Badge variant="outline" class="font-normal">
              Flexible schema
            </Badge>{/if}
        {/snippet}
        {#snippet actions()}
          <Button
            variant="outline"
            size="sm"
            class="h-8"
            onclick={() => router.go("data", selected.key)}
          >
            <Table2 />Browse records
          </Button>
          <DropdownMenu.Root>
            <DropdownMenu.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  variant="outline"
                  size="icon-sm"
                  class="size-8"
                  aria-label="More actions"
                >
                  <Ellipsis />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="end" class="w-52">
              <DropdownMenu.Item onSelect={() => copy(definition(collection), "Definition")}>
                <Copy />Copy definition
              </DropdownMenu.Item>
              <DropdownMenu.Separator />
              <DropdownMenu.Item variant="destructive" onSelect={() => open("drop_collection")}>
                <Trash2 />Drop collection…
              </DropdownMenu.Item>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
        {/snippet}
      </PageHeader>

      <Tabs.Root bind:value={tab} class="flex min-h-0 flex-1 flex-col gap-3">
        <Tabs.List class="h-9 w-fit">
          <Tabs.Trigger value="fields">Fields</Tabs.Trigger>
          <Tabs.Trigger value="indexes">Indexes</Tabs.Trigger>
          <Tabs.Trigger value="relations">Relations</Tabs.Trigger>
          <Tabs.Trigger value="definition">Definition</Tabs.Trigger>
        </Tabs.List>

        <Tabs.Content value="fields" class="flex min-h-80 flex-1 flex-col">
          <LocalGrid
            label={`Fields of ${selected.key}`}
            columns={fieldColumns}
            rows={fieldRows}
            rowKey={(row) => String(row["name"])}
            pageSize={50}
          >
            {#snippet toolbar()}
              <Button size="sm" class="h-7" onclick={() => open("add_field")}>
                <Plus />Add field
              </Button>
            {/snippet}
            {#snippet rowActions(row)}
              <DropdownMenu.Root>
                <DropdownMenu.Trigger>
                  {#snippet child({ props })}
                    <Button
                      {...props}
                      variant="ghost"
                      size="icon-sm"
                      class="size-7 opacity-0 group-hover/row:opacity-100 focus-visible:opacity-100 data-[state=open]:opacity-100"
                      aria-label={`Actions for ${row["name"]}`}
                    >
                      <Ellipsis />
                    </Button>
                  {/snippet}
                </DropdownMenu.Trigger>
                <DropdownMenu.Content align="end" class="w-40">
                  <DropdownMenu.Item onSelect={() => open("rename_field", String(row["name"]))}>
                    <Pencil />Rename
                  </DropdownMenu.Item>
                  <DropdownMenu.Separator />
                  <DropdownMenu.Item
                    variant="destructive"
                    disabled={Boolean(row["primary"])}
                    onSelect={() => open("drop_field", String(row["name"]))}
                  >
                    <Trash2 />Drop
                  </DropdownMenu.Item>
                </DropdownMenu.Content>
              </DropdownMenu.Root>
            {/snippet}
          </LocalGrid>
          <p class="mt-2 flex items-center gap-3 text-xs text-muted-foreground">
            <span class="inline-flex items-center gap-1">
              <KeyRound class="size-3.5 text-tone-sand" />The primary key cannot be dropped.
            </span>
            {#if collection.fields.some((field) => field.encrypted)}
              <span class="inline-flex items-center gap-1">
                <Lock class="size-3.5" />Encrypted fields are stored encrypted at rest.
              </span>
            {/if}
          </p>
        </Tabs.Content>

        <Tabs.Content value="indexes" class="flex min-h-80 flex-1 flex-col">
          <LocalGrid
            label={`Indexes of ${selected.key}`}
            columns={indexColumns}
            rows={indexRows}
            rowKey={(row) => String(row["name"])}
          >
            {#snippet toolbar()}
              <Button size="sm" class="h-7" onclick={() => open("create_index")}>
                <Plus />Create index
              </Button>
            {/snippet}
            {#snippet rowActions(row)}
              <Button
                variant="ghost"
                size="icon-sm"
                class="size-7 text-muted-foreground opacity-0 group-hover/row:opacity-100 hover:text-destructive focus-visible:opacity-100"
                aria-label={`Drop index ${row["name"]}`}
                onclick={() => open("drop_index", String(row["name"]))}
              >
                <Trash2 />
              </Button>
            {/snippet}
            {#snippet empty()}
              <EmptyState
                icon={ListTree}
                title="No indexes"
                description="Indexes speed up filters, sorting, and search on the fields you query most."
              >
                <Button size="sm" onclick={() => open("create_index")}><Plus />Create index</Button>
              </EmptyState>
            {/snippet}
          </LocalGrid>
        </Tabs.Content>

        <Tabs.Content value="relations">
          {#if collection.foreign_keys.length}
            <ul class="divide-y rounded-lg border bg-card shadow-panel">
              {#each collection.foreign_keys as key (key.name)}
                <li class="flex items-center gap-3 px-4 py-3 text-[0.8125rem]">
                  <Link2 class="size-4 text-tone-violet" />
                  <span class="font-medium">{key.name}</span>
                  <span class="font-mono text-xs text-muted-foreground">
                    ({key.fields.join(", ")}) → {key.parent} ({key.parent_fields.join(", ")})
                  </span>
                  <button
                    type="button"
                    class="ms-auto text-xs font-medium text-primary hover:underline"
                    onclick={() => router.go("schema", key.parent)}
                  >
                    Open {key.parent}
                  </button>
                </li>
              {/each}
            </ul>
          {:else}
            <div class="rounded-lg border border-dashed py-12">
              <EmptyState
                icon={Link2}
                title="No relations"
                description="This collection does not reference other collections."
              />
            </div>
          {/if}
        </Tabs.Content>

        <Tabs.Content value="definition">
          <div class="rounded-lg border bg-card shadow-panel">
            <div class="flex items-center justify-between border-b px-4 py-2.5">
              <p class="text-sm font-medium">SpydQL definition</p>
              <Button
                variant="ghost"
                size="sm"
                class="h-7"
                onclick={() => copy(definition(collection), "Definition")}
              >
                <Copy />Copy
              </Button>
            </div>
            <pre class="overflow-auto p-4 font-mono text-xs leading-relaxed">{definition(
                collection,
              )}</pre>
          </div>
        </Tabs.Content>
      </Tabs.Root>
    {/if}
  </section>
</div>

<CreateCollectionDialog
  bind:open={createOpen}
  onDone={async (name) => {
    await auth.refreshCatalog();
    router.go("schema", name);
  }}
/>

<StatementDialog
  bind:open={dialogOpen}
  title={meta.title}
  submitLabel={meta.submit}
  success={meta.success}
  destructive={meta.destructive}
  {compile}
  onDone={afterChange}
  wide={mode === "create_view"}
>
  {#if mode === "add_field"}
    <div class="grid grid-cols-[1fr_11rem] gap-3">
      <Field id="af-name" label="Name">
        <Input
          id="af-name"
          bind:value={fieldName}
          placeholder="email"
          spellcheck={false}
          autocomplete="off"
        />
      </Field>
      <Field id="af-type" label="Type">
        <Choice id="af-type" bind:value={fieldType} options={FIELD_TYPES} />
      </Field>
    </div>
    {#if SIZED[fieldType]}
      <Field id="af-size" label={SIZED[fieldType]?.label ?? "Size"}>
        <Input id="af-size" bind:value={fieldSize} placeholder={SIZED[fieldType]?.fallback} />
      </Field>
    {/if}
    <label class="flex items-center gap-2 text-sm">
      <Checkbox bind:checked={fieldRequired} />Required (cannot be empty)
    </label>
  {:else if mode === "rename_field"}
    <Field id="rf-name" label="New name">
      <Input id="rf-name" bind:value={renameTo} spellcheck={false} autocomplete="off" />
    </Field>
  {:else if mode === "drop_field"}
    <p class="text-sm text-muted-foreground">
      The field and its values are removed from every record. This cannot be undone.
    </p>
  {:else if mode === "create_index"}
    <div class="grid grid-cols-[1fr_12rem] gap-3">
      <Field id="ci-name" label="Name">
        <Input
          id="ci-name"
          bind:value={indexName}
          placeholder="idx_orders_customer"
          spellcheck={false}
          autocomplete="off"
        />
      </Field>
      <Field id="ci-kind" label="Kind">
        <Choice id="ci-kind" bind:value={indexKind} options={INDEX_KINDS} />
      </Field>
    </div>
    <div class="grid gap-1.5">
      <p class="text-sm font-medium">
        Fields <span class="font-normal text-muted-foreground">in order</span>
      </p>
      <div class="flex flex-wrap gap-1.5">
        {#each collection?.fields ?? [] as field (field.name)}
          {@const position = indexFields.indexOf(field.name)}
          <button
            type="button"
            class="inline-flex h-7 items-center gap-1.5 rounded-md border px-2 text-xs font-medium transition-colors {position >=
            0
              ? 'border-primary/40 bg-accent text-accent-foreground'
              : 'hover:bg-muted'}"
            aria-pressed={position >= 0}
            onclick={() => toggleIndexField(field.name)}
          >
            {#if position >= 0}<span
                class="tabular grid size-4 place-items-center rounded-full bg-primary text-2xs text-primary-foreground"
              >
                {position + 1}
              </span>{/if}
            {field.name}
          </button>
        {/each}
      </div>
    </div>
    <label class="flex items-center gap-2 text-sm">
      <Checkbox bind:checked={indexUnique} />Unique (no two records share these values)
    </label>
  {:else if mode === "drop_index"}
    <p class="text-sm text-muted-foreground">
      Queries that used this index fall back to scanning. You can recreate it later.
    </p>
  {:else if mode === "drop_collection"}
    <p class="text-sm text-muted-foreground">
      The collection, all its records, and its indexes are deleted. This cannot be undone.
    </p>
  {:else if mode === "create_view"}
    <Field id="cv-name" label="Name">
      <Input
        id="cv-name"
        bind:value={viewName}
        placeholder="active_customers"
        spellcheck={false}
        autocomplete="off"
      />
    </Field>
    <Field id="cv-query" label="Query" hint="Any SpydQL query. The view returns its rows.">
      <Textarea
        id="cv-query"
        bind:value={viewQuery}
        rows={4}
        class="font-mono text-xs"
        spellcheck={false}
      />
    </Field>
    <div class="flex items-start gap-3 rounded-md border px-3 py-2.5">
      <Switch id="cv-mat" bind:checked={viewMaterialized} />
      <div>
        <Label for="cv-mat">Materialized</Label>
        <p class="mt-0.5 text-xs text-muted-foreground">
          Store the result for fast reads. It refreshes on a schedule.
        </p>
      </div>
    </div>
  {:else if mode === "drop_view"}
    <p class="text-sm text-muted-foreground">
      The view definition is removed. The underlying data is not touched.
    </p>
  {/if}
</StatementDialog>
