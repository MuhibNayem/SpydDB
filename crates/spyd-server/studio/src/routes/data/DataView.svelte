<script lang="ts">
  import { untrack } from "svelte";
  import Plus from "@lucide/svelte/icons/plus";
  import Ellipsis from "@lucide/svelte/icons/ellipsis";
  import RefreshCw from "@lucide/svelte/icons/refresh-cw";
  import SquareTerminal from "@lucide/svelte/icons/square-terminal";
  import Database from "@lucide/svelte/icons/database";
  import Download from "@lucide/svelte/icons/download";
  import Eye from "@lucide/svelte/icons/eye";
  import Pencil from "@lucide/svelte/icons/pencil";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import Table2 from "@lucide/svelte/icons/table-2";
  import SearchX from "@lucide/svelte/icons/search-x";
  import Inbox from "@lucide/svelte/icons/inbox";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Badge } from "$lib/components/ui/badge";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import DataGrid from "$lib/components/data-grid/DataGrid.svelte";
  import type {
    Density,
    GridColumn,
    GridFilters,
    GridRow,
    SortSpec,
    DistinctValue,
  } from "$lib/components/data-grid/types";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import ConfirmDialog from "$lib/components/common/ConfirmDialog.svelte";
  import RecordSheet from "./RecordSheet.svelte";
  import { runQuery } from "$lib/api";
  import { formatDuration, formatType } from "$lib/format";
  import { ident, isNumericType, predicate, rowPredicate, target, unwrap } from "$lib/spydql";
  import { auth } from "$lib/session.svelte";
  import { router } from "$lib/router.svelte";
  import { handoff } from "$lib/handoff.svelte";
  import { toCsv, download } from "$lib/csv";
  import { cn } from "$lib/utils";
  import { firstUserSource, sourcesOf } from "$lib/sources";
  import CollectionList from "$lib/components/common/CollectionList.svelte";

  const sources = $derived(sourcesOf(auth.catalog));
  const selected = $derived(sources.find((source) => source.key === router.rest[0]) ?? null);

  // Grid state, reset whenever the selected source changes.
  let rows = $state<GridRow[]>([]);
  let columns = $state<GridColumn[]>([]);
  let total = $state<number | null>(null);
  let loading = $state(false);
  let elapsed = $state<number | null>(null);
  let failure = $state("");
  let page = $state(0);
  let pageSize = $state(25);
  let sort = $state<SortSpec[]>([]);
  let filters = $state<GridFilters>({});
  let where = $state("");
  let density = $state<Density>("normal");
  let reloadTick = $state(0);

  let sheetOpen = $state(false);
  let sheetMode = $state<"view" | "edit" | "insert">("view");
  let sheetRow = $state<Record<string, unknown> | null>(null);
  let confirmOpen = $state(false);
  let pendingDelete = $state<{ statement: string; count: number; after?: () => void } | null>(null);

  $effect(() => {
    // Pick the first source when none is in the address bar. Only while this
    // screen owns the route: navigating away must not be pulled back here.
    const first = firstUserSource(sources);
    if (router.id === "data" && !router.rest[0] && first) router.replace("data", first.key);
  });

  $effect(() => {
    void selected?.key;
    untrack(() => {
      page = 0;
      sort = [];
      filters = {};
      where = "";
      rows = [];
      total = null;
      failure = "";
    });
  });

  const fieldTypes = $derived(
    new Map(
      (selected?.collection?.fields ?? []).map((field) => [
        field.name,
        formatType(field.data_type),
      ]),
    ),
  );

  function isNumericColumn(name: string, dataType: string): boolean {
    return isNumericType(fieldTypes.get(name) ?? formatType(dataType));
  }

  /** The combined filter, optionally leaving one column's filter out. */
  function whereFor(except?: string): string {
    const parts = Object.entries(filters)
      .filter(([id]) => id !== except)
      .map(([id, filter]) => {
        const column = columns.find((entry) => entry.id === id);
        return predicate(id, filter, column?.numeric ?? false);
      })
      .filter((part): part is string => part !== null);
    if (where.trim()) parts.push(`(${where.trim()})`);
    return parts.length ? ` | where ${parts.join(" and ")}` : "";
  }

  const whereClause = $derived(whereFor());

  // Distinct values of a column, counted under every other active filter.
  async function loadValues(column: GridColumn): Promise<DistinctValue[]> {
    if (!selected) return [];
    const field = ident(column.id);
    const result = await runQuery(
      `${target(selected.schema, selected.name)}${whereFor(column.id)} | group by ${field} | agg count() as n | sort n desc | take 500`,
    );
    const valueAt = result.columns.findIndex((entry) => entry.name === column.id);
    const countAt = result.columns.findIndex((entry) => entry.name === "n");
    return result.rows.map((values) => ({
      value: unwrap(values[valueAt < 0 ? 0 : valueAt]) ?? null,
      count: Number(unwrap(values[countAt < 0 ? 1 : countAt]) ?? 0),
    }));
  }

  const baseStatement = $derived(
    selected ? `${target(selected.schema, selected.name)}${whereClause}` : "",
  );

  $effect(() => {
    const source = selected;
    const statement = baseStatement;
    const order = sort;
    const offset = page * pageSize;
    const limit = pageSize;
    void reloadTick;
    if (!source) return;
    const controller = new AbortController();
    const sortClause = order.length
      ? ` | sort ${order.map((entry) => `${ident(entry.id)} ${entry.direction}`).join(", ")}`
      : "";
    loading = true;
    failure = "";
    Promise.all([
      runQuery(`${statement}${sortClause} | skip ${offset} | take ${limit}`, [], {
        signal: controller.signal,
      }),
      runQuery(`${statement} | count`, [], { signal: controller.signal }).catch(() => null),
    ])
      .then(([result, count]) => {
        columns = result.columns.map((column) => ({
          id: column.name,
          label: column.name,
          numeric: isNumericColumn(column.name, column.data_type),
          meta: fieldTypes.get(column.name) ?? formatType(column.data_type),
          key: keyFields.includes(column.name),
        }));
        rows = result.rows.map((values) =>
          Object.fromEntries(
            result.columns.map((column, index) => [column.name, unwrap(values[index])]),
          ),
        );
        const counted = count?.rows[0]?.[0];
        total = counted === undefined ? null : Number(unwrap(counted));
        elapsed = result.elapsed_ms;
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted) return;
        failure = error instanceof Error ? error.message : "Could not load rows.";
        rows = [];
        total = null;
      })
      .finally(() => {
        if (!controller.signal.aborted) loading = false;
      });
    return () => controller.abort();
  });

  function select(key: string): void {
    router.go("data", key);
  }

  function openRecord(row: GridRow, mode: "view" | "edit"): void {
    sheetRow = row;
    sheetMode = selected?.kind === "view" ? "view" : mode;
    sheetOpen = true;
  }

  function newRecord(): void {
    sheetRow = null;
    sheetMode = "insert";
    sheetOpen = true;
  }

  function askDelete(row: GridRow): void {
    const collection = selected?.collection;
    if (!collection || !selected) return;
    const match = rowPredicate(collection, row);
    if (!match) {
      toast.error("This record has no key to identify it.");
      return;
    }
    pendingDelete = {
      statement: `${target(selected.schema, selected.name)} | where ${match} | delete`,
      count: 1,
    };
    confirmOpen = true;
  }

  function askDeleteMany(list: GridRow[], clear: () => void): void {
    const collection = selected?.collection;
    if (!collection || !selected || !list.length) return;
    const predicates = list.map((row) => rowPredicate(collection, row));
    if (predicates.some((entry) => entry === null)) {
      toast.error("Some selected records have no key to identify them.");
      return;
    }
    const condition = predicates.map((entry) => `(${entry})`).join(" or ");
    pendingDelete = {
      statement: `${target(selected.schema, selected.name)} | where ${condition} | delete`,
      count: list.length,
      after: clear,
    };
    confirmOpen = true;
  }

  async function confirmDelete(): Promise<void> {
    if (!pendingDelete) return;
    await runQuery(pendingDelete.statement);
    toast.success(
      pendingDelete.count > 1 ? `${pendingDelete.count} records deleted` : "Record deleted",
    );
    pendingDelete.after?.();
    reloadTick += 1;
  }

  function openInQuery(): void {
    const sortClause = sort.length
      ? ` | sort ${sort.map((entry) => `${ident(entry.id)} ${entry.direction}`).join(", ")}`
      : "";
    handoff.send(`${baseStatement}${sortClause} | take ${pageSize}`);
    router.go("query");
  }

  async function exportCsv(): Promise<void> {
    if (!selected) return;
    try {
      const result = await runQuery(`${baseStatement} | take 10000`);
      const names = result.columns.map((column) => column.name);
      const data = result.rows.map((values) =>
        Object.fromEntries(names.map((name, index) => [name, unwrap(values[index])])),
      );
      download(`${selected.name}.csv`, toCsv(names, data), "text/csv;charset=utf-8");
      if (result.rows.length === 10000) toast.info("Exported the first 10,000 rows.");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Export failed.");
    }
  }

  const keyFields = $derived(
    (selected?.collection?.fields ?? [])
      .filter((field) => field.primary_key)
      .map((field) => field.name),
  );

  function rowKey(row: GridRow, index: number): string {
    return keyFields.length
      ? keyFields.map((name) => JSON.stringify(row[name])).join("|")
      : String(index);
  }
</script>

<div class="flex min-h-0 flex-1">
  <CollectionList {sources} selected={selected?.key ?? null} onSelect={select} />

  <section class="flex min-w-0 flex-1 flex-col gap-4 p-5">
    {#if !auth.catalog}
      <div class="p-10 text-center text-sm text-muted-foreground">Loading…</div>
    {:else if !sources.length}
      <div class="grid flex-1 place-items-center">
        <EmptyState
          icon={Database}
          title="No collections yet"
          description="Create a collection to start storing records."
        >
          <Button onclick={() => router.go("schema")}><Plus />Create collection</Button>
        </EmptyState>
      </div>
    {:else if selected}
      <PageHeader
        title={selected.key}
        description={selected.kind === "view" ? `View · ${selected.schema}` : undefined}
        icon={selected.kind === "view" ? Eye : Table2}
        tone="blue"
      >
        {#snippet meta()}
          {#if selected.collection}
            <Badge variant="secondary" class="tabular font-normal">
              {selected.collection.fields.length} fields
            </Badge>
            {#if selected.collection.schemaless}<Badge variant="outline" class="font-normal">
                Flexible schema
              </Badge>{/if}
          {:else}
            <Badge variant="outline" class="font-normal">Read only</Badge>
          {/if}
        {/snippet}
        {#snippet actions()}
          <Button
            variant="ghost"
            size="icon-sm"
            class="size-8"
            aria-label="Refresh"
            onclick={() => (reloadTick += 1)}
          >
            <RefreshCw class={cn(loading && "animate-spin")} />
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
              <DropdownMenu.Item onSelect={openInQuery}>
                <SquareTerminal />Open in Query
              </DropdownMenu.Item>
              {#if selected.collection}
                <DropdownMenu.Item onSelect={() => router.go("schema", selected.key)}>
                  <Database />View schema
                </DropdownMenu.Item>
              {/if}
              <DropdownMenu.Separator />
              <DropdownMenu.Item onSelect={exportCsv}><Download />Export CSV</DropdownMenu.Item>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
          {#if selected.collection}
            <Button size="sm" class="h-8" onclick={newRecord}><Plus />Add record</Button>
          {/if}
        {/snippet}
      </PageHeader>

      {#if failure}
        <p
          class="rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive"
          role="alert"
        >
          {failure}
        </p>
      {/if}

      <DataGrid
        label={`${selected.key} records`}
        {columns}
        {rows}
        {rowKey}
        {loading}
        {total}
        bind:page
        bind:pageSize
        bind:sort
        bind:filters
        bind:density
        bind:where
        status={elapsed === null ? undefined : formatDuration(elapsed)}
        selectable={selected.collection !== null}
        {loadValues}
        onRowOpen={(row) => openRecord(row, "view")}
      >
        {#snippet bulkActions(list, clear)}
          <Button
            variant="ghost"
            size="sm"
            class="h-7 text-destructive hover:bg-danger-soft hover:text-destructive"
            onclick={() => askDeleteMany(list, clear)}
          >
            <Trash2 />Delete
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
                  aria-label="Record actions"
                >
                  <Ellipsis />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="end" class="w-40">
              <DropdownMenu.Item onSelect={() => openRecord(row, "view")}>
                <Eye />View
              </DropdownMenu.Item>
              {#if selected.collection}
                <DropdownMenu.Item onSelect={() => openRecord(row, "edit")}>
                  <Pencil />Edit
                </DropdownMenu.Item>
                <DropdownMenu.Separator />
                <DropdownMenu.Item variant="destructive" onSelect={() => askDelete(row)}>
                  <Trash2 />Delete
                </DropdownMenu.Item>
              {/if}
            </DropdownMenu.Content>
          </DropdownMenu.Root>
        {/snippet}
        {#snippet empty()}
          {#if Object.keys(filters).length || where.trim()}
            <EmptyState
              icon={SearchX}
              title="No matching records"
              description="No record matches the filters on this collection."
            >
              <Button variant="outline" size="sm" onclick={() => ((filters = {}), (where = ""))}>
                Clear filters
              </Button>
            </EmptyState>
          {:else}
            <EmptyState
              icon={Inbox}
              title="No records yet"
              description={selected.collection
                ? "Add the first record, or load data with a query."
                : "This view returns no rows."}
            >
              {#if selected.collection}<Button size="sm" onclick={newRecord}>
                  <Plus />Add record
                </Button>{/if}
            </EmptyState>
          {/if}
        {/snippet}
      </DataGrid>
    {/if}
  </section>
</div>

{#if selected?.collection}
  <RecordSheet
    bind:open={sheetOpen}
    bind:mode={sheetMode}
    collection={selected.collection}
    row={sheetRow}
    onSaved={() => (reloadTick += 1)}
  />
{/if}
<ConfirmDialog
  bind:open={confirmOpen}
  title={pendingDelete && pendingDelete.count > 1
    ? `Delete ${pendingDelete.count} records?`
    : "Delete this record?"}
  description="Deleted records are removed from the collection. This cannot be undone."
  statement={pendingDelete?.statement}
  confirmLabel={pendingDelete && pendingDelete.count > 1 ? "Delete records" : "Delete record"}
  destructive
  onConfirm={confirmDelete}
/>
