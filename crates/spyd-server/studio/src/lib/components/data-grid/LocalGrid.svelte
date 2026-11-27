<script lang="ts" generics="Row extends GridRow">
  import { untrack, type Snippet } from "svelte";
  import DataGrid from "./DataGrid.svelte";
  import { applyLocal, distinctLocal, pageOf } from "./local";
  import type { Density, GridColumn, GridFilters, GridRow, SortSpec } from "./types";

  // A DataGrid over rows held in memory: sorting, filtering, and paging happen
  // in the browser.
  let {
    columns,
    rows,
    rowKey,
    label,
    loading = false,
    status,
    pageSize = 25,
    toolbar,
    rowActions,
    empty,
    onRowOpen,
  }: {
    columns: GridColumn[];
    rows: Row[];
    rowKey: (row: Row, index: number) => string;
    label: string;
    loading?: boolean;
    status?: string;
    pageSize?: number;
    toolbar?: Snippet;
    rowActions?: Snippet<[Row]>;
    empty?: Snippet;
    onRowOpen?: (row: Row) => void;
  } = $props();

  let page = $state(0);
  let size = $state(untrack(() => pageSize));
  let sort = $state<SortSpec[]>([]);
  let filters = $state<GridFilters>({});
  let density = $state<Density>("normal");

  const filtered = $derived(applyLocal(rows, columns, sort, filters));

  // Values for one column under every other active filter, as DataGrip does.
  async function loadValues(column: GridColumn) {
    const others = { ...filters };
    delete others[column.id];
    return distinctLocal(applyLocal(rows, columns, [], others), column.id);
  }
  const visible = $derived(pageOf(filtered, page, size));

  $effect(() => {
    void rows;
    page = 0;
  });
</script>

<DataGrid
  {columns}
  rows={visible}
  {rowKey}
  {label}
  {loading}
  {status}
  {toolbar}
  {rowActions}
  {empty}
  {onRowOpen}
  {loadValues}
  total={filtered.length}
  bind:page
  bind:pageSize={size}
  bind:sort
  bind:filters
  bind:density
/>
