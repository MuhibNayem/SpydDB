<script lang="ts" generics="Row extends GridRow">
  import type { Snippet } from "svelte";
  import { SvelteSet } from "svelte/reactivity";
  import ArrowUp from "@lucide/svelte/icons/arrow-up";
  import ArrowDown from "@lucide/svelte/icons/arrow-down";
  import ChevronDown from "@lucide/svelte/icons/chevron-down";
  import Columns3 from "@lucide/svelte/icons/columns-3";
  import SlidersHorizontal from "@lucide/svelte/icons/sliders-horizontal";
  import Maximize2 from "@lucide/svelte/icons/maximize-2";
  import Minimize2 from "@lucide/svelte/icons/minimize-2";
  import ListFilter from "@lucide/svelte/icons/list-filter";
  import FunnelX from "@lucide/svelte/icons/funnel-x";
  import EyeOff from "@lucide/svelte/icons/eye-off";
  import KeyRound from "@lucide/svelte/icons/key-round";
  import Code from "@lucide/svelte/icons/code";
  import Copy from "@lucide/svelte/icons/copy";
  import X from "@lucide/svelte/icons/x";
  import { toast } from "svelte-sonner";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import { Button } from "$lib/components/ui/button";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import FilterPopover from "./FilterPopover.svelte";
  import Pagination from "./Pagination.svelte";
  import { formatCell, formatNumber } from "$lib/format";
  import { describeFilter, type ColumnFilter } from "$lib/spydql";
  import { cn } from "$lib/utils";
  import type { Density, DistinctValue, GridColumn, GridFilters, GridRow, SortSpec } from "./types";

  let {
    columns,
    rows,
    rowKey,
    label,
    loading = false,
    total = null,
    page = $bindable(0),
    pageSize = $bindable(25),
    sort = $bindable([]),
    filters = $bindable({}),
    density = $bindable("normal"),
    where = $bindable(undefined),
    status,
    selectable = false,
    loadValues,
    toolbar,
    rowActions,
    bulkActions,
    empty,
    onRowOpen,
  }: {
    columns: GridColumn[];
    rows: Row[];
    rowKey: (row: Row, index: number) => string;
    /** Accessible name for the table. */
    label: string;
    loading?: boolean;
    /** Total matching rows, or null when unknown. */
    total?: number | null;
    page?: number;
    pageSize?: number;
    sort?: SortSpec[];
    filters?: GridFilters;
    density?: Density;
    /** A raw filter expression. Leave undefined to hide the expression bar. */
    where?: string;
    /** Short text such as the query time. */
    status?: string;
    /** Show row checkboxes and the selection bar. */
    selectable?: boolean;
    /** Distinct values of a column for the Values filter. */
    loadValues?: (column: GridColumn) => Promise<DistinctValue[]>;
    toolbar?: Snippet;
    rowActions?: Snippet<[Row]>;
    /** Actions for the selected rows; call `clear` to empty the selection. */
    bulkActions?: Snippet<[Row[], () => void]>;
    empty?: Snippet;
    onRowOpen?: (row: Row) => void;
  } = $props();

  const hidden = new SvelteSet<string>();
  const selected = new SvelteSet<string>();
  let widths = $state<Record<string, number>>({});
  let fullscreen = $state(false);
  let stripes = $state(false);
  let rowNumbers = $state(true);
  let filterColumn = $state<GridColumn | null>(null);
  let filterAnchor = $state<HTMLElement | null>(null);
  let filterOpen = $state(false);
  let whereOpen = $state(false);
  let whereDraft = $state("");
  let active = $state<{ row: number; column: number } | null>(null);
  let scroller = $state<HTMLDivElement | null>(null);
  const headerCells: Record<string, HTMLElement> = {};

  const visible = $derived(columns.filter((column) => !hidden.has(column.id)));
  const activeFilters = $derived(
    Object.entries(filters).flatMap(([id, filter]) => {
      const column = columns.find((entry) => entry.id === id);
      return column ? [{ column, filter }] : [];
    }),
  );
  const keys = $derived(rows.map((row, index) => rowKey(row, index)));
  const selectedRows = $derived(rows.filter((_, index) => selected.has(keys[index]!)));
  const pageChecked = $derived(rows.length > 0 && keys.every((key) => selected.has(key)));
  const pagePartly = $derived(!pageChecked && keys.some((key) => selected.has(key)));
  const gutter = $derived(selectable || rowNumbers);

  const rowHeight: Record<Density, string> = { compact: "h-7", normal: "h-9", comfortable: "h-11" };

  // A new page or a new data set clears the selection and the active cell.
  $effect(() => {
    void columns;
    void page;
    selected.clear();
    active = null;
  });

  $effect(() => {
    if (where !== undefined && !whereOpen) whereDraft = where;
  });

  function widthOf(column: GridColumn): number {
    return widths[column.id] ?? column.width ?? (column.numeric ? 120 : 180);
  }

  function sortOf(id: string): SortSpec | undefined {
    return sort.find((entry) => entry.id === id);
  }

  function setSort(id: string, direction: "asc" | "desc" | null, additive: boolean): void {
    const rest = additive ? sort.filter((entry) => entry.id !== id) : [];
    sort = direction ? [...rest, { id, direction }] : rest;
    page = 0;
  }

  function cycleSort(column: GridColumn, event: MouseEvent): void {
    if (column.sortable === false) return;
    const current = sortOf(column.id)?.direction;
    const next = current === undefined ? "asc" : current === "asc" ? "desc" : null;
    setSort(column.id, next, event.shiftKey);
  }

  function openFilter(column: GridColumn): void {
    filterColumn = column;
    filterAnchor = headerCells[column.id] ?? null;
    filterOpen = true;
  }

  function applyFilter(id: string, filter: ColumnFilter | undefined): void {
    const next = { ...filters };
    if (filter) next[id] = filter;
    else delete next[id];
    filters = next;
    page = 0;
  }

  function clearAll(): void {
    filters = {};
    if (where !== undefined) where = "";
    page = 0;
  }

  function toggleColumn(id: string): void {
    if (hidden.has(id)) hidden.delete(id);
    else if (visible.length > 1) hidden.add(id);
  }

  function startResize(event: PointerEvent, column: GridColumn): void {
    event.preventDefault();
    event.stopPropagation();
    const startX = event.clientX;
    const startWidth = widthOf(column);
    const handle = event.currentTarget as HTMLElement;
    handle.setPointerCapture(event.pointerId);
    const move = (moveEvent: PointerEvent): void => {
      widths = { ...widths, [column.id]: Math.max(64, startWidth + moveEvent.clientX - startX) };
    };
    const up = (): void => {
      handle.removeEventListener("pointermove", move);
      handle.removeEventListener("pointerup", up);
    };
    handle.addEventListener("pointermove", move);
    handle.addEventListener("pointerup", up);
  }

  function autoFit(column: GridColumn): void {
    const longest = Math.max(
      column.label.length + 4,
      ...rows.slice(0, 200).map((row) => formatCell(row[column.id]).length),
    );
    widths = { ...widths, [column.id]: Math.min(480, Math.max(72, longest * 7.4 + 28)) };
  }

  function togglePage(): void {
    if (pageChecked) for (const key of keys) selected.delete(key);
    else for (const key of keys) selected.add(key);
  }

  function toggleRow(key: string): void {
    if (selected.has(key)) selected.delete(key);
    else selected.add(key);
  }

  function applyWhere(event: SubmitEvent): void {
    event.preventDefault();
    where = whereDraft.trim();
    page = 0;
  }

  async function copy(text: string, what: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      toast.success(`${what} copied`);
    } catch {
      toast.error("The browser blocked clipboard access.");
    }
  }

  function rowsAsTsv(list: Row[]): string {
    const header = visible.map((column) => column.label).join("\t");
    const body = list.map((row) => visible.map((column) => formatCell(row[column.id])).join("\t"));
    return [header, ...body].join("\n");
  }

  function selectCell(rowIndex: number, columnIndex: number): void {
    active = { row: rowIndex, column: columnIndex };
    scroller
      ?.querySelector<HTMLElement>(`[data-cell="${rowIndex}:${columnIndex}"]`)
      ?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }

  function onGridKeydown(event: KeyboardEvent): void {
    if (!rows.length || !visible.length) return;
    const current = active ?? { row: 0, column: 0 };
    const mod = event.metaKey || event.ctrlKey;
    let next: { row: number; column: number };
    switch (event.key) {
      case "ArrowDown":
        next = { row: Math.min(rows.length - 1, current.row + 1), column: current.column };
        break;
      case "ArrowUp":
        next = { row: Math.max(0, current.row - 1), column: current.column };
        break;
      case "ArrowRight":
        next = { row: current.row, column: Math.min(visible.length - 1, current.column + 1) };
        break;
      case "ArrowLeft":
        next = { row: current.row, column: Math.max(0, current.column - 1) };
        break;
      case "Home":
        next = { row: mod ? 0 : current.row, column: 0 };
        break;
      case "End":
        next = { row: mod ? rows.length - 1 : current.row, column: visible.length - 1 };
        break;
      case "Enter":
        if (active && onRowOpen) {
          event.preventDefault();
          onRowOpen(rows[active.row]!);
        }
        return;
      case " ":
        if (active && selectable) {
          event.preventDefault();
          toggleRow(keys[active.row]!);
        }
        return;
      case "c":
      case "C":
        if (mod && active) {
          event.preventDefault();
          const row = rows[active.row]!;
          if (event.shiftKey) void copy(rowsAsTsv([row]), "Row");
          else void copy(formatCell(row[visible[active.column]!.id]), "Value");
        }
        return;
      case "Escape":
        if (fullscreen) fullscreen = false;
        else active = null;
        return;
      default:
        return;
    }
    event.preventDefault();
    selectCell(next.row, next.column);
  }
</script>

<div
  class={cn(
    "flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border bg-card shadow-panel",
    fullscreen && "fixed inset-3 z-50 shadow-float",
  )}
>
  {#if selectable && selected.size}
    <div class="flex min-h-11 items-center gap-2 border-b bg-accent/60 px-3 py-1.5">
      <span class="tabular text-[0.8125rem] font-medium text-accent-foreground">
        {formatNumber(selected.size)} selected
      </span>
      <span class="h-4 w-px bg-border"></span>
      <Button
        variant="ghost"
        size="sm"
        class="h-7"
        onclick={() => copy(rowsAsTsv(selectedRows), "Rows")}
      >
        <Copy />Copy
      </Button>
      {#if bulkActions}{@render bulkActions(selectedRows, () => selected.clear())}{/if}
      <Button
        variant="ghost"
        size="sm"
        class="ms-auto h-7 text-muted-foreground"
        onclick={() => selected.clear()}
      >
        Clear selection
      </Button>
    </div>
  {:else}
    <div class="flex min-h-11 flex-wrap items-center gap-1.5 border-b px-3 py-1.5">
      {#if toolbar}{@render toolbar()}{/if}
      {#each activeFilters as { column, filter } (column.id)}
        <span
          class="inline-flex h-6 items-center gap-0.5 rounded-md border border-primary/15 bg-accent ps-2 pe-0.5 text-xs font-medium text-accent-foreground"
        >
          <ListFilter class="me-1 size-3" />
          <button type="button" class="max-w-60 truncate" onclick={() => openFilter(column)}>
            {describeFilter(column.label, filter, column.numeric ?? false)}
          </button>
          <button
            type="button"
            class="grid size-5 place-items-center rounded hover:bg-primary/10"
            aria-label={`Remove filter on ${column.label}`}
            onclick={() => applyFilter(column.id, undefined)}
          >
            <X class="size-3" />
          </button>
        </span>
      {/each}
      {#if where}
        <span
          class="inline-flex h-6 items-center gap-1 rounded-md border border-primary/15 bg-accent ps-2 pe-0.5 font-mono text-xs text-accent-foreground"
        >
          <Code class="size-3" />
          <button type="button" class="max-w-72 truncate" onclick={() => (whereOpen = true)}>
            {where}
          </button>
          <button
            type="button"
            class="grid size-5 place-items-center rounded hover:bg-primary/10"
            aria-label="Remove expression filter"
            onclick={() => ((where = ""), (page = 0))}
          >
            <X class="size-3" />
          </button>
        </span>
      {/if}
      {#if activeFilters.length + (where ? 1 : 0) > 1}
        <Button
          variant="ghost"
          size="sm"
          class="h-6 px-2 text-xs text-muted-foreground"
          onclick={clearAll}
        >
          <FunnelX />Clear all
        </Button>
      {/if}

      <div class="ms-auto flex items-center gap-0.5">
        {#if status}<span class="tabular me-2 text-xs text-muted-foreground">{status}</span>{/if}
        {#if where !== undefined}
          <Button
            variant="ghost"
            size="sm"
            class={cn("h-7 gap-1.5 text-muted-foreground", whereOpen && "bg-muted text-foreground")}
            aria-pressed={whereOpen}
            onclick={() => (whereOpen = !whereOpen)}
          >
            <Code />Expression
          </Button>
        {/if}
        <DropdownMenu.Root>
          <DropdownMenu.Trigger>
            {#snippet child({ props })}
              <Button
                {...props}
                variant="ghost"
                size="sm"
                class="h-7 gap-1.5 text-muted-foreground"
              >
                <Columns3 />Columns
                {#if hidden.size}<span class="tabular text-primary">
                    {visible.length}/{columns.length}
                  </span>{/if}
              </Button>
            {/snippet}
          </DropdownMenu.Trigger>
          <DropdownMenu.Content align="end" class="max-h-80 w-60">
            <DropdownMenu.Label class="flex items-center text-xs font-normal text-muted-foreground">
              Show columns
              {#if hidden.size}<button
                  type="button"
                  class="ms-auto text-primary"
                  onclick={() => hidden.clear()}
                >
                  Show all
                </button>{/if}
            </DropdownMenu.Label>
            {#each columns as column (column.id)}
              <DropdownMenu.CheckboxItem
                checked={!hidden.has(column.id)}
                onCheckedChange={() => toggleColumn(column.id)}
                closeOnSelect={false}
              >
                <span class="truncate">{column.label}</span>
                {#if column.meta}<span class="ms-auto font-mono text-2xs text-muted-foreground">
                    {column.meta}
                  </span>{/if}
              </DropdownMenu.CheckboxItem>
            {/each}
          </DropdownMenu.Content>
        </DropdownMenu.Root>
        <DropdownMenu.Root>
          <DropdownMenu.Trigger>
            {#snippet child({ props })}
              <Button
                {...props}
                variant="ghost"
                size="icon-sm"
                class="size-7 text-muted-foreground"
                aria-label="Display options"
              >
                <SlidersHorizontal />
              </Button>
            {/snippet}
          </DropdownMenu.Trigger>
          <DropdownMenu.Content align="end" class="w-52">
            <DropdownMenu.Label class="text-xs font-normal text-muted-foreground">
              Row density
            </DropdownMenu.Label>
            <DropdownMenu.RadioGroup bind:value={density}>
              <DropdownMenu.RadioItem value="compact">Compact</DropdownMenu.RadioItem>
              <DropdownMenu.RadioItem value="normal">Normal</DropdownMenu.RadioItem>
              <DropdownMenu.RadioItem value="comfortable">Comfortable</DropdownMenu.RadioItem>
            </DropdownMenu.RadioGroup>
            <DropdownMenu.Separator />
            <DropdownMenu.CheckboxItem bind:checked={stripes} closeOnSelect={false}>
              Striped rows
            </DropdownMenu.CheckboxItem>
            <DropdownMenu.CheckboxItem bind:checked={rowNumbers} closeOnSelect={false}>
              Row numbers
            </DropdownMenu.CheckboxItem>
            <DropdownMenu.Separator />
            <DropdownMenu.Item onSelect={() => ((widths = {}), hidden.clear())}>
              Reset columns
            </DropdownMenu.Item>
          </DropdownMenu.Content>
        </DropdownMenu.Root>
        <Button
          variant="ghost"
          size="icon-sm"
          class="size-7 text-muted-foreground"
          aria-label={fullscreen ? "Exit full screen" : "Full screen"}
          aria-pressed={fullscreen}
          onclick={() => (fullscreen = !fullscreen)}
        >
          {#if fullscreen}<Minimize2 />{:else}<Maximize2 />{/if}
        </Button>
      </div>
    </div>
  {/if}

  {#if where !== undefined && whereOpen}
    <form class="flex items-center gap-2 border-b bg-recessed/60 px-3 py-1.5" onsubmit={applyWhere}>
      <span class="font-mono text-xs font-semibold text-primary">where</span>
      <input
        bind:value={whereDraft}
        placeholder="amount > 100 and status == &quot;open&quot;"
        aria-label="Filter expression"
        spellcheck={false}
        autocomplete="off"
        class="h-7 min-w-0 flex-1 bg-transparent font-mono text-xs outline-none placeholder:text-subtle"
        onkeydown={(event) => {
          if (event.key === "Escape") {
            whereDraft = where ?? "";
            whereOpen = false;
          }
        }}
      />
      <Button type="submit" size="sm" class="h-6 px-2 text-xs">Apply</Button>
    </form>
  {/if}

  <div bind:this={scroller} class="relative min-h-0 flex-1 overflow-auto">
    <table
      class="w-max min-w-full table-fixed border-separate border-spacing-0 text-[0.8125rem] outline-none focus-visible:ring-2 focus-visible:ring-ring/30 focus-visible:ring-inset"
      role="grid"
      tabindex="0"
      aria-label={`${label}. Use the arrow keys to move between cells.`}
      aria-busy={loading}
      onkeydown={onGridKeydown}
    >
      <colgroup>
        {#if gutter}<col style:width={selectable ? "56px" : "48px"} />{/if}
        {#each visible as column (column.id)}<col style:width={`${widthOf(column)}px`} />{/each}
        {#if rowActions}<col style:width="44px" />{/if}
      </colgroup>
      <thead class="sticky top-0 z-20">
        <tr>
          {#if gutter}
            <th scope="col" class="sticky left-0 z-30 h-9 border-e border-b bg-muted px-2">
              {#if selectable}
                <Checkbox
                  checked={pageChecked}
                  indeterminate={pagePartly}
                  onCheckedChange={togglePage}
                  disabled={!rows.length}
                  aria-label="Select all rows on this page"
                />
              {:else}
                <span class="sr-only">Row number</span>
              {/if}
            </th>
          {/if}
          {#each visible as column (column.id)}
            {@const sorted = sortOf(column.id)}
            {@const filtered = filters[column.id] !== undefined}
            <th
              bind:this={headerCells[column.id]}
              scope="col"
              aria-sort={sorted
                ? sorted.direction === "asc"
                  ? "ascending"
                  : "descending"
                : undefined}
              class="group/th relative h-9 border-b bg-muted px-0 text-left text-xs font-medium text-muted-foreground"
            >
              <div class={cn("flex h-full items-center", column.numeric && "flex-row-reverse")}>
                <button
                  type="button"
                  class={cn(
                    "flex h-full min-w-0 flex-1 items-center gap-1.5 px-3 hover:text-foreground",
                    column.numeric && "justify-end",
                    sorted && "text-foreground",
                  )}
                  title={column.meta ? `${column.label} · ${column.meta}` : column.label}
                  onclick={(event) => cycleSort(column, event)}
                >
                  {#if column.key}<KeyRound
                      class="size-3 shrink-0 text-tone-sand"
                      aria-label="Key"
                    />{/if}
                  <span class="truncate">{column.label}</span>
                  {#if sorted}
                    {#if sorted.direction === "asc"}<ArrowUp
                        class="size-3.5 shrink-0 text-primary"
                      />{:else}<ArrowDown class="size-3.5 shrink-0 text-primary" />{/if}
                    {#if sort.length > 1}<span
                        class="tabular grid size-4 place-items-center rounded-full bg-primary/12 text-2xs text-primary"
                      >
                        {sort.indexOf(sorted) + 1}
                      </span>{/if}
                  {/if}
                </button>
                {#if column.filterable !== false}
                  <button
                    type="button"
                    class={cn(
                      "grid size-6 shrink-0 place-items-center rounded hover:bg-background hover:text-foreground",
                      filtered
                        ? "text-primary"
                        : "opacity-0 group-hover/th:opacity-100 focus-visible:opacity-100",
                    )}
                    aria-label={`Filter ${column.label}`}
                    onclick={() => openFilter(column)}
                  >
                    <ListFilter class="size-3.5" />
                  </button>
                {/if}
                <DropdownMenu.Root>
                  <DropdownMenu.Trigger>
                    {#snippet child({ props })}
                      <button
                        {...props}
                        type="button"
                        class="me-1 grid size-6 shrink-0 place-items-center rounded opacity-0 group-hover/th:opacity-100 hover:bg-background hover:text-foreground focus-visible:opacity-100 data-[state=open]:bg-background data-[state=open]:opacity-100"
                        aria-label={`${column.label} column options`}
                      >
                        <ChevronDown class="size-3.5" />
                      </button>
                    {/snippet}
                  </DropdownMenu.Trigger>
                  <DropdownMenu.Content align="start" class="w-56">
                    {#if column.meta}
                      <DropdownMenu.Label
                        class="font-mono text-xs font-normal text-muted-foreground"
                      >
                        {column.meta}
                      </DropdownMenu.Label>
                      <DropdownMenu.Separator />
                    {/if}
                    {#if column.sortable !== false}
                      <DropdownMenu.Item onSelect={() => setSort(column.id, "asc", false)}>
                        <ArrowUp />Sort ascending
                      </DropdownMenu.Item>
                      <DropdownMenu.Item onSelect={() => setSort(column.id, "desc", false)}>
                        <ArrowDown />Sort descending
                      </DropdownMenu.Item>
                      {#if sort.length && !sorted}
                        <DropdownMenu.Item onSelect={() => setSort(column.id, "asc", true)}>
                          <ArrowUp />Then by, ascending
                        </DropdownMenu.Item>
                      {/if}
                      {#if sorted}<DropdownMenu.Item
                          onSelect={() => setSort(column.id, null, true)}
                        >
                          <X />Clear sort
                        </DropdownMenu.Item>{/if}
                      <DropdownMenu.Separator />
                    {/if}
                    {#if column.filterable !== false}
                      <DropdownMenu.Item onSelect={() => openFilter(column)}>
                        <ListFilter />Filter…
                      </DropdownMenu.Item>
                      {#if filtered}<DropdownMenu.Item
                          onSelect={() => applyFilter(column.id, undefined)}
                        >
                          <FunnelX />Clear filter
                        </DropdownMenu.Item>{/if}
                      <DropdownMenu.Separator />
                    {/if}
                    <DropdownMenu.Item onSelect={() => autoFit(column)}>
                      <Columns3 />Fit to content
                    </DropdownMenu.Item>
                    <DropdownMenu.Item onSelect={() => copy(column.label, "Column name")}>
                      <Copy />Copy name
                    </DropdownMenu.Item>
                    <DropdownMenu.Item
                      onSelect={() => toggleColumn(column.id)}
                      disabled={visible.length <= 1}
                    >
                      <EyeOff />Hide column
                    </DropdownMenu.Item>
                  </DropdownMenu.Content>
                </DropdownMenu.Root>
              </div>
              <span
                class="absolute inset-y-1.5 -end-px z-10 w-1 cursor-col-resize rounded hover:bg-primary/40"
                role="separator"
                aria-orientation="vertical"
                aria-label={`Resize ${column.label}`}
                ondblclick={() => autoFit(column)}
                onpointerdown={(event) => startResize(event, column)}
              ></span>
            </th>
          {/each}
          {#if rowActions}<th class="h-9 border-b bg-muted" aria-label="Row actions"></th>{/if}
        </tr>
      </thead>
      <tbody>
        {#if loading && rows.length === 0}
          {#each { length: 8 } as _, index (index)}
            <tr class={rowHeight[density]}>
              {#if gutter}<td class="border-e border-b px-2"><Skeleton class="h-3 w-5" /></td>{/if}
              {#each visible as column (column.id)}<td class="border-b px-3">
                  <Skeleton class="h-3.5 w-3/4" />
                </td>{/each}
              {#if rowActions}<td class="border-b"></td>{/if}
            </tr>
          {/each}
        {:else}
          {#each rows as row, rowIndex (keys[rowIndex])}
            {@const key = keys[rowIndex]!}
            {@const isSelected = selected.has(key)}
            <tr
              class={cn(
                "group/row",
                rowHeight[density],
                stripes && rowIndex % 2 === 1 && "bg-muted/35",
                isSelected ? "bg-accent/70" : "hover:bg-muted/55",
              )}
              ondblclick={() => onRowOpen?.(row)}
            >
              {#if gutter}
                <td
                  class={cn(
                    "tabular sticky left-0 z-10 border-e border-b px-2 text-right text-2xs text-subtle",
                    isSelected ? "bg-accent" : "bg-card group-hover/row:bg-muted",
                  )}
                >
                  {#if selectable && isSelected}
                    <Checkbox
                      checked
                      onCheckedChange={() => toggleRow(key)}
                      aria-label="Deselect row"
                    />
                  {:else if selectable}
                    <span class="group-hover/row:hidden">
                      {rowNumbers ? formatNumber(page * pageSize + rowIndex + 1) : ""}
                    </span>
                    <span class="hidden group-hover/row:inline-flex">
                      <Checkbox
                        checked={false}
                        onCheckedChange={() => toggleRow(key)}
                        aria-label="Select row"
                      />
                    </span>
                  {:else}
                    {formatNumber(page * pageSize + rowIndex + 1)}
                  {/if}
                </td>
              {/if}
              {#each visible as column, columnIndex (column.id)}
                {@const value = row[column.id]}
                {@const text = formatCell(value)}
                {@const isActive = active?.row === rowIndex && active?.column === columnIndex}
                <td
                  data-cell={`${rowIndex}:${columnIndex}`}
                  class={cn(
                    "truncate border-b px-3",
                    column.numeric && "tabular text-right",
                    typeof value === "object" && value !== null && "font-mono text-xs",
                    isActive && "bg-primary/8 outline-2 -outline-offset-2 outline-primary/60",
                  )}
                  title={text.length > 24 ? text : undefined}
                  onclick={() => (active = { row: rowIndex, column: columnIndex })}
                >
                  {#if value === null || value === undefined}
                    <span class="font-mono text-2xs text-subtle italic">null</span>
                  {:else if typeof value === "boolean"}
                    <span
                      class={cn(
                        "inline-flex items-center gap-1.5",
                        value ? "text-success" : "text-muted-foreground",
                      )}
                    >
                      <span class={cn("size-1.5 rounded-full", value ? "bg-success" : "bg-subtle")}
                      ></span>{text}
                    </span>
                  {:else}
                    {text}
                  {/if}
                </td>
              {/each}
              {#if rowActions}
                <td class="border-b px-1 text-right">{@render rowActions(row)}</td>
              {/if}
            </tr>
          {/each}
        {/if}
      </tbody>
    </table>
    {#if !loading && rows.length === 0}
      <div class="sticky left-0 grid place-items-center px-6 py-14">
        {#if empty}{@render empty()}{:else}<p class="text-sm text-muted-foreground">
            No rows.
          </p>{/if}
      </div>
    {/if}
    {#if loading && rows.length > 0}
      <div class="absolute inset-x-0 top-9 z-20 h-0.5 overflow-hidden">
        <div class="loading-bar h-full w-1/3 bg-primary/70"></div>
      </div>
    {/if}
  </div>

  <Pagination bind:page bind:pageSize {total} shown={rows.length} disabled={loading} />
</div>

{#if filterColumn}
  {@const current = filterColumn}
  <FilterPopover
    bind:open={filterOpen}
    column={current}
    filter={filters[current.id]}
    anchor={filterAnchor}
    loadValues={loadValues ? () => loadValues(current) : undefined}
    onApply={(filter) => applyFilter(current.id, filter)}
  />
{/if}

<style>
  .loading-bar {
    animation: slide 1.1s ease-in-out infinite;
  }
  @keyframes slide {
    from {
      transform: translateX(-100%);
    }
    to {
      transform: translateX(300%);
    }
  }
</style>
