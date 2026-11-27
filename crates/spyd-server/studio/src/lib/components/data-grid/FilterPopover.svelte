<script lang="ts">
  import { SvelteSet } from "svelte/reactivity";
  import Search from "@lucide/svelte/icons/search";
  import ChevronDown from "@lucide/svelte/icons/chevron-down";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import * as Popover from "$lib/components/ui/popover";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import { formatCell, formatNumber } from "$lib/format";
  import {
    NUMBER_OPERATORS,
    TEXT_OPERATORS,
    isNullish,
    operatorNeedsValue,
    type ColumnFilter,
    type FilterOperator,
  } from "$lib/spydql";
  import type { DistinctValue, GridColumn } from "./types";

  let {
    open = $bindable(false),
    column,
    filter,
    anchor,
    loadValues,
    onApply,
  }: {
    open?: boolean;
    column: GridColumn;
    filter: ColumnFilter | undefined;
    anchor: HTMLElement | null;
    /** Distinct values of this column under the other active filters. */
    loadValues: (() => Promise<DistinctValue[]>) | undefined;
    onApply: (filter: ColumnFilter | undefined) => void;
  } = $props();

  const operators = $derived(column.numeric ? NUMBER_OPERATORS : TEXT_OPERATORS);

  let tab = $state<"values" | "condition">("values");
  let operator = $state<FilterOperator>("contains");
  let value = $state("");
  let value2 = $state("");

  let values = $state<DistinctValue[]>([]);
  let loading = $state(false);
  let loadError = $state("");
  let search = $state("");
  const checked = new SvelteSet<string>();

  const keyOf = (item: unknown): string => (isNullish(item) ? "\u0000null" : formatCell(item));

  const shown = $derived(
    values.filter((item) =>
      (isNullish(item.value) ? "empty" : formatCell(item.value))
        .toLowerCase()
        .includes(search.trim().toLowerCase()),
    ),
  );
  const allChecked = $derived(
    shown.length > 0 && shown.every((item) => checked.has(keyOf(item.value))),
  );
  const someChecked = $derived(!allChecked && shown.some((item) => checked.has(keyOf(item.value))));
  const operatorLabel = $derived(operators.find((option) => option.id === operator)?.label ?? "");

  $effect(() => {
    if (!open) return;
    search = "";
    loadError = "";
    const isValueFilter = filter?.operator === "in";
    tab = filter && !isValueFilter ? "condition" : loadValues ? "values" : "condition";
    operator = filter && !isValueFilter ? filter.operator : column.numeric ? "equals" : "contains";
    value = filter && !isValueFilter ? filter.value : "";
    value2 = filter?.value2 ?? "";
    void load(isValueFilter ? (filter?.values ?? []) : null);
  });

  async function load(selected: unknown[] | null): Promise<void> {
    values = [];
    checked.clear();
    if (!loadValues) return;
    loading = true;
    try {
      values = await loadValues();
      const wanted = selected ? new Set(selected.map(keyOf)) : null;
      for (const item of values) {
        const key = keyOf(item.value);
        if (!wanted || wanted.has(key)) checked.add(key);
      }
    } catch (error) {
      loadError = error instanceof Error ? error.message : "Could not load values.";
    } finally {
      loading = false;
    }
  }

  function toggleAll(): void {
    const next = !allChecked;
    for (const item of shown) {
      const key = keyOf(item.value);
      if (next) checked.add(key);
      else checked.delete(key);
    }
  }

  function toggle(item: DistinctValue): void {
    const key = keyOf(item.value);
    if (checked.has(key)) checked.delete(key);
    else checked.add(key);
  }

  function only(item: DistinctValue): void {
    checked.clear();
    checked.add(keyOf(item.value));
  }

  function apply(event: SubmitEvent): void {
    event.preventDefault();
    if (tab === "values") {
      const chosen = values
        .filter((item) => checked.has(keyOf(item.value)))
        .map((item) => item.value);
      onApply(
        chosen.length === values.length || chosen.length === 0
          ? undefined
          : { operator: "in", value: "", values: chosen },
      );
    } else if (operator === "between") {
      onApply(value.trim() && value2.trim() ? { operator, value, value2 } : undefined);
    } else if (operatorNeedsValue(operator) && !value.trim()) {
      onApply(undefined);
    } else {
      onApply({ operator, value });
    }
    open = false;
  }

  function clear(): void {
    onApply(undefined);
    open = false;
  }
</script>

<Popover.Root bind:open>
  <Popover.Content customAnchor={anchor} align="start" class="w-80 p-0">
    <form onsubmit={apply}>
      <div class="flex items-center justify-between gap-2 border-b px-3 py-2">
        <p class="truncate text-sm font-medium">
          Filter <span class="text-muted-foreground">{column.label}</span>
        </p>
        {#if column.meta}<span class="font-mono text-2xs text-muted-foreground">
            {column.meta}
          </span>{/if}
      </div>

      <Tabs.Root bind:value={tab} class="gap-0">
        <div class="px-3 pt-2.5">
          <Tabs.List class="grid h-8 w-full grid-cols-2">
            <Tabs.Trigger value="values" class="text-xs" disabled={!loadValues}>
              Values
            </Tabs.Trigger>
            <Tabs.Trigger value="condition" class="text-xs">Condition</Tabs.Trigger>
          </Tabs.List>
        </div>

        <Tabs.Content value="values" class="px-3 pt-2.5">
          <div class="relative">
            <Search
              class="pointer-events-none absolute start-2.5 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground"
            />
            <Input
              bind:value={search}
              placeholder="Search values"
              class="h-8 ps-8 text-[0.8125rem]"
              aria-label="Search values"
            />
          </div>
          <div class="mt-2 overflow-hidden rounded-md border">
            <label
              class="flex h-8 items-center gap-2 border-b bg-muted/50 px-2.5 text-xs font-medium"
            >
              <Checkbox
                checked={allChecked}
                indeterminate={someChecked}
                onCheckedChange={toggleAll}
                disabled={!shown.length}
              />
              Select all
              <span class="tabular ms-auto text-muted-foreground">
                {formatNumber(checked.size)} of {formatNumber(values.length)}
              </span>
            </label>
            <ul class="max-h-56 overflow-y-auto py-1" aria-label={`Values of ${column.label}`}>
              {#if loading}
                <li
                  class="flex items-center justify-center gap-2 py-6 text-xs text-muted-foreground"
                >
                  <LoaderCircle class="size-3.5 animate-spin" />Loading values…
                </li>
              {:else if loadError}
                <li class="px-3 py-4 text-xs text-destructive">{loadError}</li>
              {:else}
                {#each shown as item (keyOf(item.value))}
                  <li
                    class="group/value flex h-7 items-center gap-2 px-2.5 text-[0.8125rem] hover:bg-muted/60"
                  >
                    <Checkbox
                      checked={checked.has(keyOf(item.value))}
                      onCheckedChange={() => toggle(item)}
                      aria-label={isNullish(item.value) ? "Empty" : formatCell(item.value)}
                    />
                    <button
                      type="button"
                      class="min-w-0 flex-1 truncate text-left"
                      onclick={() => toggle(item)}
                    >
                      {#if isNullish(item.value)}<span class="text-subtle italic">
                          empty
                        </span>{:else}{formatCell(item.value)}{/if}
                    </button>
                    <button
                      type="button"
                      class="hidden text-2xs font-medium text-primary group-hover/value:inline"
                      onclick={() => only(item)}
                    >
                      Only
                    </button>
                    <span class="tabular text-xs text-muted-foreground">
                      {formatNumber(item.count)}
                    </span>
                  </li>
                {:else}
                  <li class="px-3 py-4 text-center text-xs text-muted-foreground">
                    No values match.
                  </li>
                {/each}
              {/if}
            </ul>
          </div>
          {#if values.length >= 500}
            <p class="mt-1.5 text-2xs text-muted-foreground">
              Showing the 500 most frequent values.
            </p>
          {/if}
        </Tabs.Content>

        <Tabs.Content value="condition" class="flex flex-col gap-2 px-3 pt-2.5">
          <DropdownMenu.Root>
            <DropdownMenu.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  type="button"
                  variant="outline"
                  size="sm"
                  class="h-8 w-full justify-between font-normal"
                >
                  {operatorLabel}<ChevronDown class="opacity-60" />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="start" class="w-(--bits-dropdown-menu-anchor-width)">
              <DropdownMenu.RadioGroup bind:value={operator}>
                {#each operators as option (option.id)}
                  <DropdownMenu.RadioItem value={option.id}>{option.label}</DropdownMenu.RadioItem>
                {/each}
              </DropdownMenu.RadioGroup>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
          {#if operator === "between"}
            <div class="grid grid-cols-[1fr_auto_1fr] items-center gap-2">
              <Input
                bind:value
                inputmode="decimal"
                placeholder="From"
                class="h-8"
                aria-label="Lower bound"
              />
              <span class="text-xs text-muted-foreground">and</span>
              <Input
                bind:value={value2}
                inputmode="decimal"
                placeholder="To"
                class="h-8"
                aria-label="Upper bound"
              />
            </div>
          {:else if operatorNeedsValue(operator)}
            <Input
              bind:value
              inputmode={column.numeric ? "decimal" : "text"}
              placeholder={column.numeric ? "Number" : "Text"}
              class="h-8"
              aria-label={`Value for ${column.label}`}
            />
          {/if}
        </Tabs.Content>
      </Tabs.Root>

      <div class="mt-3 flex items-center justify-end gap-2 border-t px-3 py-2">
        {#if filter}<Button type="button" variant="ghost" size="sm" class="me-auto" onclick={clear}>
            Clear filter
          </Button>{/if}
        <Button type="button" variant="outline" size="sm" onclick={() => (open = false)}>
          Cancel
        </Button>
        <Button type="submit" size="sm">Apply</Button>
      </div>
    </form>
  </Popover.Content>
</Popover.Root>
