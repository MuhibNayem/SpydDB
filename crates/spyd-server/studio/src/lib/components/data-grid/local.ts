// Client-side sorting, filtering, and paging for grids whose rows are already
// in memory (query results, metric tables). Mirrors the server-side semantics.

import { formatCell } from "$lib/format";
import { isNullish, operatorNeedsValue, type ColumnFilter } from "$lib/spydql";
import type { GridColumn, GridFilters, GridRow, SortSpec } from "./types";

function compare(a: unknown, b: unknown): number {
  if (a === b) return 0;
  if (a === null || a === undefined) return 1;
  if (b === null || b === undefined) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  return formatCell(a).localeCompare(formatCell(b), undefined, {
    numeric: true,
    sensitivity: "base",
  });
}

function matches(value: unknown, filter: ColumnFilter, numeric: boolean): boolean {
  const empty = isNullish(value) || value === "";
  switch (filter.operator) {
    case "is_empty":
      return empty;
    case "is_not_empty":
      return !empty;
    case "in": {
      const chosen = filter.values ?? [];
      if (!chosen.length) return true;
      return chosen.some((option) =>
        isNullish(option) ? isNullish(value) : formatCell(option) === formatCell(value),
      );
    }
    case "between": {
      if (empty) return false;
      const low = Number(filter.value);
      const high = Number(filter.value2);
      if (!Number.isFinite(low) || !Number.isFinite(high)) return true;
      const number = Number(value);
      return number >= low && number <= high;
    }
  }
  if (!operatorNeedsValue(filter.operator) || !filter.value.trim()) return true;
  if (empty) return filter.operator === "not_contains" || filter.operator === "not_equals";
  if (numeric) {
    const left = Number(value);
    const right = Number(filter.value);
    if (!Number.isFinite(right)) return true;
    switch (filter.operator) {
      case "equals":
        return left === right;
      case "not_equals":
        return left !== right;
      case "gt":
        return left > right;
      case "gte":
        return left >= right;
      case "lt":
        return left < right;
      case "lte":
        return left <= right;
      default:
        return true;
    }
  }
  const text = formatCell(value).toLowerCase();
  const needle = filter.value.trim().toLowerCase();
  switch (filter.operator) {
    case "contains":
      return text.includes(needle);
    case "not_contains":
      return !text.includes(needle);
    case "starts_with":
      return text.startsWith(needle);
    case "ends_with":
      return text.endsWith(needle);
    case "equals":
      return text === needle;
    case "not_equals":
      return text !== needle;
    default:
      return true;
  }
}

/** Distinct values of one column with how often each occurs, most frequent first. */
export function distinctLocal(
  rows: GridRow[],
  column: string,
): { value: unknown; count: number }[] {
  const counts = new Map<string, { value: unknown; count: number }>();
  for (const row of rows) {
    const value = row[column];
    const key = isNullish(value) ? "\u0000null" : formatCell(value);
    const entry = counts.get(key);
    if (entry) entry.count += 1;
    else counts.set(key, { value: isNullish(value) ? null : value, count: 1 });
  }
  return [...counts.values()].sort((a, b) => b.count - a.count).slice(0, 500);
}

export function applyLocal<Row extends GridRow>(
  rows: Row[],
  columns: GridColumn[],
  sort: SortSpec[],
  filters: GridFilters,
): Row[] {
  const numeric = new Map(columns.map((column) => [column.id, column.numeric ?? false]));
  let result = rows.filter((row) =>
    Object.entries(filters).every(([id, filter]) =>
      matches(row[id], filter, numeric.get(id) ?? false),
    ),
  );
  if (sort.length) {
    result = [...result].sort((left, right) => {
      for (const entry of sort) {
        const order = compare(left[entry.id], right[entry.id]);
        if (order !== 0) return entry.direction === "asc" ? order : -order;
      }
      return 0;
    });
  }
  return result;
}

export function pageOf<Row>(rows: Row[], page: number, pageSize: number): Row[] {
  return rows.slice(page * pageSize, page * pageSize + pageSize);
}
