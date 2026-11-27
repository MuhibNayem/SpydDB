import type { ColumnFilter } from "$lib/spydql";

export interface GridColumn {
  id: string;
  label: string;
  /** Right-align, use number filters, tabular figures. */
  numeric?: boolean;
  /** Short secondary label shown in the header menu, e.g. the field type. */
  meta?: string;
  sortable?: boolean;
  filterable?: boolean;
  /** Starting width in px. */
  width?: number;
  /** Part of the primary key; marked in the header. */
  key?: boolean;
}

export interface DistinctValue {
  value: unknown;
  count: number;
}

export interface SortSpec {
  id: string;
  direction: "asc" | "desc";
}

export type GridFilters = Record<string, ColumnFilter>;

export type Density = "compact" | "normal" | "comfortable";

export type GridRow = Record<string, unknown>;
