// Helpers that build SpydQL text safely from user input.

import type { Collection, Field } from "$lib/api";

export function ident(name: string): string {
  return "`" + name.replace(/`/g, "``") + "`";
}

export function target(schema: string, name: string): string {
  return schema && schema !== "public" ? `${ident(schema)}.${ident(name)}` : ident(name);
}

export function qualifiedName(schema: string, name: string): string {
  return schema && schema !== "public" ? `${schema}.${name}` : name;
}

export function literal(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "number") return Number.isFinite(value) ? String(value) : "null";
  return JSON.stringify(value);
}

/**
 * The query API wraps some values in a one-key object naming their type
 * (`{"Json": …}`, `{"Timestamp": …}`). Unwrap them for display and editing.
 */
export function unwrap(value: unknown): unknown {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
  const keys = Object.keys(value);
  if (keys.length === 1) {
    const key = keys[0]!;
    if (
      [
        "Json",
        "Vector",
        "Decimal",
        "Timestamp",
        "Date",
        "Uuid",
        "Inet",
        "GeoPoint",
        "Bytes",
        "U64",
        "I64",
        "F64",
      ].includes(key)
    ) {
      return (value as Record<string, unknown>)[key];
    }
  }
  return value;
}

export type FilterOperator =
  | "contains"
  | "not_contains"
  | "starts_with"
  | "ends_with"
  | "equals"
  | "not_equals"
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "between"
  | "in"
  | "is_empty"
  | "is_not_empty";

export interface ColumnFilter {
  operator: FilterOperator;
  /** First operand (text as typed). */
  value: string;
  /** Upper bound for `between`. */
  value2?: string;
  /** Chosen values for `in` (from the Values list). `null` means empty cells. */
  values?: unknown[];
}

export interface OperatorOption {
  id: FilterOperator;
  label: string;
}

export const TEXT_OPERATORS: OperatorOption[] = [
  { id: "contains", label: "Contains" },
  { id: "not_contains", label: "Does not contain" },
  { id: "starts_with", label: "Starts with" },
  { id: "ends_with", label: "Ends with" },
  { id: "equals", label: "Is" },
  { id: "not_equals", label: "Is not" },
  { id: "is_empty", label: "Is empty" },
  { id: "is_not_empty", label: "Is not empty" },
];

export const NUMBER_OPERATORS: OperatorOption[] = [
  { id: "equals", label: "Equals" },
  { id: "not_equals", label: "Does not equal" },
  { id: "gt", label: "Greater than" },
  { id: "gte", label: "At least" },
  { id: "lt", label: "Less than" },
  { id: "lte", label: "At most" },
  { id: "between", label: "Between" },
  { id: "is_empty", label: "Is empty" },
  { id: "is_not_empty", label: "Is not empty" },
];

export function operatorNeedsValue(operator: FilterOperator): boolean {
  return operator !== "is_empty" && operator !== "is_not_empty" && operator !== "in";
}

export function isNullish(value: unknown): boolean {
  return value === null || value === undefined;
}

function escapeLike(text: string): string {
  return text.replace(/[%_\\]/g, (c) => `\\${c}`);
}

function operand(raw: string, numeric: boolean): string | null {
  const text = raw.trim();
  if (!text) return null;
  if (numeric) {
    const parsed = Number(text);
    return Number.isFinite(parsed) ? String(parsed) : null;
  }
  return JSON.stringify(text);
}

/** Build one predicate, or `null` when the filter is incomplete. */
export function predicate(column: string, filter: ColumnFilter, numeric: boolean): string | null {
  const field = ident(column);
  const raw = filter.value.trim();
  switch (filter.operator) {
    case "is_empty":
      return `${field} is null`;
    case "is_not_empty":
      return `${field} is not null`;
    case "in": {
      const chosen = filter.values ?? [];
      if (!chosen.length) return null;
      const present = chosen.filter((value) => !isNullish(value));
      const parts: string[] = [];
      if (present.length)
        parts.push(`${field} in [${present.map((value) => literal(value)).join(", ")}]`);
      if (present.length !== chosen.length) parts.push(`${field} is null`);
      return parts.length === 1 ? parts[0]! : `(${parts.join(" or ")})`;
    }
    case "contains":
      return raw ? `${field} like ${JSON.stringify(`%${escapeLike(raw)}%`)}` : null;
    case "not_contains":
      return raw ? `not (${field} like ${JSON.stringify(`%${escapeLike(raw)}%`)})` : null;
    case "starts_with":
      return raw ? `${field} like ${JSON.stringify(`${escapeLike(raw)}%`)}` : null;
    case "ends_with":
      return raw ? `${field} like ${JSON.stringify(`%${escapeLike(raw)}`)}` : null;
    case "between": {
      const low = operand(filter.value, numeric);
      const high = operand(filter.value2 ?? "", numeric);
      return low && high ? `${field} between ${low} and ${high}` : null;
    }
  }
  const value = operand(raw, numeric);
  if (!value) return null;
  const symbol = { equals: "==", not_equals: "!=", gt: ">", gte: ">=", lt: "<", lte: "<=" }[
    filter.operator
  ];
  return `${field} ${symbol} ${value}`;
}

/** A short human description of a filter, for chips. */
export function describeFilter(label: string, filter: ColumnFilter, numeric: boolean): string {
  if (filter.operator === "in") {
    const chosen = filter.values ?? [];
    const names = chosen.slice(0, 2).map((value) => (isNullish(value) ? "empty" : String(value)));
    const more = chosen.length > 2 ? ` +${chosen.length - 2}` : "";
    return `${label}: ${names.join(", ")}${more}`;
  }
  const options = numeric ? NUMBER_OPERATORS : TEXT_OPERATORS;
  const op = (
    options.find((option) => option.id === filter.operator)?.label ?? filter.operator
  ).toLowerCase();
  if (filter.operator === "between")
    return `${label} between ${filter.value} and ${filter.value2 ?? ""}`;
  return operatorNeedsValue(filter.operator) ? `${label} ${op} ${filter.value}` : `${label} ${op}`;
}

const NUMERIC = /^(u8|u16|u32|u64|i8|i16|i32|i64|f32|f64|decimal)/i;

export function isNumericType(dataType: string): boolean {
  return NUMERIC.test(dataType.trim());
}

/** A predicate that identifies one row, by primary key where there is one. */
export function rowPredicate(collection: Collection, row: Record<string, unknown>): string | null {
  const keys: Field[] = collection.fields.filter((field) => field.primary_key);
  const fields = keys.length ? keys : collection.fields;
  const clauses = fields
    .filter((field) => row[field.name] !== null && row[field.name] !== undefined)
    .map((field) => `${ident(field.name)} == ${literal(unwrap(row[field.name]))}`);
  return clauses.length ? clauses.join(" and ") : null;
}
