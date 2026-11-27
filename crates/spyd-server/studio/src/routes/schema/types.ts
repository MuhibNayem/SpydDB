// Field types offered by the schema builders, in SpydQL spelling.

export type TypeId =
  | "u64"
  | "i64"
  | "f64"
  | "decimal"
  | "bool"
  | "string"
  | "text"
  | "json"
  | "timestamp"
  | "date"
  | "uuid"
  | "bytes"
  | "vector"
  | "geo_point";

export const FIELD_TYPES: { value: TypeId; label: string; hint: string }[] = [
  { value: "u64", label: "u64", hint: "Whole number, 0 and up" },
  { value: "i64", label: "i64", hint: "Whole number" },
  { value: "f64", label: "f64", hint: "Decimal number" },
  { value: "decimal", label: "decimal", hint: "Exact decimal, e.g. money" },
  { value: "bool", label: "bool", hint: "True or false" },
  { value: "string", label: "string", hint: "Short text with a length limit" },
  { value: "text", label: "text", hint: "Long text, searchable" },
  { value: "json", label: "json", hint: "Nested document" },
  { value: "timestamp", label: "timestamp", hint: "Date and time" },
  { value: "date", label: "date", hint: "Calendar date" },
  { value: "uuid", label: "uuid", hint: "Unique identifier" },
  { value: "bytes", label: "bytes", hint: "Binary data" },
  { value: "vector", label: "vector", hint: "Embedding for similarity search" },
  { value: "geo_point", label: "geo_point", hint: "Latitude and longitude" },
];

/** Types that take a size argument, with its label and default. */
export const SIZED: Partial<Record<TypeId, { label: string; fallback: string }>> = {
  string: { label: "Max length", fallback: "80" },
  vector: { label: "Dimensions", fallback: "384" },
  decimal: { label: "Precision, scale", fallback: "18,2" },
};

export function typeSpec(type: TypeId, size: string): string {
  const sized = SIZED[type];
  if (!sized) return type;
  const value = size.trim() || sized.fallback;
  return `${type}(${value})`;
}

export const INDEX_KINDS: { value: string; label: string; hint: string }[] = [
  { value: "btree", label: "B-tree", hint: "Ranges, sorting, and equality" },
  { value: "hash", label: "Hash", hint: "Fast equality lookups" },
  { value: "fulltext", label: "Full-text", hint: "Relevance search over text" },
  { value: "hnsw", label: "Vector (HNSW)", hint: "Nearest-neighbour search" },
  { value: "rtree", label: "Spatial (R-tree)", hint: "Geographic queries" },
  { value: "blind", label: "Blind", hint: "Equality on encrypted fields" },
];
