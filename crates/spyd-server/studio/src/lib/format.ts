// Display formatting shared by every screen.

/**
 * Turn the server's internal type spelling (e.g. `String { max_len: Some(60) }`
 * or `U64`) into the SpydQL spelling people write (`string(60)`, `u64`).
 */
export function formatType(raw: string): string {
  const text = raw.trim();
  const sized = /^(String|VarBit|Bit)\s*\{\s*(?:max_len|length):\s*(?:Some\()?(\d+)\)?\s*\}$/.exec(
    text,
  );
  if (sized) return `${sized[1]!.toLowerCase()}(${sized[2]})`;
  if (/^String\s*\{\s*max_len:\s*None\s*\}$/.test(text)) return "string";
  const vector = /^Vector\s*\{\s*dimensions:\s*(\d+)\s*\}$/.exec(text);
  if (vector) return `vector(${vector[1]})`;
  const decimal = /^Decimal\s*\{\s*precision:\s*(\d+),\s*scale:\s*(\d+)/.exec(text);
  if (decimal) return `decimal(${decimal[1]},${decimal[2]})`;
  if (text === "GeoPoint") return "geo_point";
  if (text === "GeoPolygon") return "geo_polygon";
  if (/^[A-Z][A-Za-z0-9]*$/.test(text)) return text.toLowerCase();
  return text;
}

const integer = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 });
const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const compact = new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 });

export function formatNumber(value: number): string {
  return Number.isInteger(value) ? integer.format(value) : decimal.format(value);
}

export function formatCompact(value: number): string {
  return Math.abs(value) < 10_000 ? formatNumber(value) : compact.format(value);
}

export function formatDuration(ms: number): string {
  if (ms < 1) return "< 1 ms";
  if (ms < 1000) return `${decimal.format(ms)} ms`;
  if (ms < 60_000) return `${decimal.format(ms / 1000)} s`;
  return `${decimal.format(ms / 60_000)} min`;
}

export function formatBytes(bytes: number): string {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${unit === 0 ? integer.format(value) : decimal.format(value)} ${units[unit]}`;
}

/** Render one cell value as text. Objects and arrays become compact JSON. */
export function formatCell(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "number") return formatNumber(value);
  if (typeof value === "string") return value;
  if (typeof value === "boolean") return value ? "true" : "false";
  return JSON.stringify(value);
}

export function isNumeric(value: unknown): boolean {
  return typeof value === "number";
}
