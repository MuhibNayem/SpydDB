// Catalog helpers shared by the data, schema, and search screens.

/**
 * Collections the engine creates for its own features (alerting, telemetry).
 * They are real collections, but they are not the user's data, so screens list
 * them apart and never pick one by default.
 */
export function isSystemCollection(schema: string, name: string): boolean {
  return schema === "system" || name.startsWith("_spyd_") || name.startsWith("otel_");
}

export function byName<T extends { name: string }>(left: T, right: T): number {
  return left.name.localeCompare(right.name, undefined, { numeric: true, sensitivity: "base" });
}
