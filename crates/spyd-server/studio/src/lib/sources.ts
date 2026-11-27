import type { Catalog } from "$lib/api";
import { byName, isSystemCollection } from "$lib/catalog";
import { qualifiedName } from "$lib/spydql";
import type { Source } from "$lib/components/common/CollectionList.svelte";

/** Collections and views of the catalog as list entries, user data first. */
export function sourcesOf(catalog: Catalog | null): Source[] {
  if (!catalog) return [];
  return [
    ...[...catalog.collections].sort(byName).map((collection): Source => ({
      key: qualifiedName(collection.schema, collection.name),
      schema: collection.schema,
      name: collection.name,
      kind: isSystemCollection(collection.schema, collection.name) ? "system" : "collection",
      collection,
      view: null,
    })),
    ...[...catalog.views].sort(byName).map((view): Source => ({
      key: qualifiedName(view.schema, view.name),
      schema: view.schema,
      name: view.name,
      kind: "view",
      collection: null,
      view,
    })),
  ];
}

export function firstUserSource(sources: Source[]): Source | undefined {
  return sources.find((source) => source.kind !== "system") ?? sources[0];
}
