<script lang="ts" module>
  import type { Collection, View } from "$lib/api";

  export interface Source {
    key: string;
    schema: string;
    name: string;
    kind: "collection" | "view" | "system";
    collection: Collection | null;
    view: View | null;
  }
</script>

<script lang="ts">
  import type { Snippet } from "svelte";
  import Eye from "@lucide/svelte/icons/eye";
  import Table2 from "@lucide/svelte/icons/table-2";
  import Search from "@lucide/svelte/icons/search";
  import ChevronRight from "@lucide/svelte/icons/chevron-right";
  import * as Collapsible from "$lib/components/ui/collapsible";
  import { cn } from "$lib/utils";

  let {
    sources,
    selected,
    onSelect,
    actions,
  }: {
    sources: Source[];
    selected: string | null;
    onSelect: (key: string) => void;
    /** Extra controls under the search box, e.g. a "New collection" button. */
    actions?: Snippet;
  } = $props();

  let query = $state("");
  const shown = $derived(
    sources.filter((source) => source.key.toLowerCase().includes(query.trim().toLowerCase())),
  );
  const systemItems = $derived(shown.filter((source) => source.kind === "system"));
  const selectedIsSystem = $derived(
    sources.some((source) => source.key === selected && source.kind === "system"),
  );
  let systemOpen = $state(false);
  $effect(() => {
    if (selectedIsSystem || (query.trim() && systemItems.length)) systemOpen = true;
  });
</script>

<aside class="hidden w-60 shrink-0 flex-col border-e bg-card md:flex" aria-label="Collections">
  <div class="flex flex-col gap-2 p-2">
    <div class="relative">
      <Search
        class="pointer-events-none absolute start-2.5 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground"
      />
      <input
        bind:value={query}
        placeholder="Find a collection"
        aria-label="Find a collection"
        class="h-8 w-full rounded-md bg-muted/60 ps-8 pe-2 text-[0.8125rem] outline-none placeholder:text-muted-foreground focus-visible:bg-background focus-visible:ring-2 focus-visible:ring-ring/40"
      />
    </div>
    {#if actions}{@render actions()}{/if}
  </div>
  <nav class="min-h-0 flex-1 overflow-y-auto px-2 pb-3">
    {#snippet item(source: Source)}
      <li>
        <button
          type="button"
          class={cn(
            "flex h-8 w-full items-center gap-2 rounded-md px-2 text-left text-[0.8125rem] hover:bg-muted",
            selected === source.key &&
              "bg-accent font-medium text-accent-foreground hover:bg-accent",
          )}
          aria-current={selected === source.key ? "page" : undefined}
          onclick={() => onSelect(source.key)}
        >
          {#if source.kind === "view"}
            <Eye class="size-3.5 shrink-0 text-tone-violet" />
          {:else}
            <Table2 class="size-3.5 shrink-0 text-tone-blue" />
          {/if}
          <span class="truncate">{source.key}</span>
        </button>
      </li>
    {/snippet}
    {#each [{ kind: "collection", label: "Collections" }, { kind: "view", label: "Views" }] as section (section.kind)}
      {@const items = shown.filter((source) => source.kind === section.kind)}
      {#if items.length}
        <p class="px-2 pt-3 pb-1 text-2xs font-medium text-subtle">{section.label}</p>
        <ul>
          {#each items as source (source.key)}{@render item(source)}{/each}
        </ul>
      {/if}
    {/each}
    {#if systemItems.length}
      <Collapsible.Root bind:open={systemOpen}>
        <Collapsible.Trigger
          class="flex w-full items-center gap-1 px-2 pt-3 pb-1 text-2xs font-medium text-subtle hover:text-foreground"
        >
          <ChevronRight class={cn("size-3 transition-transform", systemOpen && "rotate-90")} />
          System
          <span class="tabular ms-auto">{systemItems.length}</span>
        </Collapsible.Trigger>
        <Collapsible.Content>
          <ul>
            {#each systemItems as source (source.key)}{@render item(source)}{/each}
          </ul>
        </Collapsible.Content>
      </Collapsible.Root>
    {/if}
    {#if sources.length && !shown.length}
      <p class="px-2 py-6 text-center text-xs text-muted-foreground">No match for “{query}”.</p>
    {/if}
  </nav>
</aside>
