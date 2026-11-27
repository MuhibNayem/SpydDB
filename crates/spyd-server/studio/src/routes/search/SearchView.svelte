<script lang="ts">
  import Search from "@lucide/svelte/icons/search";
  import SlidersHorizontal from "@lucide/svelte/icons/sliders-horizontal";
  import X from "@lucide/svelte/icons/x";
  import Plus from "@lucide/svelte/icons/plus";
  import Trash2 from "@lucide/svelte/icons/trash-2";
  import FileText from "@lucide/svelte/icons/file-text";
  import SearchX from "@lucide/svelte/icons/search-x";
  import Sparkles from "@lucide/svelte/icons/sparkles";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import Copy from "@lucide/svelte/icons/copy";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Badge } from "$lib/components/ui/badge";
  import * as Popover from "$lib/components/ui/popover";
  import * as Sheet from "$lib/components/ui/sheet";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import Pagination from "$lib/components/data-grid/Pagination.svelte";
  import Highlighted from "./Highlighted.svelte";
  import { api } from "$lib/api";
  import { formatNumber, formatDuration } from "$lib/format";
  import { auth } from "$lib/session.svelte";
  import { cn } from "$lib/utils";
  import { isSystemCollection } from "$lib/catalog";

  interface Hit {
    collection: string;
    id: string;
    field: string;
    score: number;
    snippet: string;
    highlights: Record<string, string>;
    document: Record<string, unknown> | null;
  }

  interface SearchResponse {
    took_ms: number;
    total: number;
    facets: Record<string, number>;
    hits: Hit[];
  }

  interface Suggestion {
    term: string;
    collection: string;
    documents: number;
  }

  let query = $state("");
  let submitted = $state("");
  let collection = $state<string | null>(null);
  let page = $state(0);
  let pageSize = $state(10);
  let boosts = $state<{ field: string; weight: string }[]>([]);
  let minMatch = $state("");
  let result = $state<SearchResponse | null>(null);
  let allFacets = $state<Record<string, number>>({});
  let loading = $state(false);
  let failure = $state("");
  let suggestions = $state<Suggestion[]>([]);
  let suggestOpen = $state(false);
  let suggestIndex = $state(-1);
  let inspected = $state<Hit | null>(null);
  let inspectOpen = $state(false);

  // Collections with a full-text index are the ones search can reach.
  const searchable = $derived(
    (auth.catalog?.collections ?? []).filter((entry) =>
      entry.indexes.some((index) => index.kind === "fulltext"),
    ),
  );
  const searchHint = $derived.by(() => {
    const mine = searchable.filter((entry) => !isSystemCollection(entry.schema, entry.name));
    const system = searchable.length - mine.length;
    const names = mine.map((entry) => entry.name).join(", ");
    const tail = system
      ? `${names ? " and " : ""}${system} system ${system === 1 ? "collection" : "collections"}`
      : "";
    return `Searches ${names}${tail}. Partial words match too.`;
  });
  const facetTotal = $derived(Object.values(allFacets).reduce((sum, count) => sum + count, 0));
  const textFields = $derived(
    searchable
      .flatMap((entry) => entry.indexes.filter((index) => index.kind === "fulltext"))
      .flatMap((index) => index.fields)
      .filter((field, position, all) => all.indexOf(field) === position),
  );

  const body = $derived.by(() => {
    const boost: Record<string, number> = {};
    for (const entry of boosts) {
      const weight = Number(entry.weight);
      if (entry.field.trim() && Number.isFinite(weight) && weight > 0)
        boost[entry.field.trim()] = weight;
    }
    const request: Record<string, unknown> = {
      query: submitted,
      boost,
      take: pageSize,
      skip: page * pageSize,
    };
    if (minMatch.trim()) request["min_match"] = Number(minMatch);
    if (collection) request["collections"] = [collection];
    return request;
  });

  $effect(() => {
    const request = body;
    const filtered = collection !== null;
    if (!submitted) {
      result = null;
      allFacets = {};
      return;
    }
    const controller = new AbortController();
    loading = true;
    failure = "";
    Promise.all([
      api<SearchResponse>("/v1/search", { body: request, signal: controller.signal }),
      filtered
        ? api<SearchResponse>("/v1/search", {
            body: { ...request, collections: [], take: 1, skip: 0 },
            signal: controller.signal,
          })
        : Promise.resolve(null),
    ])
      .then(([response, unfiltered]) => {
        result = response;
        allFacets = (unfiltered ?? response).facets;
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted) return;
        failure = error instanceof Error ? error.message : "Search failed.";
        result = null;
      })
      .finally(() => {
        if (!controller.signal.aborted) loading = false;
      });
    return () => controller.abort();
  });

  // Type-ahead suggestions, debounced.
  $effect(() => {
    const prefix = query.trim();
    if (prefix.length < 2 || prefix === submitted) {
      suggestions = [];
      return;
    }
    const controller = new AbortController();
    const timer = setTimeout(() => {
      api<{ suggestions: Suggestion[] }>("/v1/suggest", {
        body: { prefix, take: 8, collections: collection ? [collection] : [] },
        signal: controller.signal,
      })
        .then((response) => {
          suggestions = response.suggestions;
          suggestIndex = -1;
          suggestOpen = suggestions.length > 0;
        })
        .catch(() => (suggestions = []));
    }, 150);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  });

  function run(text = query): void {
    query = text;
    submitted = text.trim();
    page = 0;
    suggestOpen = false;
  }

  function onKeydown(event: KeyboardEvent): void {
    if (event.key === "Escape") {
      suggestOpen = false;
      return;
    }
    if (!suggestOpen || !suggestions.length) return;
    if (event.key === "ArrowDown") {
      event.preventDefault();
      suggestIndex = (suggestIndex + 1) % suggestions.length;
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      suggestIndex = (suggestIndex - 1 + suggestions.length) % suggestions.length;
    } else if (event.key === "Enter" && suggestIndex >= 0) {
      event.preventDefault();
      run(suggestions[suggestIndex]!.term);
    }
  }

  function chooseCollection(next: string | null): void {
    collection = next;
    page = 0;
  }

  const TITLE_FIELDS = ["title", "name", "subject", "label"];

  function plain(text: string): string {
    return text.replace(/<\/?em>/g, "");
  }

  function titleOf(hit: Hit): string {
    const doc = hit.document ?? {};
    for (const field of TITLE_FIELDS) {
      const highlighted = hit.highlights[field];
      if (highlighted) return highlighted;
      const value = doc[field];
      if (typeof value === "string" && value) return value;
    }
    return `${hit.collection} #${hit.id}`;
  }

  /** The matching passage, unless it only repeats the title. */
  function bodyOf(hit: Hit): string {
    const title = plain(titleOf(hit));
    const candidates = [
      hit.highlights["body"],
      TITLE_FIELDS.includes(hit.field) ? undefined : hit.highlights[hit.field],
      hit.snippet,
    ];
    return candidates.find((text) => text && plain(text) !== title) ?? "";
  }

  const topScore = $derived(Math.max(1e-9, ...(result?.hits ?? []).map((hit) => hit.score)));

  function inspect(hit: Hit): void {
    inspected = hit;
    inspectOpen = true;
  }

  async function copyDocument(): Promise<void> {
    try {
      await navigator.clipboard.writeText(JSON.stringify(inspected?.document ?? {}, null, 2));
      toast.success("Document copied");
    } catch {
      toast.error("The browser blocked clipboard access.");
    }
  }
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <PageHeader
    title="Search"
    description="Relevance search across every collection with a full-text index."
    icon={Search}
    tone="teal"
  />

  <form
    class="relative"
    onsubmit={(event) => {
      event.preventDefault();
      run();
    }}
  >
    <div
      class="flex items-center gap-2 rounded-xl border bg-card px-3 shadow-panel focus-within:border-ring focus-within:ring-3 focus-within:ring-ring/20"
    >
      {#if loading}<LoaderCircle class="size-5 animate-spin text-muted-foreground" />{:else}<Search
          class="size-5 text-muted-foreground"
        />{/if}
      <input
        bind:value={query}
        onkeydown={onKeydown}
        onfocus={() => (suggestOpen = suggestions.length > 0)}
        onblur={() => setTimeout(() => (suggestOpen = false), 120)}
        placeholder="Search documents, e.g. write-ahead log"
        aria-label="Search"
        role="combobox"
        aria-expanded={suggestOpen}
        aria-controls="search-suggestions"
        aria-autocomplete="list"
        autocomplete="off"
        spellcheck={false}
        class="h-12 min-w-0 flex-1 bg-transparent text-[0.95rem] outline-none placeholder:text-subtle"
      />
      {#if query}
        <button
          type="button"
          class="grid size-7 place-items-center rounded-md text-muted-foreground hover:bg-muted"
          aria-label="Clear search"
          onclick={() => run("")}
        >
          <X class="size-4" />
        </button>
      {/if}
      <Popover.Root>
        <Popover.Trigger>
          {#snippet child({ props })}
            <Button
              {...props}
              type="button"
              variant="ghost"
              size="sm"
              class="h-8 text-muted-foreground"
            >
              <SlidersHorizontal />Relevance
              {#if boosts.length || minMatch}<span class="size-1.5 rounded-full bg-primary"
                ></span>{/if}
            </Button>
          {/snippet}
        </Popover.Trigger>
        <Popover.Content align="end" class="w-80">
          <div class="grid gap-3">
            <div>
              <p class="text-sm font-medium">Field weights</p>
              <p class="text-xs text-muted-foreground">Matches in heavier fields rank higher.</p>
            </div>
            {#each boosts as boost, index (index)}
              <div class="grid grid-cols-[1fr_5rem_2rem] gap-2">
                <Input
                  bind:value={boost.field}
                  list="search-fields"
                  placeholder="title"
                  class="h-8"
                  aria-label="Field"
                />
                <Input
                  bind:value={boost.weight}
                  inputmode="decimal"
                  placeholder="2"
                  class="h-8"
                  aria-label="Weight"
                />
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  class="size-8"
                  aria-label="Remove weight"
                  onclick={() => boosts.splice(index, 1)}
                >
                  <Trash2 />
                </Button>
              </div>
            {/each}
            <datalist id="search-fields">
              {#each textFields as field (field)}<option value={field}></option>{/each}
            </datalist>
            <Button
              type="button"
              variant="outline"
              size="sm"
              class="w-fit"
              onclick={() => boosts.push({ field: textFields[0] ?? "", weight: "2" })}
            >
              <Plus />Add weight
            </Button>
            <div class="grid gap-1.5 border-t pt-3">
              <label for="min-match" class="text-sm font-medium">Minimum matching words</label>
              <Input
                id="min-match"
                bind:value={minMatch}
                inputmode="numeric"
                placeholder="Any"
                class="h-8 w-24"
              />
              <p class="text-xs text-muted-foreground">
                Require at least this many query words in a result.
              </p>
            </div>
          </div>
        </Popover.Content>
      </Popover.Root>
      <Button type="submit" size="sm" class="h-8">Search</Button>
    </div>
    {#if suggestOpen && suggestions.length}
      <ul
        id="search-suggestions"
        role="listbox"
        class="absolute inset-x-0 top-full z-30 mt-1.5 overflow-hidden rounded-xl border bg-popover py-1 shadow-float"
      >
        {#each suggestions as suggestion, index (suggestion.term + suggestion.collection)}
          <li role="option" aria-selected={index === suggestIndex}>
            <button
              type="button"
              class={cn(
                "flex w-full items-center gap-3 px-3 py-2 text-left text-sm hover:bg-muted",
                index === suggestIndex && "bg-accent",
              )}
              onmousedown={(event) => {
                event.preventDefault();
                run(suggestion.term);
              }}
            >
              <Search class="size-3.5 text-muted-foreground" />
              <span class="font-medium">{suggestion.term}</span>
              <span class="ms-auto text-xs text-muted-foreground">
                {suggestion.collection} · {formatNumber(suggestion.documents)} docs
              </span>
            </button>
          </li>
        {/each}
      </ul>
    {/if}
  </form>

  {#if !submitted}
    <div class="grid flex-1 place-items-center rounded-lg border border-dashed py-14">
      {#if searchable.length}
        <EmptyState icon={Sparkles} title="Search your documents" description={searchHint} />
      {:else}
        <EmptyState
          icon={SearchX}
          title="Nothing is searchable yet"
          description="Add a full-text index to a text field in Schema to make a collection searchable."
        />
      {/if}
    </div>
  {:else}
    <div class="grid min-h-0 flex-1 gap-5 lg:grid-cols-[13rem_1fr]">
      <nav aria-label="Filter by collection" class="flex flex-col gap-0.5">
        <p class="px-2 pb-1 text-2xs font-medium text-subtle">Collections</p>
        {#each [{ key: null, label: "All collections", count: facetTotal }, ...Object.entries(allFacets).map( ([key, count]) => ({ key, label: key, count }) )] as facet (facet.key ?? "*")}
          <button
            type="button"
            class={cn(
              "flex h-8 items-center gap-2 rounded-md px-2 text-left text-[0.8125rem] hover:bg-muted",
              collection === facet.key &&
                "bg-accent font-medium text-accent-foreground hover:bg-accent",
            )}
            aria-pressed={collection === facet.key}
            onclick={() => chooseCollection(facet.key)}
          >
            <span class="truncate">{facet.label}</span>
            <span class="tabular ms-auto text-xs text-muted-foreground">
              {formatNumber(facet.count)}
            </span>
          </button>
        {/each}
      </nav>

      <div class="flex min-w-0 flex-col gap-3">
        {#if failure}
          <p
            class="rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive"
            role="alert"
          >
            {failure}
          </p>
        {:else if result}
          <p class="text-[0.8125rem] text-muted-foreground" aria-live="polite">
            <span class="tabular font-medium text-foreground">{formatNumber(result.total)}</span>
            {result.total === 1 ? "result" : "results"} for “{submitted}” ·
            <span class="tabular">{formatDuration(result.took_ms)}</span>
          </p>
          {#if result.hits.length}
            <ol class="flex flex-col gap-2">
              {#each result.hits as hit (hit.collection + hit.id + hit.field)}
                <li>
                  <button
                    type="button"
                    class="group w-full rounded-lg border bg-card p-4 text-left shadow-panel transition-colors hover:border-primary/30 hover:bg-accent/30"
                    onclick={() => inspect(hit)}
                  >
                    <div class="flex items-start gap-3">
                      <FileText class="mt-0.5 size-4 shrink-0 text-tone-teal" />
                      <div class="min-w-0 flex-1">
                        <p class="truncate text-[0.9rem] font-medium group-hover:text-primary">
                          <Highlighted text={titleOf(hit)} />
                        </p>
                        {#if bodyOf(hit)}<p
                            class="mt-1 line-clamp-2 text-[0.8125rem] leading-relaxed text-muted-foreground"
                          >
                            <Highlighted text={bodyOf(hit)} />
                          </p>{/if}
                        <div class="mt-2.5 flex items-center gap-2 text-xs text-muted-foreground">
                          <Badge variant="secondary" class="font-normal">{hit.collection}</Badge>
                          <span class="font-mono">#{hit.id}</span>
                          <span>matched in {hit.field}</span>
                          <span
                            class="ms-auto flex items-center gap-2"
                            title={`Relevance score ${hit.score.toFixed(3)}`}
                          >
                            <span class="h-1.5 w-16 overflow-hidden rounded-full bg-muted">
                              <span
                                class="block h-full rounded-full bg-tone-teal"
                                style:width={`${Math.max(6, (hit.score / topScore) * 100)}%`}
                              ></span>
                            </span>
                            <span class="tabular">{hit.score.toFixed(2)}</span>
                          </span>
                        </div>
                      </div>
                    </div>
                  </button>
                </li>
              {/each}
            </ol>
            <div class="overflow-hidden rounded-lg border bg-card">
              <Pagination
                bind:page
                bind:pageSize
                total={result.total}
                shown={result.hits.length}
                pageSizes={[10, 25, 50, 100]}
                disabled={loading}
              />
            </div>
          {:else}
            <div class="rounded-lg border border-dashed py-12">
              <EmptyState
                icon={SearchX}
                title="No matches"
                description="Try fewer words, a different spelling, or all collections."
              />
            </div>
          {/if}
        {/if}
      </div>
    </div>
  {/if}
</div>

<Sheet.Root bind:open={inspectOpen}>
  <Sheet.Content class="flex w-full flex-col gap-0 p-0 sm:max-w-xl">
    <Sheet.Header class="border-b px-5 py-4">
      <Sheet.Title>
        {inspected ? `${inspected.collection} #${inspected.id}` : "Document"}
      </Sheet.Title>
      <Sheet.Description>
        Score {inspected?.score.toFixed(3)} · matched in {inspected?.field}
      </Sheet.Description>
    </Sheet.Header>
    <div class="flex-1 overflow-y-auto px-5 py-4">
      <pre
        class="overflow-auto rounded-md border bg-recessed p-3 font-mono text-xs leading-relaxed">{JSON.stringify(
          inspected?.document ?? {},
          null,
          2,
        )}</pre>
    </div>
    <Sheet.Footer class="flex-row justify-end gap-2 border-t px-5 py-3">
      <Button variant="outline" onclick={copyDocument}><Copy />Copy JSON</Button>
    </Sheet.Footer>
  </Sheet.Content>
</Sheet.Root>
