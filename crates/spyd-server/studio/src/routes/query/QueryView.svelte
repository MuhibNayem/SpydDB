<script lang="ts">
  import { onMount } from "svelte";
  import Play from "@lucide/svelte/icons/play";
  import Square from "@lucide/svelte/icons/square";
  import ChevronDown from "@lucide/svelte/icons/chevron-down";
  import Plus from "@lucide/svelte/icons/plus";
  import X from "@lucide/svelte/icons/x";
  import History from "@lucide/svelte/icons/history";
  import BookOpen from "@lucide/svelte/icons/book-open";
  import Braces from "@lucide/svelte/icons/braces";
  import Download from "@lucide/svelte/icons/download";
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import SquareTerminal from "@lucide/svelte/icons/square-terminal";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Textarea } from "$lib/components/ui/textarea";
  import { Kbd } from "$lib/components/ui/kbd";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import * as Popover from "$lib/components/ui/popover";
  import * as Tabs from "$lib/components/ui/tabs";
  import * as Sheet from "$lib/components/ui/sheet";
  import PageHeader from "$lib/components/common/PageHeader.svelte";
  import EmptyState from "$lib/components/common/EmptyState.svelte";
  import SpydqlEditor from "$lib/components/editor/SpydqlEditor.svelte";
  import LocalGrid from "$lib/components/data-grid/LocalGrid.svelte";
  import type { GridColumn, GridRow } from "$lib/components/data-grid/types";
  import { api, runQuery, type QueryResult } from "$lib/api";
  import { formatDuration, formatNumber, formatType } from "$lib/format";
  import { isNumericType, unwrap } from "$lib/spydql";
  import { handoff } from "$lib/handoff.svelte";
  import { auth } from "$lib/session.svelte";
  import { toCsv, download } from "$lib/csv";
  import { cn } from "$lib/utils";

  interface QueryTab {
    id: number;
    title: string;
    text: string;
    parameters: string;
    result: QueryResult | null;
    error: string;
    running: boolean;
    runningId: number | null;
  }

  interface HistoryEntry {
    text: string;
    at: number;
    ok: boolean;
    elapsed: number | null;
  }

  const PARAMS_EXAMPLE = '[100, "open"]';

  const SNIPPETS = [
    { title: "Engine statistics", text: "system | stats all" },
    { title: "Active queries", text: "system | queries active" },
    { title: "Index statistics", text: "system | stats indexes" },
    {
      title: "Create a collection",
      text: 'create collection orders {\n  id: u64 primary auto_increment,\n  customer: string(80) not_null,\n  amount: f64 not_null,\n  status: string(24) default "pending",\n  index idx_customer on (customer)\n}',
    },
    {
      title: "Create a searchable collection",
      text: "create collection articles {\n  id: u64 primary,\n  title: text not_null,\n  body: text,\n  schemaless,\n  index ft_title on (title) using fulltext,\n  index ft_body on (body) using fulltext\n}",
    },
    {
      title: "Filter with a parameter",
      text: "orders | where amount >= $1 | sort amount desc | take 25",
    },
    {
      title: "Group and aggregate",
      text: "orders\n  | group by status\n  | agg count() as orders, sum(amount) as revenue\n  | sort revenue desc",
    },
  ];

  let nextId = 1;
  function makeTab(text = ""): QueryTab {
    const id = nextId++;
    return {
      id,
      title: `Query ${id}`,
      text,
      parameters: "",
      result: null,
      error: "",
      running: false,
      runningId: null,
    };
  }

  let tabs = $state<QueryTab[]>([makeTab("system | stats collections")]);
  let activeId = $state(tabs[0]!.id);
  const active = $derived(tabs.find((tab) => tab.id === activeId) ?? tabs[0]!);
  let resultView = $state<"table" | "json">("table");
  let historyOpen = $state(false);
  let history = $state<HistoryEntry[]>([]);
  const isMac = /Mac|iPhone|iPad/.test(navigator.platform);

  const historyKey = $derived(`spyd_query_history:${auth.database}`);

  onMount(() => {
    try {
      history = JSON.parse(localStorage.getItem(historyKey) ?? "[]") as HistoryEntry[];
    } catch {
      history = [];
    }
    const incoming = handoff.take();
    if (incoming) {
      const tab = makeTab(incoming);
      tabs.push(tab);
      activeId = tab.id;
    }
  });

  function remember(entry: HistoryEntry): void {
    history = [entry, ...history.filter((item) => item.text !== entry.text)].slice(0, 100);
    try {
      localStorage.setItem(historyKey, JSON.stringify(history));
    } catch {
      // History is a convenience; ignore storage failures.
    }
  }

  function addTab(text = ""): void {
    const tab = makeTab(text);
    tabs.push(tab);
    activeId = tab.id;
  }

  function closeTab(id: number): void {
    if (tabs.length === 1) {
      tabs[0]!.text = "";
      tabs[0]!.result = null;
      tabs[0]!.error = "";
      return;
    }
    const index = tabs.findIndex((tab) => tab.id === id);
    tabs.splice(index, 1);
    if (activeId === id) activeId = tabs[Math.max(0, index - 1)]!.id;
  }

  function parseParameters(text: string): unknown[] {
    if (!text.trim()) return [];
    const parsed: unknown = JSON.parse(text);
    if (!Array.isArray(parsed))
      throw new Error('Parameters must be a JSON array, e.g. [100, "open"].');
    return parsed;
  }

  async function run(mode: "run" | "explain" | "analyze" = "run"): Promise<void> {
    const tab = active;
    if (tab.running) return;
    let text = tab.text.trim();
    if (!text) return;
    if (mode === "explain" && !/^explain\b/i.test(text)) text = `explain ${text}`;
    if (mode === "analyze" && !/^explain\b/i.test(text)) text = `explain analyze ${text}`;
    let parameters: unknown[];
    try {
      parameters = parseParameters(tab.parameters);
    } catch (error) {
      tab.error = error instanceof Error ? error.message : String(error);
      tab.result = null;
      return;
    }
    const queryId = Math.floor(Math.random() * 2_000_000_000) + 1;
    tab.running = true;
    tab.runningId = queryId;
    tab.error = "";
    try {
      tab.result = await runQuery(text, parameters, { queryId });
      remember({ text: tab.text, at: Date.now(), ok: true, elapsed: tab.result.elapsed_ms });
    } catch (error) {
      tab.result = null;
      tab.error = error instanceof Error ? error.message : "The statement failed.";
      remember({ text: tab.text, at: Date.now(), ok: false, elapsed: null });
    } finally {
      tab.running = false;
      tab.runningId = null;
    }
  }

  async function cancel(): Promise<void> {
    const id = active.runningId;
    if (id === null) return;
    try {
      await api(`/v1/cancel/${id}`, { method: "POST" });
      toast.info("Cancel requested");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not cancel.");
    }
  }

  const columns = $derived<GridColumn[]>(
    (active.result?.columns ?? []).map((column) => ({
      id: column.name,
      label: column.name,
      numeric: isNumericType(formatType(column.data_type)),
      meta: formatType(column.data_type),
    })),
  );

  const rows = $derived<GridRow[]>(
    (active.result?.rows ?? []).map((values) =>
      Object.fromEntries(
        (active.result?.columns ?? []).map((column, index) => [column.name, unwrap(values[index])]),
      ),
    ),
  );

  const json = $derived(JSON.stringify(rows, null, 2));

  function exportResult(kind: "csv" | "json"): void {
    const names = columns.map((column) => column.id);
    if (kind === "csv")
      download(`${active.title}.csv`, toCsv(names, rows), "text/csv;charset=utf-8");
    else download(`${active.title}.json`, json, "application/json");
  }

  function relative(at: number): string {
    const minutes = Math.round((Date.now() - at) / 60_000);
    if (minutes < 1) return "just now";
    if (minutes < 60) return `${minutes} min ago`;
    const hours = Math.round(minutes / 60);
    if (hours < 24) return `${hours} h ago`;
    return new Date(at).toLocaleDateString();
  }
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-5">
  <PageHeader
    title="Query"
    description="Write and run SpydQL against the active database."
    icon={SquareTerminal}
    tone="sand"
  >
    {#snippet actions()}
      <DropdownMenu.Root>
        <DropdownMenu.Trigger>
          {#snippet child({ props })}
            <Button {...props} variant="outline" size="sm" class="h-8">
              <BookOpen />Examples<ChevronDown class="opacity-60" />
            </Button>
          {/snippet}
        </DropdownMenu.Trigger>
        <DropdownMenu.Content align="end" class="w-64">
          {#each SNIPPETS as snippet (snippet.title)}
            <DropdownMenu.Item onSelect={() => addTab(snippet.text)}>
              {snippet.title}
            </DropdownMenu.Item>
          {/each}
        </DropdownMenu.Content>
      </DropdownMenu.Root>
      <Button variant="outline" size="sm" class="h-8" onclick={() => (historyOpen = true)}>
        <History />History
      </Button>
    {/snippet}
  </PageHeader>

  <div class="flex flex-col overflow-hidden rounded-lg border bg-card shadow-panel">
    <div
      class="flex h-9 items-end gap-0.5 border-b bg-muted/40 px-1.5"
      role="tablist"
      aria-label="Query tabs"
    >
      {#each tabs as tab (tab.id)}
        <div
          class={cn(
            "group/tab relative flex h-8 items-center rounded-t-md border border-b-0 border-transparent text-[0.8125rem]",
            tab.id === activeId
              ? "-mb-px border-border bg-card text-foreground"
              : "text-muted-foreground hover:text-foreground",
          )}
        >
          <button
            type="button"
            role="tab"
            aria-selected={tab.id === activeId}
            class="flex h-full items-center gap-1.5 ps-3 pe-1"
            onclick={() => (activeId = tab.id)}
          >
            {#if tab.running}<LoaderCircle class="size-3.5 animate-spin" />{/if}
            {tab.title}
          </button>
          <button
            type="button"
            class="me-1 grid size-5 place-items-center rounded opacity-0 group-hover/tab:opacity-100 hover:bg-muted focus-visible:opacity-100"
            aria-label={`Close ${tab.title}`}
            onclick={() => closeTab(tab.id)}
          >
            <X class="size-3" />
          </button>
        </div>
      {/each}
      <button
        type="button"
        class="mb-1 grid size-7 place-items-center rounded-md text-muted-foreground hover:bg-muted hover:text-foreground"
        aria-label="New query tab"
        onclick={() => addTab()}
      >
        <Plus class="size-4" />
      </button>
    </div>

    {#key activeId}
      <SpydqlEditor
        bind:value={active.text}
        label="SpydQL statement"
        placeholder="orders | where amount > 100 | take 25"
        onRun={() => run()}
        class="h-52 min-h-28 resize-y overflow-hidden"
      />
    {/key}

    <div class="flex items-center gap-2 border-t px-3 py-2">
      <div class="flex">
        {#if active.running}
          <Button size="sm" variant="destructive" class="h-8" onclick={cancel}>
            <Square />Cancel
          </Button>
        {:else}
          <Button size="sm" class="h-8 rounded-e-none" onclick={() => run()}><Play />Run</Button>
          <DropdownMenu.Root>
            <DropdownMenu.Trigger>
              {#snippet child({ props })}
                <Button
                  {...props}
                  size="sm"
                  class="h-8 rounded-s-none border-s border-primary-foreground/20 px-2"
                  aria-label="More run options"
                >
                  <ChevronDown />
                </Button>
              {/snippet}
            </DropdownMenu.Trigger>
            <DropdownMenu.Content align="start" class="w-48">
              <DropdownMenu.Item onSelect={() => run("explain")}>Explain plan</DropdownMenu.Item>
              <DropdownMenu.Item onSelect={() => run("analyze")}>Explain and run</DropdownMenu.Item>
            </DropdownMenu.Content>
          </DropdownMenu.Root>
        {/if}
      </div>
      <span class="hidden items-center gap-1 text-xs text-muted-foreground sm:flex">
        <Kbd>{isMac ? "⌘" : "Ctrl"}</Kbd><Kbd>↵</Kbd> to run
      </span>
      <Popover.Root>
        <Popover.Trigger>
          {#snippet child({ props })}
            <Button {...props} variant="ghost" size="sm" class="ms-auto h-8 text-muted-foreground">
              <Braces />Parameters{#if active.parameters.trim()}<span
                  class="size-1.5 rounded-full bg-primary"
                ></span>{/if}
            </Button>
          {/snippet}
        </Popover.Trigger>
        <Popover.Content align="end" class="w-80">
          <div class="grid gap-2">
            <p class="text-sm font-medium">Parameters</p>
            <p class="text-xs text-muted-foreground">
              A JSON array. The first value fills <code class="font-mono">$1</code>, the second
              <code class="font-mono">$2</code>.
            </p>
            <Textarea
              bind:value={active.parameters}
              rows={3}
              class="font-mono text-xs"
              spellcheck={false}
              placeholder={PARAMS_EXAMPLE}
            />
          </div>
        </Popover.Content>
      </Popover.Root>
    </div>
  </div>

  <div class="flex min-h-0 flex-1 flex-col gap-2">
    {#if active.error}
      <div
        class="flex gap-2 rounded-lg border border-destructive/30 bg-danger-soft px-4 py-3 text-[0.8125rem] text-destructive"
        role="alert"
      >
        <OctagonX class="mt-0.5 size-4 shrink-0" />
        <div>
          <p class="font-medium">The statement failed</p>
          <p class="mt-0.5 font-mono text-xs break-words whitespace-pre-wrap">{active.error}</p>
        </div>
      </div>
    {:else if active.result}
      {@const result = active.result}
      <div class="flex items-center gap-3">
        <p class="flex items-center gap-1.5 text-[0.8125rem] text-muted-foreground">
          <CircleCheck class="size-4 text-success" />
          {#if result.columns.length}
            <span class="tabular font-medium text-foreground">
              {formatNumber(result.rows.length)}
            </span> rows
          {:else}
            <span class="text-foreground">
              {result.message ?? `${formatNumber(result.affected)} affected`}
            </span>
          {/if}
          <span class="text-subtle">·</span><span class="tabular">
            {formatDuration(result.elapsed_ms)}
          </span>
        </p>
        {#if result.columns.length}
          <div class="ms-auto flex items-center gap-2">
            <Tabs.Root bind:value={resultView}>
              <Tabs.List class="h-8">
                <Tabs.Trigger value="table" class="text-xs">Table</Tabs.Trigger>
                <Tabs.Trigger value="json" class="text-xs">JSON</Tabs.Trigger>
              </Tabs.List>
            </Tabs.Root>
            <DropdownMenu.Root>
              <DropdownMenu.Trigger>
                {#snippet child({ props })}
                  <Button {...props} variant="outline" size="sm" class="h-8">
                    <Download />Export
                  </Button>
                {/snippet}
              </DropdownMenu.Trigger>
              <DropdownMenu.Content align="end" class="w-36">
                <DropdownMenu.Item onSelect={() => exportResult("csv")}>CSV</DropdownMenu.Item>
                <DropdownMenu.Item onSelect={() => exportResult("json")}>JSON</DropdownMenu.Item>
              </DropdownMenu.Content>
            </DropdownMenu.Root>
          </div>
        {/if}
      </div>
      {#if result.columns.length}
        {#if resultView === "table"}
          <div class="flex min-h-96 flex-1 flex-col">
            <LocalGrid
              label="Query results"
              {columns}
              {rows}
              rowKey={(_, index) => String(index)}
            />
          </div>
        {:else}
          <pre
            class="min-h-0 flex-1 overflow-auto rounded-lg border bg-card p-4 font-mono text-xs shadow-panel">{json}</pre>
        {/if}
      {/if}
    {:else}
      <div class="grid flex-1 place-items-center rounded-lg border border-dashed py-12">
        <EmptyState
          icon={SquareTerminal}
          title="Run a statement to see results"
          description="Results appear here as a table you can sort, filter, and export."
        />
      </div>
    {/if}
  </div>
</div>

<Sheet.Root bind:open={historyOpen}>
  <Sheet.Content class="flex w-full flex-col gap-0 p-0 sm:max-w-md">
    <Sheet.Header class="border-b px-5 py-4">
      <Sheet.Title>History</Sheet.Title>
      <Sheet.Description>Statements run on {auth.database} from this browser.</Sheet.Description>
    </Sheet.Header>
    <ul class="flex-1 divide-y overflow-y-auto">
      {#each history as entry (entry.at)}
        <li>
          <button
            type="button"
            class="w-full px-5 py-3 text-left hover:bg-muted/60"
            onclick={() => {
              active.text = entry.text;
              historyOpen = false;
            }}
          >
            <p class="line-clamp-3 font-mono text-xs whitespace-pre-wrap">{entry.text}</p>
            <p class="mt-1.5 flex items-center gap-1.5 text-xs text-muted-foreground">
              {#if entry.ok}<CircleCheck class="size-3.5 text-success" />Succeeded{:else}<OctagonX
                  class="size-3.5 text-destructive"
                />Failed{/if}
              <span class="text-subtle">·</span>{relative(entry.at)}
              {#if entry.elapsed !== null}<span class="text-subtle">·</span><span class="tabular">
                  {formatDuration(entry.elapsed)}
                </span>{/if}
            </p>
          </button>
        </li>
      {:else}
        <li class="px-5 py-10 text-center text-sm text-muted-foreground">No statements yet.</li>
      {/each}
    </ul>
  </Sheet.Content>
</Sheet.Root>
