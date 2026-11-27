<script lang="ts">
  import ArrowLeft from '@lucide/svelte/icons/arrow-left';
  import ArrowRight from '@lucide/svelte/icons/arrow-right';
  import ChevronRight from '@lucide/svelte/icons/chevron-right';
  import Lock from '@lucide/svelte/icons/lock';
  import Search from '@lucide/svelte/icons/search';
  import Server from '@lucide/svelte/icons/server';
  import Badge from '$lib/components/ui/badge/Badge.svelte';
  import ApiEndpointAccordion, { type ApiEndpoint } from '$lib/components/ui/accordion/ApiEndpointAccordion.svelte';
  import TableOfContents from '$lib/components/TableOfContents.svelte';
  import openapi from '$lib/generated/openapi.json';

  const allEndpoints = openapi.endpoints as ApiEndpoint[];
  const baseUrl = openapi.servers?.[0]?.url ?? 'https://localhost:8080';
  const categories = openapi.categories ?? ['All'];

  let categoryFilter = $state<string>('All');
  let methodFilter = $state<string>('ALL');
  let filterText = $state('');

  const methods = ['ALL', 'GET', 'POST', 'PUT', 'DELETE'];

  let filtered = $derived(
    allEndpoints.filter((ep) => {
      if (categoryFilter !== 'All' && ep.category !== categoryFilter) return false;
      if (methodFilter !== 'ALL' && ep.method !== methodFilter) return false;
      const q = filterText.trim().toLowerCase();
      if (!q) return true;
      return (
        ep.path.toLowerCase().includes(q) ||
        ep.summary.toLowerCase().includes(q) ||
        ep.category.toLowerCase().includes(q) ||
        ep.id.toLowerCase().includes(q)
      );
    }),
  );

  const toc = [
    { id: 'overview', text: 'Overview', level: 2 },
    { id: 'endpoints', text: 'HTTP Endpoints', level: 2 },
    { id: 'schemas', text: 'Component Schemas', level: 2 },
  ];

  const schemaNames = Object.keys(openapi.schemas ?? {});
</script>

<svelte:head>
  <title>OpenAPI HTTP Reference · SpydDB Docs</title>
  <meta
    name="description"
    content="Complete interactive OpenAPI 3.1 reference across Query, Search, OTLP APM, Alerting, Cluster, Replication, and Admin HTTP routes."
  />
</svelte:head>

<div class="flex gap-8">
  <div class="min-w-0 flex-1 max-w-[820px]">
    <nav class="mb-4 flex items-center gap-1.5 text-xs text-muted-foreground" aria-label="Breadcrumb">
      <a href="/docs/getting-started" class="hover:text-foreground">Docs</a>
      <ChevronRight class="size-3.5" />
      <span>Protocols & HTTP API</span>
      <ChevronRight class="size-3.5" />
      <span class="font-medium text-foreground">OpenAPI Explorer</span>
    </nav>

    <header id="overview" class="mb-8 scroll-mt-24 border-b border-border pb-6">
      <div class="flex flex-wrap items-center gap-2.5">
        <h1 class="text-3xl font-bold tracking-tight text-foreground sm:text-4xl">
          SpydDB HTTP &amp; REST API Reference
        </h1>
        <Badge variant="info" class="font-mono text-xs">OpenAPI 3.1</Badge>
      </div>
      <p class="mt-3 text-base leading-relaxed text-muted-foreground">
        Authenticated HTTP/1.1 surface across SpydQL execution, prepared statements, BM25 search, OpenTelemetry ingestion, alerting/SLOs, Multi-Raft clustering, WAL streaming replication, and online backups. All routes require Bearer auth except <code class="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">GET /v1/health</code> and auth discovery.
      </p>

      <div class="mt-5 grid gap-3 sm:grid-cols-2">
        <div class="flex items-center gap-3 rounded-xl border border-border bg-card p-3.5 shadow-xs">
          <Server class="size-4 shrink-0 text-primary" />
          <div class="min-w-0">
            <div class="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">Base URL</div>
            <div class="truncate font-mono text-xs font-medium text-foreground">{baseUrl}</div>
          </div>
        </div>
        <div class="flex items-center gap-3 rounded-xl border border-border bg-card p-3.5 shadow-xs">
          <Lock class="size-4 shrink-0 text-primary" />
          <div class="min-w-0">
            <div class="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">Authentication &amp; Database Routing</div>
            <div class="truncate font-mono text-xs font-medium text-foreground">Authorization: Bearer &lt;token&gt;</div>
          </div>
        </div>
      </div>
    </header>

    <section id="endpoints" class="scroll-mt-24">
      <div class="mb-4 flex flex-col justify-between gap-3 sm:flex-row sm:items-center">
        <h2 class="text-xl font-semibold tracking-tight text-foreground">
          HTTP Endpoints <span class="ml-1 text-sm font-normal text-muted-foreground">({filtered.length})</span>
        </h2>

        <div class="flex flex-wrap items-center gap-2">
          <div class="relative">
            <Search class="pointer-events-none absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2 text-muted-foreground" />
            <input
              bind:value={filterText}
              type="text"
              placeholder="Filter endpoints..."
              class="h-8 w-44 rounded-lg border border-border bg-card pr-2.5 pl-8 text-xs text-foreground placeholder:text-muted-foreground focus:border-primary focus:outline-none"
              aria-label="Filter API endpoints"
            />
          </div>

          <div class="flex items-center rounded-lg border border-border bg-muted/60 p-0.5">
            {#each methods as m (m)}
              <button
                type="button"
                onclick={() => (methodFilter = m)}
                class={`cursor-pointer rounded-md px-2 py-1 font-mono text-[11px] font-medium ${
                  methodFilter === m
                    ? 'bg-card text-foreground shadow-xs'
                    : 'text-muted-foreground hover:text-foreground'
                }`}
              >
                {m}
              </button>
            {/each}
          </div>
        </div>
      </div>

      <!-- Category Filter Pills -->
      <div class="mb-5 flex flex-wrap items-center gap-1.5">
        {#each categories as cat (cat)}
          <button
            type="button"
            onclick={() => (categoryFilter = cat)}
            class={`cursor-pointer rounded-full border px-3 py-1 text-xs font-medium ${
              categoryFilter === cat
                ? 'border-primary/40 bg-[var(--info-soft)] text-[var(--info)]'
                : 'border-border bg-card text-muted-foreground hover:text-foreground'
            }`}
          >
            {cat}
          </button>
        {/each}
      </div>

      <ApiEndpointAccordion endpoints={filtered} {baseUrl} />
    </section>

    <section id="schemas" class="mt-12 scroll-mt-24">
      <h2 class="mb-4 text-xl font-semibold tracking-tight text-foreground">
        Component Schemas <span class="ml-1 text-sm font-normal text-muted-foreground">({schemaNames.length})</span>
      </h2>
      <div class="grid gap-4 sm:grid-cols-2">
        {#each schemaNames as name (name)}
          {@const schema = (openapi.schemas as Record<string, unknown>)[name]}
          <div class="overflow-hidden rounded-xl border border-border bg-card shadow-xs">
            <div class="border-b border-border bg-muted/50 px-4 py-2 font-mono text-xs font-semibold text-foreground">
              {name}
            </div>
            <pre class="max-h-56 overflow-auto p-3.5 font-mono text-[11.5px] leading-relaxed text-muted-foreground"><code>{JSON.stringify(schema, null, 2)}</code></pre>
          </div>
        {/each}
      </div>
    </section>

    <footer class="mt-14 grid gap-4 border-t border-border pt-6 sm:grid-cols-2">
      <a
        href="/docs/http-api"
        class="group flex flex-col justify-between rounded-xl border border-border bg-card p-4 transition-colors hover:border-primary/40 hover:bg-muted/30"
      >
        <span class="flex items-center gap-1.5 text-xs text-muted-foreground">
          <ArrowLeft class="size-3.5 transition-transform group-hover:-translate-x-0.5" />
          <span>Previous · Protocols &amp; HTTP API</span>
        </span>
        <span class="mt-1.5 text-sm font-semibold text-foreground">HTTP JSON &amp; REST Guide</span>
      </a>
      <a
        href="/docs/sdks/overview"
        class="group flex flex-col items-end justify-between rounded-xl border border-border bg-card p-4 text-right transition-colors hover:border-primary/40 hover:bg-muted/30"
      >
        <span class="flex items-center gap-1.5 text-xs text-muted-foreground">
          <span>Next · Official SDKs (12 Languages)</span>
          <ArrowRight class="size-3.5 transition-transform group-hover:translate-x-0.5" />
        </span>
        <span class="mt-1.5 text-sm font-semibold text-foreground">All SDKs Overview</span>
      </a>
    </footer>
  </div>

  <TableOfContents headings={toc} />
</div>
