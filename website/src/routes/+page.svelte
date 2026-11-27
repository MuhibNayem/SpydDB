<script lang="ts">
  import Activity from '@lucide/svelte/icons/activity';
  import ArrowRight from '@lucide/svelte/icons/arrow-right';
  import BookOpen from '@lucide/svelte/icons/book-open';
  import Cable from '@lucide/svelte/icons/cable';
  import Check from '@lucide/svelte/icons/check';
  import Copy from '@lucide/svelte/icons/copy';
  import Cpu from '@lucide/svelte/icons/cpu';
  import Database from '@lucide/svelte/icons/database';
  import FileCode from '@lucide/svelte/icons/file-code';
  import Layers from '@lucide/svelte/icons/layers';
  import Search from '@lucide/svelte/icons/search';
  import ShieldCheck from '@lucide/svelte/icons/shield-check';
  import Terminal from '@lucide/svelte/icons/terminal';
  import Workflow from '@lucide/svelte/icons/workflow';
  import Badge from '$lib/components/ui/badge/Badge.svelte';
  import Button from '$lib/components/ui/button/Button.svelte';
  import Card from '$lib/components/ui/card/Card.svelte';
  import CodeTabs from '$lib/components/ui/tabs/CodeTabs.svelte';
  import homeSnippets from '$lib/generated/home-snippets.json';
  import manifest from '$lib/generated/manifest.json';

  const dockerCmd = 'docker run -d --name spyddb -p 5433:5433 -p 5432:5432 -p 8080:8080 nayem7663/spyddb:1.0.0-rc.1';
  let dockerCopied = $state(false);

  async function copyDocker() {
    try {
      await navigator.clipboard.writeText(dockerCmd);
      dockerCopied = true;
      setTimeout(() => (dockerCopied = false), 1600);
    } catch {
      // ignore clipboard errors
    }
  }

  const capabilities = [
    {
      title: 'Multi-Model ACID Core & 28+ Types',
      desc: 'B+ tree rows, PAX columnar segments, schemaless JSON documents, composites, ranges, inet/cidr, arrays, and enums under one MVCC/SSI snapshot.',
      href: '/docs/advanced-data-types',
      icon: Layers,
    },
    {
      title: 'Procedures, PL/pgSQL, WASM & Triggers',
      desc: 'Transactional stored procedures in SpydQL or PL/pgSQL with OUT/INOUT params, savepoints, fuel-metered WebAssembly UDFs, UDAs, and triggers.',
      href: '/docs/procedures-and-plpgsql',
      icon: Workflow,
    },
    {
      title: 'Property Graph, Walk & Cypher',
      desc: 'Adjacency graph indexes, 10 built-in graph algorithms (PageRank, Dijkstra, SCC, Brandes, communities), 6 SQL graph TVFs, and Cypher MATCH.',
      href: '/docs/graph-and-cypher',
      icon: Database,
    },
    {
      title: 'Windows, Rollups, ML & Cranelift JIT',
      desc: 'Partitioned window frames with disk spill, ROLLUP/CUBE/GROUPING SETS, HyperLogLog/t-digest sketches, ml_train, and native Cranelift JIT.',
      href: '/docs/window-and-advanced-queries',
      icon: Cpu,
    },
    {
      title: 'Hybrid Search, Vector & Geo Retrieval',
      desc: 'Combine nearest() exact vector search, transactional BM25 full-text highlights, geo_within(), RRF fusion, and ml_score() in one pipeline.',
      href: '/docs/vector-geo-ml-graph',
      icon: Search,
    },
    {
      title: 'Lakehouse & External Federation',
      desc: 'Query Delta Lake, Apache Iceberg, Hudi, Parquet, CSV, JSON/NDJSON, S3 objects, HTTPS feeds, and Kafka streams with fail-closed validation.',
      href: '/docs/external-tables-and-lakehouse',
      icon: BookOpen,
    },
    {
      title: 'Zero-Trust Security, SSRF & Seccomp',
      desc: 'Deny-by-default RBAC, row policies, field masks, AES-256-GCM-SIV encryption, DNS-rebinding SSRF defense, TLS pinning, and Linux seccomp.',
      href: '/docs/security-rbac',
      icon: ShieldCheck,
    },
    {
      title: 'OTLP APM, Synthetics & SLOs',
      desc: 'Ingest OpenTelemetry traces, metrics, and logs over HTTP/gRPC. Run scheduled synthetic probes, error budgets, webhooks, and PagerDuty alerts.',
      href: '/docs/observability-apm',
      icon: Activity,
    },
    {
      title: 'PGWire, gRPC, Multi-Raft & K8s Operator',
      desc: 'Speak PGWire (:5432), binary SPD2 (:5433), HTTPS & HTTP/2 gRPC alongside Multi-Raft clusters, PITR restore, spyd-balancer, and SpydDbCluster CRD.',
      href: '/docs/grpc-api',
      icon: Cable,
    },
  ];

  const studioWorkspaces = [
    { name: 'Explore', desc: 'Browse records & inline expressions' },
    { name: 'Schema', desc: 'Typed fields, storage modes & indexes' },
    { name: 'Search', desc: 'Ranked BM25 hits & collection facets' },
    { name: 'Query', desc: 'CodeMirror SpydQL editor & profiler' },
    { name: 'Security', desc: 'Roles, row filters, masks & audit verification' },
    { name: 'Monitor', desc: 'Live throughput, WAL & buffer pool health' },
    { name: 'APM', desc: 'Service maps, trace waterfalls & Web Vitals' },
    { name: 'Alerts', desc: 'SLO error budgets & webhook/Slack rules' },
  ];

  const drivers = [
    { lang: 'Rust', pkg: 'spyd-rust-driver · Sync + Tokio Async ORM', href: '/docs/sdks/rust' },
    { lang: 'Python', pkg: 'spyddb==0.1.2 · Sync + asyncio ORM', href: '/docs/sdks/python' },
    { lang: 'TypeScript', pkg: 'spyddb · bigint + ORM + Pool', href: '/docs/sdks/typescript' },
    { lang: 'Java 21+', pkg: 'spyddb-client · Virtual Threads + ORM', href: '/docs/sdks/java' },
    { lang: 'Java JDBC', pkg: 'spyddb-jdbc · pgwire TLS + HikariCP', href: '/docs/sdks/jdbc' },
    { lang: 'Go', pkg: 'spyddb-go · Zero cgo SPD2 Pool', href: '/docs/sdks/go' },
    { lang: 'C', pkg: 'spyddb.h · OpenSSL TLS + Tx', href: '/docs/sdks/c' },
    { lang: 'C++17', pkg: 'spyddb.hpp · Header-only RAII', href: '/docs/sdks/cpp' },
    { lang: '.NET 8 / C#', pkg: 'SpydDb.Client · ulong / Int128', href: '/docs/sdks/dotnet' },
    { lang: 'PHP 8.1+', pkg: 'spyddb/spyddb · Strict SPD2 + Pool', href: '/docs/sdks/php' },
    { lang: 'Ruby 3.1+', pkg: 'spyddb · Arbitrary-precision U64', href: '/docs/sdks/ruby' },
    { lang: 'ODBC', pkg: 'libspydodbc.so · BI & pyodbc', href: '/docs/sdks/odbc' },
  ];
</script>

<svelte:head>
  <title>SpydDB Documentation · One Rust Engine. Zero Sidecars.</title>
</svelte:head>

<!-- Hero Section -->
<section class="relative overflow-hidden border-b border-border/80">
  <div class="hero-backdrop pointer-events-none absolute inset-0" aria-hidden="true"></div>

  <div class="relative mx-auto max-w-[1200px] px-4 pt-16 pb-16 sm:px-6 lg:px-8 lg:pt-22 lg:pb-20">
    <div class="mx-auto max-w-3xl text-center">
      <div class="mb-5 flex flex-wrap items-center justify-center gap-2">
        <Badge variant="info" class="font-mono text-xs">
          <span>Release v1.0.0-rc.1</span>
        </Badge>
        <Badge variant="outline" class="text-xs">
          <span>12 Official SDKs · {manifest.totalDocs} Complete Guides</span>
        </Badge>
      </div>

      <h1 class="text-4xl font-bold tracking-tight text-foreground sm:text-5xl lg:text-6xl">
        One Rust engine. <span class="text-primary">Zero sidecars.</span>
      </h1>

      <p class="mx-auto mt-5 max-w-2xl text-base leading-relaxed text-muted-foreground sm:text-lg">
        Replace separate operational silos with a single transactional engine: OLTP rows,
        PAX columnar analytics, BM25 full-text search, exact vector &amp; graph retrieval, stored procedures &amp; WebAssembly UDFs,
        lakehouse federation, OpenTelemetry APM, and an embedded Web Studio.
      </p>

      <div class="mt-8 flex flex-wrap items-center justify-center gap-3">
        <Button href="/docs/getting-started" size="lg">
          <span>Quick Start Guide</span>
          <ArrowRight class="size-4" />
        </Button>
        <Button href="/docs/api-reference" variant="outline" size="lg">
          <FileCode class="size-4" />
          <span>HTTP API Explorer</span>
        </Button>
        <Button href="/docs/sdks/overview" variant="secondary" size="lg">
          <Database class="size-4" />
          <span>All 12 SDKs</span>
        </Button>
      </div>

      <!-- Copyable Docker One-Liner (scrollable cleanly, never mid-port truncated) -->
      <div class="mx-auto mt-7 flex max-w-3xl items-center justify-between gap-3 rounded-xl border border-border bg-card/95 px-4 py-2.5 text-left shadow-xs backdrop-blur-xs">
        <div class="flex min-w-0 flex-1 items-center gap-2.5 overflow-x-auto">
          <Terminal class="size-4 shrink-0 text-primary" />
          <code class="whitespace-nowrap font-mono text-xs text-foreground sm:text-[13px]">{dockerCmd}</code>
        </div>
        <button
          type="button"
          onclick={copyDocker}
          class="inline-flex shrink-0 cursor-pointer items-center gap-1.5 rounded-md border border-border bg-muted/60 px-2.5 py-1 text-xs font-medium text-foreground hover:border-primary/40 hover:bg-accent"
        >
          {#if dockerCopied}
            <Check class="size-3.5 text-[var(--success)]" />
            <span class="text-[var(--success)]">Copied</span>
          {:else}
            <Copy class="size-3.5" />
            <span>Copy</span>
          {/if}
        </button>
      </div>
    </div>

    <!-- Interactive Multi-Protocol / Multi-SDK Code Switcher -->
    <div class="mx-auto mt-12 max-w-4xl">
      <CodeTabs items={homeSnippets} defaultValue="spydql" />
    </div>
  </div>
</section>

<!-- Capabilities Grid -->
<section class="mx-auto max-w-[1200px] px-4 py-16 sm:px-6 lg:px-8">
  <div class="mb-10 max-w-2xl">
    <h2 class="text-2xl font-bold tracking-tight text-foreground sm:text-3xl">
      Everything integrated around one snapshot model
    </h2>
    <p class="mt-2.5 text-sm leading-relaxed text-muted-foreground sm:text-base">
      Every query path — SpydQL, SQL over PostgreSQL wire, HTTPS/gRPC, Native SDKs, and Web Studio — enforces identical ACID/MVCC isolation, RBAC rules, row filters, and audit logging.
    </p>
  </div>

  <div class="grid gap-5 md:grid-cols-2 lg:grid-cols-3">
    {#each capabilities as cap (cap.title)}
      {@const Icon = cap.icon}
      <a href={cap.href} class="group block">
        <Card class="flex h-full flex-col justify-between p-6 transition-all group-hover:border-primary/40 group-hover:shadow-[var(--shadow-float)]">
          <div>
            <div class="mb-4 inline-flex size-10 items-center justify-center rounded-lg border border-primary/20 bg-[var(--info-soft)] text-primary">
              <Icon class="size-5" />
            </div>
            <h3 class="text-base font-semibold tracking-tight text-foreground">{cap.title}</h3>
            <p class="mt-2 text-sm leading-relaxed text-muted-foreground">{cap.desc}</p>
          </div>
          <div class="mt-5 flex items-center gap-1.5 text-xs font-medium text-primary">
            <span>Read manual</span>
            <ArrowRight class="size-3.5 transition-transform group-hover:translate-x-0.5" />
          </div>
        </Card>
      </a>
    {/each}
  </div>
</section>

<!-- Embedded Studio Spotlight + All 12 Official SDKs -->
<section class="border-t border-border/80 bg-muted/35">
  <div class="mx-auto grid max-w-[1200px] gap-8 px-4 py-16 sm:px-6 lg:grid-cols-12 lg:px-8">
    <div class="lg:col-span-6">
      <Card class="flex h-full flex-col justify-between p-6 sm:p-7">
        <div>
          <div class="flex flex-wrap items-center justify-between gap-2">
            <Badge variant="success">Compiled Into spyd-server</Badge>
            <span class="font-mono text-xs text-muted-foreground">/studio · Strict CSP</span>
          </div>
          <h2 class="mt-4 text-2xl font-bold tracking-tight text-foreground">
            Embedded Web Studio included out of the box
          </h2>
          <p class="mt-2 text-sm leading-relaxed text-muted-foreground">
            Browse schemas, run BM25 search, profile SpydQL queries, configure RBAC &amp; field masks, and inspect distributed OpenTelemetry traces and SLO burn rates with zero extra containers.
          </p>

          <div class="mt-6 grid gap-2.5 sm:grid-cols-2">
            {#each studioWorkspaces as ws (ws.name)}
              <div class="rounded-lg border border-border bg-muted/45 px-3.5 py-2.5">
                <div class="text-xs font-semibold text-foreground">{ws.name}</div>
                <div class="mt-0.5 text-xs text-muted-foreground">{ws.desc}</div>
              </div>
            {/each}
          </div>
        </div>

        <div class="mt-6">
          <Button href="/docs/studio" variant="outline" size="sm">
            <span>Studio Documentation</span>
            <ArrowRight class="size-3.5" />
          </Button>
        </div>
      </Card>
    </div>

    <div class="lg:col-span-6">
      <Card class="flex h-full flex-col justify-between p-6 sm:p-7">
        <div>
          <Badge variant="secondary">SpydWire SPD2 + PostgreSQL v3 + ODBC</Badge>
          <h2 class="mt-4 text-2xl font-bold tracking-tight text-foreground">
            Twelve official SDKs &amp; drivers
          </h2>
          <p class="mt-2 text-sm leading-relaxed text-muted-foreground">
            Full scenario examples for connections, TLS/mTLS, SCRAM, CRUD, prepared statements, transactions, pooling, and ORMs across every language.
          </p>

          <div class="mt-5 grid grid-cols-2 gap-2.5 sm:grid-cols-3">
            {#each drivers as d (d.lang)}
              <a
                href={d.href}
                class="group rounded-lg border border-border bg-muted/40 px-3 py-2 transition-colors hover:border-primary/40 hover:bg-accent/60"
              >
                <div class="text-xs font-semibold text-foreground group-hover:text-primary">{d.lang}</div>
                <div class="truncate font-mono text-[10.5px] text-muted-foreground">{d.pkg}</div>
              </a>
            {/each}
          </div>
        </div>

        <div class="mt-6">
          <Button href="/docs/sdks/overview" variant="outline" size="sm">
            <span>Compare All 12 SDKs</span>
            <ArrowRight class="size-3.5" />
          </Button>
        </div>
      </Card>
    </div>
  </div>
</section>

<!-- Clean Documentation Footer -->
<footer class="border-t border-border bg-card">
  <div class="mx-auto flex max-w-[1200px] flex-col items-start justify-between gap-6 px-4 py-10 text-sm sm:flex-row sm:items-center sm:px-6 lg:px-8">
    <div class="flex items-center gap-3">
      <img src="/icon.svg" alt="SpydDB" class="size-6" />
      <div>
        <div class="font-semibold text-foreground">SpydDB Developer Manual</div>
        <div class="text-xs text-muted-foreground">v1.0.0-rc.1 · Complete Knowledge Base, SDKs &amp; API Reference</div>
      </div>
    </div>

    <div class="flex flex-wrap items-center gap-5 text-xs font-medium text-muted-foreground">
      <a href="/docs/getting-started" class="inline-flex items-center gap-1 hover:text-foreground">
        <BookOpen class="size-3.5" /> Quick Start
      </a>
      <a href="/docs/spydql-overview" class="hover:text-foreground">SpydQL</a>
      <a href="/docs/sdks/overview" class="hover:text-foreground">SDKs</a>
      <a href="/docs/api-reference" class="hover:text-foreground">OpenAPI</a>
      <a href="/docs/security-rbac" class="hover:text-foreground">Security</a>
      <a href="/docs/operations" class="hover:text-foreground">Operations</a>
    </div>
  </div>
</footer>
