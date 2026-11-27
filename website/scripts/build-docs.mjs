import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import GithubSlugger from 'github-slugger';
import yaml from 'js-yaml';
import { Marked } from 'marked';
import { createHighlighter } from 'shiki';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const WEBSITE_ROOT = path.resolve(__dirname, '..');
const REPO_ROOT = path.resolve(WEBSITE_ROOT, '..');
const CONTENT_ROOT = path.join(WEBSITE_ROOT, 'content');
const OUT_ROOT = path.join(WEBSITE_ROOT, 'src', 'lib', 'generated');
const DOCS_OUT = path.join(OUT_ROOT, 'docs');

fs.rmSync(DOCS_OUT, { recursive: true, force: true });
fs.mkdirSync(DOCS_OUT, { recursive: true });

const SECTIONS = [
  {
    id: 'getting-started',
    title: 'Getting Started',
    icon: 'Rocket',
    items: [
      {
        slug: 'getting-started',
        title: 'Quick Start',
        description: 'Start SpydDB 1.0.0-rc.1 in seconds via Docker, CLI, or official SDKs and run your first multi-model query.',
        contentFile: 'getting-started/quick-start.md',
      },
      {
        slug: 'installation',
        title: 'Installation & Configuration',
        description: 'Docker Compose deployment, native archives, OpenSSL TLS setup, and full server.json reference.',
        contentFile: 'getting-started/installation.md',
      },
      {
        slug: 'concepts',
        title: 'Architecture & Core Concepts',
        description: 'Unified ACID/MVCC + SSI transactions, row/columnar/schemaless storage, multi-tenancy, and protocol selection.',
        contentFile: 'getting-started/concepts.md',
      },
      {
        slug: 'studio',
        title: 'Embedded Web Studio',
        description: 'Built-in 8-workspace operations console compiled straight into spyd-server at /studio.',
        contentFile: 'getting-started/studio.md',
      },
      {
        slug: 'cli-and-desktop',
        title: 'CLI & Desktop Studio',
        description: 'Run interactive queries, administer Raft clusters, manage keys and backups with spyd CLI and SpydStudio.',
        contentFile: 'getting-started/cli-and-desktop.md',
      },
    ],
  },
  {
    id: 'spydql',
    title: 'SpydQL & Data Modeling',
    icon: 'Terminal',
    items: [
      {
        slug: 'spydql-overview',
        title: 'SpydQL Overview',
        description: 'Composable pipeline stages, CTEs, joins, scalar functions, positional parameters, and query profiling.',
        contentFile: 'spydql/overview.md',
      },
      {
        slug: 'schemas-and-types',
        title: 'Schemas, Types & Indexes',
        description: '24+ built-in types, constraints, hybrid row/columnar storage, BM25, HNSW, R-Tree, and blind indexes.',
        contentFile: 'spydql/schemas-and-types.md',
      },
      {
        slug: 'crud-and-transactions',
        title: 'CRUD & ACID Transactions',
        description: 'Inserts, updates, upserts, deletes, joins, SSI transactions, locking reads, and balance_delta ledgers.',
        contentFile: 'spydql/crud-and-transactions.md',
      },
      {
        slug: 'analytics-and-columnar',
        title: 'Analytics, Columnar & Tiering',
        description: 'PAX columnar scans, approximate HyperLogLog/quantile sketches, continuous aggregates, hot/cold tiering, and S3 archives.',
        contentFile: 'spydql/analytics-and-columnar.md',
      },
      {
        slug: 'fulltext-search',
        title: 'Full-Text BM25 Search',
        description: 'Transactional BM25 full-text indexes, match() filters, /v1/search highlights, suggest, and cross-cluster search.',
        contentFile: 'spydql/fulltext-search.md',
      },
      {
        slug: 'vector-geo-ml-graph',
        title: 'Vector, Spatial, ML & Graph',
        description: 'HNSW vector search, R-Tree geo queries, 4-model omni queries, in-engine ML scoring/training, and graph edges.',
        contentFile: 'spydql/vector-geo-ml-graph.md',
      },
      {
        slug: 'streaming-and-cdc',
        title: 'Change Streams & Pipelines',
        description: 'Durable CDC change streams, ILM data streams, scheduled transforms, Kafka ingestion pipelines, and logical slots.',
        contentFile: 'spydql/streaming-and-cdc.md',
      },
      {
        slug: 'spydql-functions',
        title: 'Built-in Functions Reference',
        description: 'Complete catalog of string, math, temporal, vector, geo, JSON, HSTORE, range, array, IP/CIDR, and ML scoring functions.',
        contentFile: 'spydql/builtin-functions.md',
      },
      {
        slug: 'window-and-advanced-queries',
        title: 'Window Functions, Rollups & JIT',
        description: 'Analytical window partitions and frames, GROUPING SETS / ROLLUP / CUBE, UNNEST, hyperloglog/t-digest sketches, and LLVM/Cranelift JIT.',
        contentFile: 'spydql/window-and-advanced-queries.md',
      },
      {
        slug: 'graph-and-cypher',
        title: 'Property Graph, Walk & Cypher',
        description: 'Graph adjacency indexes, 10 native graph pipeline algorithms, SQL graph TVFs, and Cypher / GQL MATCH pattern queries.',
        contentFile: 'spydql/graph-and-cypher.md',
      },
      {
        slug: 'advanced-data-types',
        title: 'Composite, Range, Network & Bit Types',
        description: 'User-defined composite types, enums, typed multi-dimensional arrays, ranges, hstore, xml, inet/cidr/macaddr, bit strings, and exclusion constraints.',
        contentFile: 'spydql/advanced-data-types.md',
      },
      {
        slug: 'external-tables-and-lakehouse',
        title: 'External Tables & Lakehouse Federation',
        description: 'Query local files, S3 objects, HTTP feeds, Delta Lake / Iceberg lakehouse tables, and Kafka streams via Parquet, CSV, JSON, and NDJSON.',
        contentFile: 'spydql/external-tables-and-lakehouse.md',
      },
    ],
  },
  {
    id: 'programmability',
    title: 'Programmability',
    icon: 'Workflow',
    items: [
      {
        slug: 'procedures-and-plpgsql',
        title: 'Stored Procedures & PL/pgSQL',
        description: 'Transactional multi-step procedures in SpydQL or PostgreSQL PL/pgSQL with IN/OUT/INOUT params, cursors, savepoints, and try/catch.',
        contentFile: 'programmability/procedures-and-plpgsql.md',
      },
      {
        slug: 'functions-wasm-aggregates',
        title: 'UDFs, WASM & Custom Aggregates',
        description: 'Scalar and table-valued functions, deterministic sandboxed WebAssembly modules (LANGUAGE wasm), and parallel user-defined aggregates.',
        contentFile: 'programmability/functions-wasm-aggregates.md',
      },
      {
        slug: 'triggers-views-types',
        title: 'Triggers, Views, Sequences & Types',
        description: 'Before/after statement and row triggers, views, materialized views, continuous aggregates, sequences, and custom schema objects.',
        contentFile: 'programmability/triggers-views-types.md',
      },
    ],
  },
  {
    id: 'protocols',
    title: 'Protocols & HTTP API',
    icon: 'Cable',
    items: [
      {
        slug: 'pgwire',
        title: 'PostgreSQL Wire (pgwire)',
        description: 'Connect psql, psycopg, SQLAlchemy, node-postgres, pgx, COPY, cursors, and LISTEN/NOTIFY over port 5432.',
        contentFile: 'protocols/pgwire.md',
      },
      {
        slug: 'spydwire-protocol',
        title: 'SpydWire Protocol (SPD2)',
        description: '12-byte binary frame specification, CRC32C checksums, opcodes, 25 typed value tags, and SCRAM-SHA-256 auth.',
        contentFile: 'protocols/spydwire.md',
      },
      {
        slug: 'http-api',
        title: 'HTTP JSON & REST Guide',
        description: 'Execute SpydQL, prepare statements, stream responses, and manage clusters across curl, JS, Python, Go, and Rust.',
        contentFile: 'protocols/http-api.md',
      },
      {
        slug: 'grpc-api',
        title: 'gRPC Protocol Reference',
        description: 'High-throughput typed RPCs, cancellation, catalog reflection, and native OTLP gRPC ingestion over HTTP/2.',
        contentFile: 'protocols/grpc-api.md',
      },
      {
        slug: 'api-reference',
        title: 'OpenAPI Explorer (All Endpoints)',
        description: 'Interactive reference across Query, Auth, OTLP & APM, Alerting & SLOs, Cluster & Raft, and Online Admin routes.',
        kind: 'openapi',
      },
    ],
  },
  {
    id: 'sdks',
    title: 'Official SDKs (12 Languages)',
    icon: 'Code2',
    items: [
      { slug: 'sdks/overview', title: 'All SDKs Overview', description: 'Compare all 12 official drivers, TLS/mTLS DSN options, type precision guarantees, and full-stack examples.', contentFile: 'sdks/overview.md' },
      { slug: 'sdks/rust', title: 'Rust SDK & ORM', description: 'spyd-rust-driver sync Client/Pool, Tokio async client, spyd_model! macro ORM, and migrations.', contentFile: 'sdks/rust.md' },
      { slug: 'sdks/python', title: 'Python SDK & ORM', description: 'Zero-dependency sync & asyncio drivers, typed Vector/GeoPoint/DecimalParam values, Model ORM, and migrations.', contentFile: 'sdks/python.md' },
      { slug: 'sdks/typescript', title: 'TypeScript & Node.js SDK', description: 'SPD2 + TLS Client & Pool, native bigint fidelity, DecimalParam, ORM query builder, and migrations.', contentFile: 'sdks/typescript.md' },
      { slug: 'sdks/java', title: 'Java 21+ Native SDK & ORM', description: 'Virtual-thread SpydWireClient, SpydAsyncClient, HTTPS SpydClient, and record/POJO ORM.', contentFile: 'sdks/java.md' },
      { slug: 'sdks/jdbc', title: 'Java JDBC Driver', description: 'Drop-in jdbc:spyddb:// driver for HikariCP, Spring Data, JDBI, DataGrip, and DBeaver.', contentFile: 'sdks/jdbc.md' },
      { slug: 'sdks/go', title: 'Go SDK (Zero cgo)', description: 'Pure Go SPD2 + TLS driver, context timeouts, Pool, prepared statements, transactions, and exact Value readers.', contentFile: 'sdks/go.md' },
      { slug: 'sdks/c', title: 'C Driver (spyddb.h)', description: 'OpenSSL TLS C driver with coalesced SPD2 frames, prepared statements, transactions, and cancellation.', contentFile: 'sdks/c.md' },
      { slug: 'sdks/cpp', title: 'C++17 RAII SDK (spyddb.hpp)', description: 'Header-only C++17 RAII wrapper with range-for iteration, std::optional accessors, and move semantics.', contentFile: 'sdks/cpp.md' },
      { slug: 'sdks/dotnet', title: '.NET 8 / C# SDK', description: 'Managed SPD2 driver with ulong/Int128 precision, System.Text.Json document binding, and SpydPool.', contentFile: 'sdks/dotnet.md' },
      { slug: 'sdks/php', title: 'PHP 8.1+ SDK', description: 'Pure PHP streams SPD2 + TLS driver with strict value accessors, prepared statements, and pooling.', contentFile: 'sdks/php.md' },
      { slug: 'sdks/ruby', title: 'Ruby 3.1+ SDK', description: 'Pure Ruby SPD2 + TLS driver with arbitrary-precision Integer U64 decoding, Enumerable results, and pooling.', contentFile: 'sdks/ruby.md' },
      { slug: 'sdks/odbc', title: 'ODBC & BI Connectors', description: 'Build libspydodbc.so for unixODBC, isql, Python pyodbc, Excel, Power BI, and Tableau.', contentFile: 'sdks/odbc.md' },
    ],
  },
  {
    id: 'security',
    title: 'Security & Governance',
    icon: 'ShieldCheck',
    items: [
      { slug: 'security-rbac', title: 'RBAC, Policies, Masks & Audit', description: 'Deny-by-default roles, row filters, role-scoped field masks, ABAC attributes, and SHA-256 hash-chained audit logs.', contentFile: 'security/rbac-policies-audit.md' },
      { slug: 'identity-and-auth', title: 'Identity & Federation', description: 'Bearer tokens, SCRAM-SHA-256, OIDC/SAML SSO, Federated JWTs, LDAP/AD, Kerberos, and mTLS.', contentFile: 'security/identity-and-auth.md' },
      { slug: 'encryption-and-kms', title: 'Encryption & Key Management', description: 'AES-256-GCM-SIV storage encryption, encrypted columns, HMAC blind indexes, and online key rotation.', contentFile: 'security/encryption-and-kms.md' },
      { slug: 'multi-tenancy', title: 'Multi-Tenancy & Quotas', description: 'Physical tenant namespace partitioning, byte/row quotas, and per-workload admission budgets.', contentFile: 'security/multi-tenancy.md' },
      { slug: 'outbound-and-hardening', title: 'SSRF Defense & Server Hardening', description: 'Outbound URL allowlists, SSRF IP blocking, certificate pinning, seccomp, and capability dropping.', contentFile: 'security/outbound-and-hardening.md' },
    ],
  },
  {
    id: 'observability',
    title: 'Observability & APM',
    icon: 'Activity',
    items: [
      { slug: 'observability-apm', title: 'OTLP Ingestion & Full-Stack APM', description: 'Native OpenTelemetry traces, metrics, logs, tail sampling, service maps, flamegraphs, RUM, and synthetics.', contentFile: 'observability/apm-and-otlp.md' },
      { slug: 'alerting-and-slos', title: 'Alerting, SLOs & Webhooks', description: 'Multi-window error budgets, threshold/ML anomaly/burn-rate rules, HMAC webhooks, Slack, and PagerDuty.', contentFile: 'observability/alerting-and-slos.md' },
    ],
  },
  {
    id: 'operations',
    title: 'Clustering & Operations',
    icon: 'Server',
    items: [
      { slug: 'clustering-and-raft', title: 'Multi-Raft, Sharding & CCR', description: 'Hash/range sharding, online split/rebalance, 2PC, Cross-Cluster Search (CCS), CCR, and DR workflows.', contentFile: 'operations/clustering-and-raft.md' },
      { slug: 'replication-and-backup', title: 'Replication, Backups & PITR', description: 'HTTP WAL streaming replication, fenced promotion, verified online base backups, and exact-LSN PITR.', contentFile: 'operations/replication-and-backup.md' },
      { slug: 'operations', title: 'Production Operations', description: 'Health probes, Prometheus metrics, system diagnostics, graceful drain, dumps/exports, and hardening checklist.', contentFile: 'operations/production-operations.md' },
      { slug: 'kubernetes-and-balancer', title: 'Kubernetes Operator & Read Balancer', description: 'Deploy SpydDB CRDs on Kubernetes and balance SpydWire traffic across replicas with spyd-balancer.', contentFile: 'operations/kubernetes-and-balancer.md' },
    ],
  },
];

const validSlugs = new Set();
const flatDocs = [];
for (const section of SECTIONS) {
  for (const item of section.items) {
    flatDocs.push({ ...item, sectionId: section.id, sectionTitle: section.title });
    validSlugs.add(item.slug);
  }
}

const LANG_ALIASES = {
  spydql: 'sql',
  cypher: 'sql',
  gql: 'sql',
  plpgsql: 'sql',
  console: 'sh',
  shell: 'sh',
  zsh: 'sh',
  env: 'ini',
  protobuf: 'txt',
  proto: 'txt',
  wat: 'txt',
  text: 'txt',
  '': 'txt',
};

const highlighter = await createHighlighter({
  themes: ['github-light', 'github-dark-dimmed'],
  langs: [
    'sql', 'bash', 'sh', 'json', 'rust', 'python', 'typescript', 'javascript',
    'yaml', 'toml', 'go', 'java', 'c', 'cpp', 'csharp', 'php', 'ruby',
    'dockerfile', 'xml', 'http', 'ini', 'kotlin', 'markdown', 'diff',
  ],
});
const loadedLangs = new Set(highlighter.getLoadedLanguages());

function resolveLang(raw) {
  const clean = (raw || '').trim().toLowerCase().split(/\s+/)[0] || '';
  const mapped = LANG_ALIASES[clean] ?? clean;
  return loadedLangs.has(mapped) ? mapped : 'text';
}

function escapeHtml(s) {
  return s
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

function stripMarkdownFormatting(s) {
  return s
    .replace(/`([^`]+)`/g, '$1')
    .replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/<[^>]+>/g, '')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&#x27;/g, "'")
    .trim();
}

function resolveDocLink(href) {
  if (!href) return null;
  if (href.startsWith('#') || href.startsWith('http://') || href.startsWith('https://') || href.startsWith('mailto:')) {
    return href;
  }
  if (href.startsWith('/docs/')) {
    const [rawSlug] = href.slice('/docs/'.length).split('#');
    if (validSlugs.has(rawSlug)) return href;
  }
  return null;
}

const searchIndex = [];

for (let i = 0; i < flatDocs.length; i += 1) {
  const doc = flatDocs[i];
  const prev = i > 0 ? { slug: flatDocs[i - 1].slug, title: flatDocs[i - 1].title, sectionTitle: flatDocs[i - 1].sectionTitle } : null;
  const next = i + 1 < flatDocs.length ? { slug: flatDocs[i + 1].slug, title: flatDocs[i + 1].title, sectionTitle: flatDocs[i + 1].sectionTitle } : null;

  if (doc.kind === 'openapi') {
    searchIndex.push({
      slug: doc.slug,
      title: doc.title,
      description: doc.description,
      sectionTitle: doc.sectionTitle,
      headings: [
        { id: 'overview', text: 'Overview' },
        { id: 'endpoints', text: 'HTTP Endpoints' },
        { id: 'schemas', text: 'Component Schemas' },
      ],
      excerpt: 'SpydDB HTTP/1.1 API reference: /v1/health, /v1/query, /v1/search, /v1/suggest, /v1/prepare, /v1/execute, /v1/traces, /v1/metrics, /v1/logs, /v1/apm, /v1/slos, /v1/alerts, /v1/cluster, /v1/replication, /v1/admin.',
    });
    continue;
  }

  const rawMd = fs.readFileSync(path.join(CONTENT_ROOT, doc.contentFile), 'utf8');
  let bodyMd = rawMd.replace(/^\s*---\r?\n[\s\S]*?\r?\n---\r?\n+/, '');
  const h1Match = bodyMd.match(/^\s*#\s+(.+?)\s*\r?\n/);
  if (h1Match) {
    bodyMd = bodyMd.slice(h1Match[0].length);
  }

  const toc = [];
  const slugger = new GithubSlugger();
  const marked = new Marked({ gfm: true, breaks: false });

  marked.use({
    renderer: {
      heading({ tokens, depth }) {
        const innerHtml = this.parser.parseInline(tokens);
        const plain = stripMarkdownFormatting(innerHtml);
        const id = slugger.slug(plain);
        if (depth === 2 || depth === 3) {
          toc.push({ id, text: plain, level: depth });
        }
        return `<h${depth} id="${id}" class="doc-heading group scroll-mt-24">${innerHtml}<a href="#${id}" class="heading-anchor" aria-label="Link to ${escapeHtml(plain)}">#</a></h${depth}>\n`;
      },
      code({ text, lang }) {
        const displayLang = (lang || 'text').trim().split(/\s+/)[0] || 'text';
        const shikiLang = resolveLang(lang);
        let highlighted;
        try {
          highlighted = highlighter.codeToHtml(text, {
            lang: shikiLang === 'text' ? 'txt' : shikiLang,
            themes: { light: 'github-light', dark: 'github-dark-dimmed' },
            defaultColor: false,
          });
        } catch {
          highlighted = `<pre class="shiki"><code>${escapeHtml(text)}</code></pre>`;
        }
        return `<div class="code-block" data-lang="${escapeHtml(displayLang)}"><div class="code-block-header"><span class="code-lang">${escapeHtml(displayLang)}</span><button type="button" class="copy-code-btn" aria-label="Copy code">Copy</button></div>${highlighted}</div>\n`;
      },
      table({ header, rows }) {
        let headHtml = '<tr>';
        for (const cell of header) {
          const align = cell.align ? ` style="text-align:${cell.align}"` : '';
          headHtml += `<th${align}>${this.parser.parseInline(cell.tokens)}</th>`;
        }
        headHtml += '</tr>';
        let bodyHtml = '';
        for (const row of rows) {
          bodyHtml += '<tr>';
          for (const cell of row) {
            const align = cell.align ? ` style="text-align:${cell.align}"` : '';
            bodyHtml += `<td${align}>${this.parser.parseInline(cell.tokens)}</td>`;
          }
          bodyHtml += '</tr>';
        }
        return `<div class="table-scroll"><table><thead>${headHtml}</thead><tbody>${bodyHtml}</tbody></table></div>\n`;
      },
      link({ href, title, tokens }) {
        const textHtml = this.parser.parseInline(tokens);
        const resolved = resolveDocLink(href);
        if (!resolved) {
          return `<span class="repo-ref">${textHtml}</span>`;
        }
        const isExternal = resolved.startsWith('http://') || resolved.startsWith('https://');
        const attrs = isExternal ? ' target="_blank" rel="noopener noreferrer"' : '';
        const titleAttr = title ? ` title="${escapeHtml(title)}"` : '';
        return `<a href="${escapeHtml(resolved)}"${titleAttr}${attrs}>${textHtml}</a>`;
      },
    },
  });

  const html = await marked.parse(bodyMd);
  const words = bodyMd.replace(/```[\s\S]*?```/g, ' ').split(/\s+/).filter(Boolean).length;
  const readingMinutes = Math.max(1, Math.ceil(words / 220));
  const plainText = bodyMd
    .replace(/```[\s\S]*?```/g, ' ')
    .replace(/[#>*`[\]()|_~]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();

  const payload = {
    slug: doc.slug,
    title: doc.title,
    navTitle: doc.title,
    description: doc.description,
    sectionId: doc.sectionId,
    sectionTitle: doc.sectionTitle,
    readingMinutes,
    wordCount: words,
    toc,
    html,
    prev,
    next,
  };

  const outFile = path.join(DOCS_OUT, `${doc.slug}.json`);
  fs.mkdirSync(path.dirname(outFile), { recursive: true });
  fs.writeFileSync(outFile, JSON.stringify(payload));

  searchIndex.push({
    slug: doc.slug,
    title: doc.title,
    navTitle: doc.title,
    description: doc.description,
    sectionTitle: doc.sectionTitle,
    headings: toc.slice(0, 24).map((h) => ({ id: h.id, text: h.text })),
    excerpt: plainText.slice(0, 600),
  });
}

// Parse OpenAPI 3.1 YAML specification + merge full production HTTP surface
const localOpenapi = path.join(CONTENT_ROOT, 'openapi.yaml');
const openapiPath = fs.existsSync(localOpenapi) ? localOpenapi : path.join(REPO_ROOT, 'docs', 'openapi.yaml');
const openapiRaw = fs.readFileSync(openapiPath, 'utf8');
const openapiDoc = yaml.load(openapiRaw);
const schemas = openapiDoc?.components?.schemas ?? {};

function resolveSchema(node, depth = 0) {
  if (!node || depth > 4) return node;
  if (typeof node !== 'object') return node;
  if (Array.isArray(node)) return node.map((item) => resolveSchema(item, depth + 1));
  if (node.$ref && typeof node.$ref === 'string') {
    const refName = node.$ref.replace('#/components/schemas/', '');
    const target = schemas[refName];
    if (!target) return { $ref: refName };
    return { _schemaName: refName, ...resolveSchema(target, depth + 1) };
  }
  const out = {};
  for (const [k, v] of Object.entries(node)) {
    out[k] = resolveSchema(v, depth + 1);
  }
  return out;
}

const yamlSampleBodies = {
  'POST /v1/query': { sql: 'orders | where total >= $1 | pick id, customer, total | take 10', parameters: [{ U64: 100 }] },
  'POST /v1/prepare': { sql: 'orders | where status == $1 | pick id, total | take 10' },
  'POST /v1/execute': { statement_id: 7823465193028471291, parameters: [{ String: 'paid' }] },
};

const endpoints = [];
const seenRoutes = new Set();

for (const [apiPath, methodsObj] of Object.entries(openapiDoc?.paths ?? {})) {
  for (const [method, spec] of Object.entries(methodsObj)) {
    if (!['get', 'post', 'put', 'patch', 'delete'].includes(method.toLowerCase())) continue;
    const upper = method.toUpperCase();
    const key = `${upper} ${apiPath}`;
    seenRoutes.add(key);
    const reqJson = spec.requestBody?.content?.['application/json']?.schema;
    const responses = [];
    for (const [status, rSpec] of Object.entries(spec.responses ?? {})) {
      const resJson = rSpec.content?.['application/json']?.schema;
      responses.push({
        status,
        description: rSpec.description ?? '',
        headers: rSpec.headers ?? null,
        schema: resJson ? resolveSchema(resJson) : null,
      });
    }
    endpoints.push({
      id: spec.operationId ?? `${method}_${apiPath}`,
      category: 'Query & Search',
      method: upper,
      path: apiPath,
      summary: spec.summary ?? '',
      description: spec.description ?? '',
      publicRoute: Array.isArray(spec.security) && spec.security.length === 0,
      parameters: spec.parameters ?? [],
      requestSchema: reqJson ? resolveSchema(reqJson) : null,
      sampleBody: yamlSampleBodies[key] ?? null,
      responses,
    });
  }
}

function addExtraEndpoint(ep) {
  const key = `${ep.method} ${ep.path}`;
  if (seenRoutes.has(key)) return;
  seenRoutes.add(key);
  endpoints.push({
    id: ep.id,
    category: ep.category,
    method: ep.method,
    path: ep.path,
    summary: ep.summary,
    description: ep.description,
    publicRoute: Boolean(ep.publicRoute),
    parameters: ep.parameters ?? [],
    requestSchema: ep.requestSchema ?? null,
    sampleBody: ep.sampleBody ?? null,
    responses: ep.responses ?? [{ status: '200', description: 'Success JSON payload', headers: null, schema: ep.sampleResponse ?? null }],
  });
}

const EXTRA_ENDPOINTS = [
  // Query & Search
  {
    id: 'search_bm25',
    category: 'Query & Search',
    method: 'POST',
    path: '/v1/search',
    summary: 'Cross-collection BM25 full-text search with highlights & facets',
    description: 'Searches transactional BM25 indexes across local collections, sharded clusters, or Cross-Cluster Search links.',
    sampleBody: { query: 'snapshot encryption', collections: ['kb_articles', 'runbooks'], take: 10 },
    sampleResponse: { total: 1, hits: [{ collection: 'kb_articles', id: '42', score: 4.82, highlights: { body: '<em>snapshot encryption</em>' } }] },
  },
  {
    id: 'suggest_terms',
    category: 'Query & Search',
    method: 'POST',
    path: '/v1/suggest',
    summary: 'Prefix autocomplete suggestions across full-text indexes',
    description: 'Returns top matching indexed completions for autocomplete inputs.',
    sampleBody: { prefix: 'encryp', collections: ['kb_articles'], take: 5 },
    sampleResponse: { suggestions: ['encryption', 'encrypted'] },
  },
  {
    id: 'get_catalog',
    category: 'Query & Search',
    method: 'GET',
    path: '/v1/catalog',
    summary: 'Inspect visible collections, fields, indexes, and policies',
    description: 'Returns the caller session’s privilege-filtered schema catalog for the active X-Spyd-Database.',
    sampleResponse: { database: 'default', collections: [{ name: 'orders', fields: ['id', 'customer', 'status', 'total'] }] },
  },
  {
    id: 'get_session',
    category: 'Query & Search',
    method: 'GET',
    path: '/v1/session',
    summary: 'Inspect current authenticated user, roles, tenant, and database',
    description: 'Reports effective identity, bound roles, tenant namespace, and selected database.',
    sampleResponse: { user: 'admin', roles: ['admin'], database: 'default', tenant: null },
  },
  {
    id: 'get_stats',
    category: 'Query & Search',
    method: 'GET',
    path: '/v1/stats',
    summary: 'Read engine telemetry, WAL LSN, buffer pool, and catalog stats',
    description: 'Returns structured operational counters for the connected node.',
    sampleResponse: { wal_lsn: 18420, active_connections: 6, catalog_collections: 14 },
  },

  // Auth & Session
  {
    id: 'auth_providers',
    category: 'Auth & Session',
    method: 'GET',
    path: '/v1/auth/providers',
    summary: 'List configured OIDC and SAML enterprise SSO providers',
    description: 'Public discovery route returning configured external identity providers.',
    publicRoute: true,
    sampleResponse: { oidc: [{ name: 'corp', login_url: '/v1/auth/corp/login' }], saml: [] },
  },
  {
    id: 'auth_login',
    category: 'Auth & Session',
    method: 'POST',
    path: '/v1/auth/login',
    summary: 'Exchange username & SCRAM/LDAP password for a session bearer token',
    description: 'Authenticates configured password/LDAP identities and mints a scoped bearer token.',
    publicRoute: true,
    sampleBody: { user: 'alice', password: 'secret-password' },
    sampleResponse: { token: 'eyJhbGciOi...', user: 'alice', roles: ['reader'] },
  },
  {
    id: 'auth_logout',
    category: 'Auth & Session',
    method: 'POST',
    path: '/v1/auth/logout',
    summary: 'Invalidate the current HTTP bearer session token',
    description: 'Revokes the caller’s minted HTTP session credential.',
    sampleBody: {},
    sampleResponse: { logged_out: true },
  },

  // OTLP & APM
  {
    id: 'otlp_traces',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/traces',
    summary: 'Ingest OpenTelemetry spans (OTLP/HTTP JSON or Protobuf + gzip)',
    description: 'Ingests distributed traces into otel_traces and updates otel_service_edges and tail sampling buffers.',
    sampleBody: { resourceSpans: [{ resource: { attributes: [{ key: 'service.name', value: { stringValue: 'checkout-api' } }] }, scopeSpans: [] }] },
    sampleResponse: { accepted_spans: 1 },
  },
  {
    id: 'otlp_metrics',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/metrics',
    summary: 'Ingest OpenTelemetry metrics (counters, gauges, histograms)',
    description: 'Ingests OTLP metric points into otel_metrics for SpydQL querying and alerting.',
    sampleBody: { resourceMetrics: [] },
    sampleResponse: { accepted_metrics: 0 },
  },
  {
    id: 'otlp_logs',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/logs',
    summary: 'Ingest OpenTelemetry structured logs into full-text indexed otel_logs',
    description: 'Stores trace-correlated log records with automatic BM25 indexing.',
    sampleBody: { resourceLogs: [] },
    sampleResponse: { accepted_logs: 0 },
  },
  {
    id: 'apm_bootstrap',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/apm/bootstrap',
    summary: 'Idempotently initialize all otel_* observability collections & indexes',
    description: 'Pre-creates telemetry tables and indexes before ingest starts.',
    sampleBody: {},
    sampleResponse: { initialized: true },
  },
  {
    id: 'apm_services',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/services',
    summary: 'List instrumented services with RED & percentile latency metrics',
    description: 'Computes requests, error count, error rate %, avg, p50, p95, and p99 latency per service.',
    sampleResponse: { services: [{ service: 'checkout-api', requests: 14200, error_rate_pct: 0.21, p95_ms: 44.2 }] },
  },
  {
    id: 'apm_timeseries',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/timeseries',
    summary: 'Query time-bucketed throughput, error rate & latency series',
    description: 'Returns windowed time-series metrics for APM charts.',
    sampleResponse: { buckets: [{ ts: '2026-11-27T15:00:00Z', requests: 380, p95_ms: 39.1 }] },
  },
  {
    id: 'apm_traces_list',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/traces',
    summary: 'Search distributed trace summaries across services',
    description: 'Lists recent traces with root service, operation, span count, status, and duration.',
    sampleResponse: { traces: [{ trace_id: '4bf92f3577b34da6a3ce929d0e0e4736', service: 'api-gateway', duration_ms: 68.4 }] },
  },
  {
    id: 'apm_trace_detail',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/traces/{trace_id}',
    summary: 'Retrieve full span waterfall, correlated logs, and profiles for one trace',
    description: 'Returns hierarchical offset/depth waterfall spans plus linked logs and flamegraphs.',
    parameters: [{ name: 'trace_id', in: 'path', required: true, schema: { type: 'string' } }],
    sampleResponse: { trace_id: '4bf92f3577b34da6a3ce929d0e0e4736', spans: [], logs: [] },
  },
  {
    id: 'apm_service_map',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/service-map',
    summary: 'Retrieve dynamic microservice & datastore dependency graph',
    description: 'Returns nodes and weighted edges discovered from OTLP parent-child spans.',
    sampleResponse: { nodes: [{ id: 'api-gateway' }, { id: 'spyddb' }], edges: [{ source: 'api-gateway', target: 'spyddb', calls: 1200 }] },
  },
  {
    id: 'apm_errors',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/errors',
    summary: 'List SHA-256 fingerprinted exception groups & triage state',
    description: 'Returns grouped application errors with occurrences and status (open/resolved/ignored).',
    sampleResponse: { errors: [{ fingerprint: 'a81f90c2', exception_type: 'TimeoutError', occurrences: 14, status: 'open' }] },
  },
  {
    id: 'apm_error_status',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/apm/errors/{fingerprint}/status',
    summary: 'Update error group triage status (open, resolved, ignored)',
    description: 'Transitions the triage status of an exception fingerprint.',
    parameters: [{ name: 'fingerprint', in: 'path', required: true, schema: { type: 'string' } }],
    sampleBody: { status: 'resolved' },
    sampleResponse: { fingerprint: 'a81f90c2', status: 'resolved' },
  },
  {
    id: 'apm_profiles',
    category: 'OTLP & APM',
    method: 'GET',
    path: '/v1/apm/profiles',
    summary: 'Query aggregated CPU/memory flamegraph stack profiles',
    description: 'Returns folded stack frame aggregations filtered by service or trace_id.',
    sampleResponse: { profiles: [] },
  },
  {
    id: 'apm_profiles_ingest',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/profiles',
    summary: 'Ingest folded stack CPU/memory continuous profiling samples',
    description: 'Records continuous profiling stacks linked to services and trace IDs.',
    sampleBody: { service: 'checkout-api', profile_type: 'cpu', stacks: 'main;handle_order 42\n' },
    sampleResponse: { accepted: true },
  },
  {
    id: 'apm_rum_ingest',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/apm/rum',
    summary: 'Ingest browser Real User Monitoring (Web Vitals & frontend errors)',
    description: 'Records LCP, INP, CLS, FCP, and TTFB beacons alongside frontend exceptions.',
    sampleBody: { app: 'storefront-web', url: '/checkout', lcp_ms: 1420, inp_ms: 48, cls: 0.02 },
    sampleResponse: { recorded: true },
  },
  {
    id: 'apm_synthetics',
    category: 'OTLP & APM',
    method: 'POST',
    path: '/v1/apm/synthetics',
    summary: 'Create a scheduled HTTP/HTTPS/TCP synthetic uptime monitor',
    description: 'Registers a recurring endpoint check stored in otel_synthetics_monitors.',
    sampleBody: { name: 'api-health', kind: 'http', target: 'https://api.example.com/health', interval_secs: 60 },
    sampleResponse: { id: 1, name: 'api-health' },
  },
  {
    id: 'apm_sampling_put',
    category: 'OTLP & APM',
    method: 'PUT',
    path: '/v1/apm/sampling',
    summary: 'Update tail-based trace sampling policy dynamically',
    description: 'Configures keep_errors, min_latency_ms, and baseline_rate without restarting.',
    sampleBody: { enabled: true, keep_errors: true, min_latency_ms: 250, baseline_rate: 0.1, max_buffered_traces: 4096 },
    sampleResponse: { updated: true },
  },

  // Alerting & SLOs
  {
    id: 'slos_list',
    category: 'Alerting & SLOs',
    method: 'GET',
    path: '/v1/slos',
    summary: 'List Service Level Objectives with live error budgets & burn rates',
    description: 'Computes real-time availability/latency compliance, remaining error budget %, and burn rates.',
    sampleResponse: { slos: [{ id: 1, name: 'checkout-99.9', objective_pct: 99.9, budget_remaining_pct: 91.4 }] },
  },
  {
    id: 'slos_create',
    category: 'Alerting & SLOs',
    method: 'POST',
    path: '/v1/slos',
    summary: 'Create an availability or latency SLO with multi-window burn thresholds',
    description: 'Defines a new SLO evaluated continuously over otel_traces or custom SpydQL queries.',
    sampleBody: { name: 'checkout-99.9', service: 'checkout-api', sli_kind: 'availability', objective_pct: 99.9, window_secs: 2592000 },
    sampleResponse: { id: 1, name: 'checkout-99.9' },
  },
  {
    id: 'alerts_channels_create',
    category: 'Alerting & SLOs',
    method: 'POST',
    path: '/v1/alerts/channels',
    summary: 'Create a Webhook (HMAC-SHA256), Slack, or PagerDuty notification channel',
    description: 'Configures outbound alert delivery targets.',
    sampleBody: { name: 'ops-webhook', kind: 'webhook', target_url: 'https://hooks.internal/alerts', secret: 'whsec_secret', enabled: true },
    sampleResponse: { id: 1, name: 'ops-webhook' },
  },
  {
    id: 'alerts_rules_create',
    category: 'Alerting & SLOs',
    method: 'POST',
    path: '/v1/alerts/rules',
    summary: 'Create a SpydQL threshold, ML MAD anomaly, or SLO burn-rate rule',
    description: 'Evaluates periodically and fires notifications across configured channels.',
    sampleBody: { name: 'high-p95', rule_kind: 'spydql_threshold', query: 'otel_traces | agg approx_percentile(duration_ms, 0.95) as p95', metric_column: 'p95', comparator: 'gt', threshold: 250, for_secs: 60, severity: 'critical', channel_ids: [1] },
    sampleResponse: { id: 1, name: 'high-p95', state: 'ok' },
  },
  {
    id: 'alerts_rules_silence',
    category: 'Alerting & SLOs',
    method: 'POST',
    path: '/v1/alerts/rules/{id}/silence',
    summary: 'Mute alert rule notifications for a maintenance window',
    description: 'Suspends paging on rule {id} for duration_secs.',
    parameters: [{ name: 'id', in: 'path', required: true, schema: { type: 'integer' } }],
    sampleBody: { duration_secs: 3600 },
    sampleResponse: { silenced: true },
  },
  {
    id: 'alerts_evaluate',
    category: 'Alerting & SLOs',
    method: 'POST',
    path: '/v1/alerts/evaluate',
    summary: 'Run immediate synchronous evaluation across all active alert rules',
    description: 'Evaluates pending state transitions and returns evaluation results.',
    sampleBody: {},
    sampleResponse: { evaluated: 3, firing: 0 },
  },
  {
    id: 'alerts_events',
    category: 'Alerting & SLOs',
    method: 'GET',
    path: '/v1/alerts/events',
    summary: 'Inspect alert state transitions and notification delivery history',
    description: 'Lists firing, pending, and resolved incident transitions.',
    sampleResponse: { events: [] },
  },

  // Cluster & Replication
  {
    id: 'cluster_topology',
    category: 'Cluster & Replication',
    method: 'GET',
    path: '/v1/cluster/topology',
    summary: 'Inspect cluster generation, nodes, shards, Multi-Raft groups, CCS & CCR',
    description: 'Returns full redacted topology metadata for the distributed cluster.',
    sampleResponse: { generation: 4, nodes: [], sharded_collections: [], raft_groups: [] },
  },
  {
    id: 'cluster_nodes_upsert',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/nodes',
    summary: 'Register or update a node in cluster topology',
    description: 'Adds a voter/learner HTTP + SpydWire node descriptor.',
    sampleBody: { node_id: 'node-2', http_url: 'https://node2.internal:8080', wire_addr: 'node2.internal:5433', role: 'voter' },
    sampleResponse: { generation: 5, registered: 'node-2' },
  },
  {
    id: 'cluster_shards_create',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/shards',
    summary: 'Enable hash or range sharding across cluster nodes',
    description: 'Partitions a collection by shard_key across voter nodes.',
    sampleBody: { collection: 'orders', shard_key: 'customer_id', strategy: 'hash', shard_count: 8, replication_factor: 3 },
    sampleResponse: { collection: 'orders', shard_count: 8 },
  },
  {
    id: 'cluster_shards_rebalance',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/shards/rebalance',
    summary: 'Move a shard cleanly via 3-phase fenced change-stream migration',
    description: 'Performs DualWrite catch-up, write fence, delta drain, and generation cutover.',
    sampleBody: { collection: 'orders', shard_id: 2, to_node: 'node-2' },
    sampleResponse: { migrated: true, generation: 6 },
  },
  {
    id: 'cluster_insert',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/insert',
    summary: 'Route shard-key inserts across nodes with write_concern & optional 2PC',
    description: 'Supports per-shard quorum durability and atomic cross-shard 2PC commits.',
    sampleBody: { collection: 'orders', rows: [{ id: 101, customer_id: 7, total: 95.0 }], write_concern: 'quorum', atomic: true },
    sampleResponse: { inserted: 1 },
  },
  {
    id: 'cluster_query',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/query',
    summary: 'Execute predicate-pruned scatter/gather queries & Cross-Cluster Search',
    description: 'Prunes irrelevant shards, merges partial aggregates, and optionally fans out across clusters[].',
    sampleBody: { sql: 'orders | where customer_id == $1 | pick id, total', parameters: [{ U64: 7 }], clusters: ['local', 'eu-west'] },
    sampleResponse: { columns: [{ name: 'id', data_type: 'U64' }], rows: [] },
  },
  {
    id: 'cluster_raft_groups',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/raft/groups',
    summary: 'Manage Multi-Raft shard voters, elections & leadership transfer',
    description: 'Performs add_voter, remove_voter, transfer_leadership, or campaign on a shard Raft group.',
    sampleBody: { action: 'transfer_leadership', group_id: 1, node_id: 2 },
    sampleResponse: { ok: true },
  },
  {
    id: 'cluster_ccr_create',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/cluster/ccr',
    summary: 'Create Cross-Cluster Replication (CCR) subscription with HLC conflict resolution',
    description: 'Replicates schema changes and continuous row streams across clusters.',
    sampleBody: { name: 'orders-eu-sync', link_name: 'eu-west', remote_collection: 'orders', local_collection: 'orders_eu', conflict_policy: 'lww' },
    sampleResponse: { created: 'orders-eu-sync' },
  },
  {
    id: 'replication_status',
    category: 'Cluster & Replication',
    method: 'GET',
    path: '/v1/replication/status',
    summary: 'Inspect WAL streaming role, primary head LSN & fencing epoch',
    description: 'Reports replica lag, lease TTL, and split-brain fencing epoch.',
    sampleResponse: { role: 'primary', head_lsn: 18420, fencing_epoch: 1 },
  },
  {
    id: 'replication_follow',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/replication/follow',
    summary: 'Start streaming physical WAL frames from an upstream primary',
    description: 'Configures standby follower synchronization over HTTP/TLS.',
    sampleBody: { primary_url: 'https://primary.internal:8080', interval_ms: 50 },
    sampleResponse: { following: true },
  },
  {
    id: 'replication_promote',
    category: 'Cluster & Replication',
    method: 'POST',
    path: '/v1/replication/promote',
    summary: 'Fence the old primary and promote standby to primary safely',
    description: 'Bumps epoch on old primary first to eliminate split-brain writers.',
    sampleBody: { primary_url: 'https://primary.internal:8080', node_id: 'standby-1', lease_ttl_ms: 10000 },
    sampleResponse: { promoted: true },
  },

  // Online Admin
  {
    id: 'admin_databases_list',
    category: 'Online Admin',
    method: 'GET',
    path: '/v1/admin/databases',
    summary: 'List all databases managed by this SpydDB instance',
    description: 'Shows configured database names and the default database.',
    sampleResponse: { default: 'default', databases: ['default', 'analytics'] },
  },
  {
    id: 'admin_databases_create',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/databases',
    summary: 'Create a new isolated database catalog online',
    description: 'Creates a database and inherits the active database’s RBAC role layout.',
    sampleBody: { name: 'analytics' },
    sampleResponse: { created: 'analytics' },
  },
  {
    id: 'admin_backups_create',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/backups',
    summary: 'Take a SHA-256 verified consistent online base backup',
    description: 'Snapshots storage into backup_root/<name> without stopping live traffic.',
    sampleBody: { name: 'daily-2026-11-27' },
    sampleResponse: { name: 'daily-2026-11-27', lsn: 18420 },
  },
  {
    id: 'admin_backups_verify',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/backups/verify',
    summary: 'Cryptographically verify and read-decode a backup copy',
    description: 'Validates checksums and decodes every row & segment read-only.',
    sampleBody: { name: 'daily-2026-11-27' },
    sampleResponse: { verified: true, sequence: 920 },
  },
  {
    id: 'admin_wal_archive',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/wal/archive',
    summary: 'Archive consistent live WAL prefix into backup_root',
    description: 'Copies WAL segments into backup_root/<name> for PITR replay.',
    sampleBody: { name: 'wal-2026-11-27-21h' },
    sampleResponse: { last_lsn: 19010 },
  },
  {
    id: 'admin_restore',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/restore',
    summary: 'Restore a base backup (+ optional WAL LSN/timestamp) into a new database',
    description: 'Non-destructively restores PITR state into a fresh database while production stays online.',
    sampleBody: { backup: 'daily-2026-11-27', wal_archive: 'wal-2026-11-27-21h', lsn: 18420, database: 'recovery_probe' },
    sampleResponse: { restored: true, database: 'recovery_probe' },
  },
  {
    id: 'admin_audit_verify',
    category: 'Online Admin',
    method: 'GET',
    path: '/v1/admin/audit/verify',
    summary: 'Verify the entire SHA-256 hash-chained audit ledger',
    description: 'Reads manifest, sealed segments, joins, and active segment to detect any tampering.',
    sampleResponse: { verified: true, chain: { segments: 3, events: 14820 } },
  },
  {
    id: 'admin_audit_events',
    category: 'Online Admin',
    method: 'GET',
    path: '/v1/admin/audit/events',
    summary: 'Query recent tamper-evident security audit records',
    description: 'Returns recent audited DDL/DML and security access records.',
    sampleResponse: { events: [] },
  },
  {
    id: 'admin_column_key_rotate',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/keys/column/rotate',
    summary: 'Rotate the column keyring and re-encrypt columns online',
    description: 'Activates a fresh AES-256-GCM-SIV column key and re-encrypts stored fields cleanly.',
    sampleBody: {},
    sampleResponse: { rotated: true },
  },
  {
    id: 'admin_storage_key_rotate',
    category: 'Online Admin',
    method: 'POST',
    path: '/v1/admin/keys/storage/rotate',
    summary: 'Online re-encrypt all storage pages using a key file in key_root',
    description: 'Re-encrypts every page atomically through the double-write staging area.',
    sampleBody: { key_file: 'storage-v2.key' },
    sampleResponse: { rotated: true },
  },
];

for (const extra of EXTRA_ENDPOINTS) {
  addExtraEndpoint(extra);
}

const openapiPayload = {
  info: openapiDoc.info ?? {},
  servers: openapiDoc.servers ?? [],
  securitySchemes: openapiDoc.components?.securitySchemes ?? {},
  categories: ['All', 'Query & Search', 'Auth & Session', 'OTLP & APM', 'Alerting & SLOs', 'Cluster & Replication', 'Online Admin'],
  endpoints,
  schemas,
};

const manifest = {
  version: '1.0.0-rc.1',
  totalDocs: flatDocs.length,
  sections: SECTIONS.map((s) => ({
    id: s.id,
    title: s.title,
    icon: s.icon,
    items: s.items.map((item) => ({
      slug: item.slug,
      title: item.title,
      description: item.description,
      kind: item.kind ?? 'markdown',
    })),
  })),
  flat: flatDocs.map((d) => ({
    slug: d.slug,
    title: d.title,
    description: d.description,
    sectionId: d.sectionId,
    sectionTitle: d.sectionTitle,
    kind: d.kind ?? 'markdown',
  })),
};

const RAW_HOME_SNIPPETS = [
  {
    id: 'spydql',
    label: 'SpydQL',
    badge: 'Multi-Model',
    filename: '4-model omni query: HNSW vector + BM25 search + R-Tree geo + ACID row filter',
    lang: 'sql',
    code: `with nearby as (
  catalog | where nearest(embedding, $1, 50) | pick id
)
| catalog
| where id in (nearby | pick id)
    and match(description, "wireless mechanical")
    and geo_within(coords, 37.60, -122.60, 37.90, -122.20)
    and category == "peripherals"
| pick id, title, vector_similarity(embedding, $1) as score
| sort score desc
| take 10`,
  },
  {
    id: 'procedures',
    label: 'Procedures & PL/pgSQL',
    badge: 'ACID TX',
    filename: 'ledger_transfer.sql · Transactional PL/pgSQL & SpydQL procedures with OUT/INOUT & savepoints',
    lang: 'sql',
    code: `CREATE OR REPLACE PROCEDURE transfer_funds(
  IN from_id bigint,
  IN to_id bigint,
  IN amount numeric(12, 2),
  OUT new_from_balance numeric(12, 2)
)
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
BEGIN
  IF amount <= 0 THEN
    RAISE EXCEPTION 'transfer amount must be positive';
  END IF;

  SAVEPOINT before_debit;
  UPDATE accounts SET balance = balance - amount WHERE id = from_id;
  SELECT balance INTO STRICT new_from_balance FROM accounts WHERE id = from_id;

  IF new_from_balance < 0 THEN
    ROLLBACK TO SAVEPOINT before_debit;
    RAISE EXCEPTION 'insufficient funds for account %', from_id;
  END IF;

  UPDATE accounts SET balance = balance + amount WHERE id = to_id;
END;
$$;`,
  },
  {
    id: 'graph',
    label: 'Cypher Graph',
    badge: 'GQL + Algos',
    filename: 'fraud_ring.cypher · Property-graph MATCH + SpydQL shortest_path & pagerank',
    lang: 'sql',
    code: `-- 1. Multi-hop variable-length Cypher traversal
MATCH p = (src:Account {tier: "vip"})-[e:TRANSFERRED*1..4]->(dst:Account)
WHERE dst.risk_score >= 0.85
RETURN src.id, dst.id, length(p) AS hops, dst.risk_score
ORDER BY hops ASC, dst.risk_score DESC
LIMIT 25;

-- 2. Native SpydQL influence scoring over the same ACID edge collection
transfers
| pagerank damping 0.85 iterations 20 over from_id, to_id
| sort rank desc
| take 10`,
  },
  {
    id: 'wasm',
    label: 'WASM UDF & Triggers',
    badge: 'Sandboxed',
    filename: 'pricing.sql · Fuel-metered WebAssembly UDF + pre-write normalization trigger',
    lang: 'sql',
    code: `-- Deterministic, zero-import WebAssembly function (1 MiB mem / 1M fuel cap)
create or replace function clamp_discount(bps: i32, max_bps: i32) -> i32
language wasm entry "clamp_discount" as "AGFzbQEAAAABBwFgAn9/AX8DAgEABQMBAAEHIAEMaGVsbG8A...";

-- Before-row trigger normalizes incoming row fields before indexes & constraints run
create trigger normalize_order_discount
before insert on orders for each row as
  new | set { discount_bps: clamp_discount(discount_bps, 2500) };`,
  },
  {
    id: 'postgres',
    label: 'PostgreSQL',
    badge: ':5432',
    filename: 'Drop-in PostgreSQL Wire v3 (psql, psycopg, SQLAlchemy, node-postgres, JDBC, pgx)',
    lang: 'sql',
    code: `BEGIN;

SELECT id, payload
FROM job_queue
WHERE status = 'queued'
ORDER BY id
LIMIT 1
FOR UPDATE SKIP LOCKED;

UPDATE accounts
SET balance = balance_delta(balance, 0, 100000, -250)
WHERE id = 42;

COMMIT;`,
  },
  {
    id: 'rust',
    label: 'Rust',
    badge: 'spyd-rust-driver',
    filename: 'src/main.rs · Typed spyd_model! ORM + RAII Transaction + SPD2 TLS',
    lang: 'rust',
    code: `use spyd_rust_driver::orm::{Database, Model};
use spyd_rust_driver::spyd_model;

spyd_model! {
    #[collection = "users"]
    pub struct User {
        #[primary] #[auto_increment] pub id: Option<u64>,
        #[not_null] #[unique] #[spyd_type = String(160)] pub email: String,
        #[not_null] #[default = Bool(true)] pub active: bool,
    }
}

let mut db = Database::connect("spydwire://app:TOKEN@127.0.0.1:5433?tls=1&ca=ca.crt")?;
db.create_all(&[User::schema()])?;
let active = db.query::<User>().filter(User::active().eq(true)?).limit(20).all()?;`,
  },
  {
    id: 'python',
    label: 'Python',
    badge: 'spyddb==0.1.2',
    filename: 'app.py · Zero-dependency asyncio + Declarative Model ORM over TLS',
    lang: 'python',
    code: `from decimal import Decimal
from spyddb.orm import AsyncDatabase, Bool, Decimal as DecimalCol, Model, String, UInt64

class Order(Model):
    __collection__ = "orders"
    id = UInt64(primary=True, auto_increment=True)
    customer = String(120, nullable=False)
    total = DecimalCol(12, 2, nullable=False)
    paid = Bool(default=True)

async with AsyncDatabase.connect("spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN", models=[Order]) as db:
    await db.create_all()
    async with db.transaction():
        await db.create(Order, customer="Ada", total=Decimal("249.50"), paid=True)`,
  },
  {
    id: 'typescript',
    label: 'TypeScript',
    badge: 'npm i spyddb',
    filename: 'index.ts · Exact bigint precision, DecimalParam & Pooling',
    lang: 'typescript',
    code: `import { Client, DecimalParam } from "spyddb";

const client = await Client.connect("spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN");
try {
  await client.execute(
    "orders | insert { id: $1, total: cast($2 as decimal(12, 2)) }",
    [18446744073709551000n, new DecimalParam("199.95", 12, 2)],
  );
  const rows = await client.execute("orders | pick id, total | take 10");
  console.log(rows.dicts);
} finally {
  await client.close();
}`,
  },
  {
    id: 'java',
    label: 'Java 21+',
    badge: 'spyddb-client',
    filename: 'BillingService.java · Java Record ORM + Virtual-Thread SPD2',
    lang: 'java',
    code: `@SpydCollection("orders")
public record Order(
    @SpydField(primary = true, autoIncrement = true) Long id,
    @SpydField(notNull = true) String customer,
    @SpydField(precision = 12, scale = 2) BigDecimal total
) {}

try (SpydDatabase db = SpydDatabase.connect("spydwire://TOKEN@127.0.0.1:5433?tls=true&ca=ca.crt")) {
    db.createAll(Order.class);
    List<Order> top = db.query(Order.class)
        .filter(Col.of("total").gte(new BigDecimal("100.00")))
        .orderBy(Col.of("total").desc())
        .limit(10).all();
}`,
  },
  {
    id: 'go',
    label: 'Go',
    badge: 'Zero cgo',
    filename: 'main.go · Context-aware SPD2 Pool & Exact u64 Readers',
    lang: 'go',
    code: `pool, err := spyddb.NewPool(
    "spyddb://app:"+os.Getenv("SPYD_TOKEN")+"@127.0.0.1:5433/default?tls=true&ca=ca.crt",
    32, 8,
)
defer pool.Close()

rows, err := pool.Query(ctx, "orders | where total >= $1 | pick id, customer", 100)
for _, r := range rows {
    id, _ := r.ValueOf("id").AsUint64()
    fmt.Println(id, r.ValueOf("customer"))
}`,
  },
  {
    id: 'http',
    label: 'HTTP & OTLP',
    badge: ':8080',
    filename: 'Authenticated JSON Query API, OTLP Trace Ingest & Online PITR Backup',
    lang: 'bash',
    code: `# 1. Execute parameterized SpydQL over HTTPS
curl -fsS --cacert tls/ca.crt https://localhost:8080/v1/query \\
  -H "Authorization: Bearer $SPYD_TOKEN" -H "Content-Type: application/json" \\
  -d '{"sql":"orders | where status == $1 | take 10","parameters":[{"String":"paid"}]}'

# 2. Take a cryptographic online base backup without downtime
curl -fsS --cacert tls/ca.crt https://localhost:8080/v1/admin/backups \\
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" -H "Content-Type: application/json" \\
  -d '{"name":"daily-snapshot"}'`,
  },
];

const homeSnippets = RAW_HOME_SNIPPETS.map((item) => ({
  id: item.id,
  label: item.label,
  badge: item.badge,
  filename: item.filename,
  code: item.code,
  html: highlighter.codeToHtml(item.code, {
    lang: item.lang,
    themes: { light: 'github-light', dark: 'github-dark-dimmed' },
    defaultColor: false,
  }),
}));

fs.writeFileSync(path.join(OUT_ROOT, 'manifest.json'), JSON.stringify(manifest, null, 2));
fs.writeFileSync(path.join(OUT_ROOT, 'search-index.json'), JSON.stringify(searchIndex));
fs.writeFileSync(path.join(OUT_ROOT, 'openapi.json'), JSON.stringify(openapiPayload, null, 2));
fs.writeFileSync(path.join(OUT_ROOT, 'home-snippets.json'), JSON.stringify(homeSnippets, null, 2));

console.log(`Built ${flatDocs.length} curated docs, ${endpoints.length} HTTP API routes, ${homeSnippets.length} home snippets.`);
