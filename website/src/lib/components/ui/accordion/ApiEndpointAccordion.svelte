<script lang="ts">
  import { Accordion } from 'bits-ui';
  import ChevronDown from '@lucide/svelte/icons/chevron-down';
  import Globe from '@lucide/svelte/icons/globe';
  import Lock from '@lucide/svelte/icons/lock';
  import CodeTabs, { type CodeTabItem } from '$lib/components/ui/tabs/CodeTabs.svelte';

  export interface ApiEndpoint {
    id: string;
    category: string;
    method: string;
    path: string;
    summary: string;
    description: string;
    publicRoute: boolean;
    parameters: Array<{
      name: string;
      in: string;
      required?: boolean;
      description?: string;
      schema?: Record<string, unknown>;
    }>;
    requestSchema: Record<string, unknown> | null;
    sampleBody: Record<string, unknown> | null;
    responses: Array<{
      status: string;
      description: string;
      headers: Record<string, unknown> | null;
      schema: Record<string, unknown> | null;
    }>;
  }

  interface Props {
    endpoints: ApiEndpoint[];
    baseUrl?: string;
  }

  let { endpoints, baseUrl = 'https://localhost:8080' }: Props = $props();

  const methodColors: Record<string, string> = {
    GET: 'border-primary/30 bg-[var(--info-soft)] text-[var(--info)]',
    POST: 'border-[var(--success)]/35 bg-[var(--success-soft)] text-[var(--success)]',
    PUT: 'border-[var(--warning)]/35 bg-[var(--warning-soft)] text-[var(--warning)]',
    DELETE: 'border-destructive/35 bg-destructive/10 text-destructive',
  };

  function resolveUrl(ep: ApiEndpoint): string {
    return `${baseUrl}${ep.path.replace(/\{([^}]+)\}/g, '<$1>')}`;
  }

  function buildSdkTabs(ep: ApiEndpoint): CodeTabItem[] {
    const url = resolveUrl(ep);
    const hasBody = ep.method === 'POST' || ep.method === 'PUT' || ep.method === 'PATCH';
    const bodyJson = hasBody ? JSON.stringify(ep.sampleBody ?? {}, null, 2) : null;
    const inlineJson = hasBody ? JSON.stringify(ep.sampleBody ?? {}) : null;

    const curlCode = [
      `curl -sS --cacert tls/ca.crt -X ${ep.method} "${url}"`,
      ep.publicRoute ? null : `  -H "Authorization: Bearer $SPYD_TOKEN"`,
      hasBody ? `  -H "Content-Type: application/json"` : null,
      inlineJson ? `  -d '${inlineJson}'` : null,
    ].filter(Boolean).join(' \\\n');

    const tsCode = `const res = await fetch("${url}", {\n  method: "${ep.method}",\n  headers: {\n${
      ep.publicRoute ? '' : '    Authorization: `Bearer ${process.env.SPYD_TOKEN}`,\n'
    }${hasBody ? '    "Content-Type": "application/json",\n' : ''}  },${
      bodyJson ? `\n  body: JSON.stringify(${bodyJson.replace(/\n/g, '\n  ')}),` : ''
    }\n});\nconst data = await res.json();`;

    const pyCode = `import os, httpx\n\nwith httpx.Client(verify="tls/ca.crt") as client:\n    res = client.request(\n        "${ep.method}",\n        "${url}",\n${
      ep.publicRoute ? '' : '        headers={"Authorization": f"Bearer {os.environ[\'SPYD_TOKEN\']}"},\n'
    }${bodyJson ? `        json=${inlineJson},\n` : ''}    )\n    print(res.json())`;

    const goCode = `req, _ := http.NewRequest("${ep.method}", "${url}", ${
      inlineJson ? `strings.NewReader(${JSON.stringify(inlineJson)})` : 'nil'
    })\n${ep.publicRoute ? '' : 'req.Header.Set("Authorization", "Bearer " + os.Getenv("SPYD_TOKEN"))\n'}${
      hasBody ? 'req.Header.Set("Content-Type", "application/json")\n' : ''
    }resp, err := httpClient.Do(req)`;

    const javaCode = `HttpRequest req = HttpRequest.newBuilder()\n    .uri(URI.create("${url}"))${
      ep.publicRoute ? '' : '\n    .header("Authorization", "Bearer " + System.getenv("SPYD_TOKEN"))'
    }${
      hasBody
        ? `\n    .header("Content-Type", "application/json")\n    .method("${ep.method}", HttpRequest.BodyPublishers.ofString(${JSON.stringify(inlineJson)}))`
        : `\n    .method("${ep.method}", HttpRequest.BodyPublishers.noBody())`
    }\n    .build();\nHttpResponse<String> res = client.send(req, HttpResponse.BodyHandlers.ofString());`;

    const rustCode = `let res = reqwest_client\n    .request(reqwest::Method::${ep.method}, "${url}")${
      ep.publicRoute ? '' : '\n    .bearer_auth(std::env::var("SPYD_TOKEN")?)'
    }${bodyJson ? `\n    .json(&serde_json::json!(${inlineJson}))` : ''}\n    .send().await?;\nprintln!("{}", res.text().await?);`;

    return [
      { id: 'curl', label: 'cURL', code: curlCode },
      { id: 'ts', label: 'TypeScript', code: tsCode },
      { id: 'py', label: 'Python', code: pyCode },
      { id: 'go', label: 'Go', code: goCode },
      { id: 'java', label: 'Java', code: javaCode },
      { id: 'rust', label: 'Rust', code: rustCode },
    ];
  }
</script>

<Accordion.Root type="multiple" class="space-y-3">
  {#each endpoints as ep (ep.id)}
    <Accordion.Item
      value={ep.id}
      class="overflow-hidden rounded-xl border border-border bg-card shadow-xs transition-colors"
    >
      <Accordion.Header>
        <Accordion.Trigger class="group flex w-full cursor-pointer items-center justify-between gap-4 px-4 py-3.5 text-left hover:bg-muted/40">
          <div class="flex min-w-0 flex-wrap items-center gap-3">
            <span
              class={`inline-flex w-16 shrink-0 items-center justify-center rounded-md border px-2 py-0.5 font-mono text-xs font-semibold ${
                methodColors[ep.method] ?? 'border-border bg-secondary text-secondary-foreground'
              }`}
            >
              {ep.method}
            </span>
            <code class="font-mono text-sm font-semibold text-foreground">{ep.path}</code>
            <span class="text-sm text-muted-foreground">{ep.summary}</span>
          </div>

          <div class="flex shrink-0 items-center gap-2">
            <span class="hidden rounded-md border border-border bg-muted px-2 py-0.5 text-[10.5px] font-medium text-muted-foreground md:inline-block">
              {ep.category}
            </span>
            {#if ep.publicRoute}
              <span class="inline-flex items-center gap-1 rounded-full border border-[var(--success)]/30 bg-[var(--success-soft)] px-2 py-0.5 text-[11px] font-medium text-[var(--success)]">
                <Globe class="size-3" />
                Public
              </span>
            {:else}
              <span class="inline-flex items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] font-medium text-muted-foreground">
                <Lock class="size-3" />
                Bearer
              </span>
            {/if}
            <ChevronDown class="size-4 text-muted-foreground transition-transform duration-200 group-data-[state=open]:rotate-180" />
          </div>
        </Accordion.Trigger>
      </Accordion.Header>

      <Accordion.Content class="border-t border-border bg-muted/20 px-4 py-4 text-sm">
        {#if ep.description}
          <p class="mb-4 text-muted-foreground">{ep.description}</p>
        {/if}

        <div class="mb-5">
          <div class="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">
            Request Examples (Multi-Language)
          </div>
          <CodeTabs items={buildSdkTabs(ep)} defaultValue="curl" compact={true} />
        </div>

        {#if ep.parameters.length > 0}
          <div class="mb-4">
            <div class="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">Parameters</div>
            <div class="overflow-x-auto rounded-lg border border-border bg-card">
              <table class="w-full text-left text-xs">
                <thead class="border-b border-border bg-muted/50 text-muted-foreground">
                  <tr>
                    <th class="px-3 py-2 font-medium">Name</th>
                    <th class="px-3 py-2 font-medium">In</th>
                    <th class="px-3 py-2 font-medium">Required</th>
                    <th class="px-3 py-2 font-medium">Schema</th>
                  </tr>
                </thead>
                <tbody>
                  {#each ep.parameters as p (p.name)}
                    <tr class="border-b border-border last:border-b-0">
                      <td class="px-3 py-2 font-mono font-medium text-foreground">{p.name}</td>
                      <td class="px-3 py-2 text-muted-foreground">{p.in}</td>
                      <td class="px-3 py-2">{p.required ? 'Yes' : 'No'}</td>
                      <td class="px-3 py-2 font-mono text-muted-foreground">{JSON.stringify(p.schema ?? {})}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            </div>
          </div>
        {/if}

        {#if ep.requestSchema}
          <div class="mb-4">
            <div class="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">Request Body Schema</div>
            <pre class="max-h-64 overflow-auto rounded-lg border border-border bg-card p-3 font-mono text-xs leading-relaxed text-foreground"><code>{JSON.stringify(ep.requestSchema, null, 2)}</code></pre>
          </div>
        {:else if ep.sampleBody && Object.keys(ep.sampleBody).length > 0}
          <div class="mb-4">
            <div class="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">Sample JSON Payload</div>
            <pre class="max-h-64 overflow-auto rounded-lg border border-border bg-card p-3 font-mono text-xs leading-relaxed text-foreground"><code>{JSON.stringify(ep.sampleBody, null, 2)}</code></pre>
          </div>
        {/if}

        <div>
          <div class="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">Responses</div>
          <div class="space-y-2">
            {#each ep.responses as res (res.status)}
              <div class="rounded-lg border border-border bg-card p-3">
                <div class="mb-1 flex items-center gap-2.5">
                  <span class="rounded bg-secondary px-2 py-0.5 font-mono text-xs font-semibold text-foreground">
                    {res.status}
                  </span>
                  <span class="text-xs font-medium text-foreground">{res.description}</span>
                </div>
                {#if res.schema}
                  <pre class="mt-2 max-h-56 overflow-auto rounded-md border border-border/70 bg-muted/40 p-2.5 font-mono text-[11px] leading-relaxed text-muted-foreground"><code>{JSON.stringify(res.schema, null, 2)}</code></pre>
                {/if}
              </div>
            {/each}
          </div>
        </div>
      </Accordion.Content>
    </Accordion.Item>
  {/each}
</Accordion.Root>
