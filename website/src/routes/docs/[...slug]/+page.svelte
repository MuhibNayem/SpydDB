<script lang="ts">
  import ArrowLeft from '@lucide/svelte/icons/arrow-left';
  import ArrowRight from '@lucide/svelte/icons/arrow-right';
  import BookOpen from '@lucide/svelte/icons/book-open';
  import ChevronRight from '@lucide/svelte/icons/chevron-right';
  import Clock from '@lucide/svelte/icons/clock';
  import Badge from '$lib/components/ui/badge/Badge.svelte';
  import TableOfContents from '$lib/components/TableOfContents.svelte';
  import type { PageData } from './$types';

  interface Props {
    data: PageData;
  }

  let { data }: Props = $props();
  let doc = $derived(data.doc);
  let proseRoot = $state<HTMLElement | null>(null);

  $effect(() => {
    // Re-run whenever rendered HTML changes so every copy button works cleanly
    void doc.slug;
    if (!proseRoot) return;
    const buttons = proseRoot.querySelectorAll<HTMLButtonElement>('.copy-code-btn');
    const cleanups: Array<() => void> = [];

    for (const btn of buttons) {
      const handler = async () => {
        const block = btn.closest('.code-block');
        const codeEl = block?.querySelector('pre code');
        const text = codeEl?.textContent ?? '';
        try {
          await navigator.clipboard.writeText(text);
          const original = btn.textContent ?? 'Copy';
          btn.textContent = 'Copied';
          setTimeout(() => {
            btn.textContent = original;
          }, 1500);
        } catch {
          // ignore clipboard errors
        }
      };
      btn.addEventListener('click', handler);
      cleanups.push(() => btn.removeEventListener('click', handler));
    }

    return () => {
      for (const cleanup of cleanups) cleanup();
    };
  });
</script>

<svelte:head>
  <title>{doc.title} · SpydDB Docs</title>
  <meta name="description" content={doc.description} />
</svelte:head>

<div class="flex gap-8">
  <article class="min-w-0 flex-1 max-w-[790px]">
    <!-- Breadcrumb -->
    <nav class="mb-4 flex items-center gap-1.5 text-xs text-muted-foreground" aria-label="Breadcrumb">
      <a href="/docs/getting-started" class="hover:text-foreground">Docs</a>
      <ChevronRight class="size-3.5" />
      <span>{doc.sectionTitle}</span>
      <ChevronRight class="size-3.5" />
      <span class="font-medium text-foreground">{doc.navTitle}</span>
    </nav>

    <!-- Document Title Header -->
    <header class="mb-8 border-b border-border pb-6">
      <h1 class="text-3xl font-bold tracking-tight text-foreground sm:text-4xl">
        {doc.title}
      </h1>
      {#if doc.description}
        <p class="mt-3 text-base leading-relaxed text-muted-foreground">
          {doc.description}
        </p>
      {/if}

      <div class="mt-4 flex flex-wrap items-center gap-2.5 text-xs">
        <Badge variant="info">
          <Clock class="size-3" />
          <span>{doc.readingMinutes} min read</span>
        </Badge>
        <Badge variant="outline" class="text-[11px]">
          <BookOpen class="size-3" />
          <span>{doc.sectionTitle}</span>
        </Badge>
      </div>
    </header>

    <!-- Compiled Markdown Prose -->
    <div bind:this={proseRoot} class="prose-spyd">
      {@html doc.html}
    </div>

    <!-- Previous / Next Navigation Cards -->
    <footer class="mt-14 grid gap-4 border-t border-border pt-6 sm:grid-cols-2">
      {#if doc.prev}
        <a
          href={`/docs/${doc.prev.slug}`}
          class="group flex flex-col justify-between rounded-xl border border-border bg-card p-4 transition-colors hover:border-primary/40 hover:bg-muted/30"
        >
          <span class="flex items-center gap-1.5 text-xs text-muted-foreground">
            <ArrowLeft class="size-3.5 transition-transform group-hover:-translate-x-0.5" />
            <span>Previous · {doc.prev.sectionTitle}</span>
          </span>
          <span class="mt-1.5 text-sm font-semibold text-foreground">{doc.prev.title}</span>
        </a>
      {:else}
        <div></div>
      {/if}

      {#if doc.next}
        <a
          href={`/docs/${doc.next.slug}`}
          class="group flex flex-col items-end justify-between rounded-xl border border-border bg-card p-4 text-right transition-colors hover:border-primary/40 hover:bg-muted/30"
        >
          <span class="flex items-center gap-1.5 text-xs text-muted-foreground">
            <span>Next · {doc.next.sectionTitle}</span>
            <ArrowRight class="size-3.5 transition-transform group-hover:translate-x-0.5" />
          </span>
          <span class="mt-1.5 text-sm font-semibold text-foreground">{doc.next.title}</span>
        </a>
      {/if}
    </footer>
  </article>

  <TableOfContents headings={doc.toc} />
</div>
