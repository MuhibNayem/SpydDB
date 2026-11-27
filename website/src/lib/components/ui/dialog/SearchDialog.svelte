<script lang="ts">
  import { goto } from '$app/navigation';
  import { Dialog } from 'bits-ui';
  import CornerDownLeft from '@lucide/svelte/icons/corner-down-left';
  import FileText from '@lucide/svelte/icons/file-text';
  import Hash from '@lucide/svelte/icons/hash';
  import Search from '@lucide/svelte/icons/search';
  import X from '@lucide/svelte/icons/x';
  import searchIndex from '$lib/generated/search-index.json';

  interface Props {
    open?: boolean;
  }

  let { open = $bindable(false) }: Props = $props();
  let query = $state('');
  let selectedIndex = $state(0);
  let inputEl = $state<HTMLInputElement | null>(null);

  interface SearchHit {
    href: string;
    title: string;
    sectionTitle: string;
    subtitle: string;
    kind: 'page' | 'heading';
  }

  let results = $derived.by<SearchHit[]>(() => {
    const q = query.trim().toLowerCase();
    if (!q) {
      return searchIndex.slice(0, 8).map((doc) => ({
        href: `/docs/${doc.slug}`,
        title: doc.navTitle ?? doc.title,
        sectionTitle: doc.sectionTitle,
        subtitle: doc.description,
        kind: 'page',
      }));
    }

    const scored: Array<{ score: number; hit: SearchHit }> = [];
    for (const doc of searchIndex) {
      const label = (doc.navTitle ?? doc.title).toLowerCase();
      const title = doc.title.toLowerCase();
      const desc = doc.description.toLowerCase();
      const excerpt = doc.excerpt.toLowerCase();

      let score = 0;
      if (label === q || title === q) score += 120;
      else if (label.includes(q) || title.includes(q)) score += 75;
      if (desc.includes(q)) score += 35;
      if (excerpt.includes(q)) score += 15;

      if (score > 0) {
        scored.push({
          score,
          hit: {
            href: `/docs/${doc.slug}`,
            title: doc.navTitle ?? doc.title,
            sectionTitle: doc.sectionTitle,
            subtitle: doc.description,
            kind: 'page',
          },
        });
      }

      for (const heading of doc.headings) {
        if (heading.text.toLowerCase().includes(q)) {
          scored.push({
            score: 48,
            hit: {
              href: `/docs/${doc.slug}#${heading.id}`,
              title: heading.text,
              sectionTitle: `${doc.sectionTitle} · ${doc.navTitle ?? doc.title}`,
              subtitle: `Jump to section in ${doc.navTitle ?? doc.title}`,
              kind: 'heading',
            },
          });
        }
      }
    }

    return scored
      .sort((a, b) => b.score - a.score)
      .slice(0, 12)
      .map((s) => s.hit);
  });

  $effect(() => {
    void query;
    selectedIndex = 0;
  });

  $effect(() => {
    if (open) {
      setTimeout(() => inputEl?.focus(), 20);
    } else {
      query = '';
      selectedIndex = 0;
    }
  });

  function navigateTo(href: string) {
    open = false;
    void goto(href);
  }

  function handleKeydown(e: KeyboardEvent) {
    if (results.length === 0) return;
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      selectedIndex = (selectedIndex + 1) % results.length;
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      selectedIndex = (selectedIndex - 1 + results.length) % results.length;
    } else if (e.key === 'Enter') {
      e.preventDefault();
      const hit = results[selectedIndex];
      if (hit) navigateTo(hit.href);
    }
  }
</script>

<Dialog.Root bind:open>
  <Dialog.Portal>
    <Dialog.Overlay class="fixed inset-0 z-50 bg-background/60 backdrop-blur-xs" />
    <Dialog.Content
      class="fixed top-[14vh] left-1/2 z-50 w-[min(92vw,640px)] -translate-x-1/2 overflow-hidden rounded-xl border border-border bg-popover text-popover-foreground shadow-[var(--shadow-float)] outline-none"
      onkeydown={handleKeydown}
    >
      <div class="flex items-center gap-3 border-b border-border px-4 py-3">
        <Search class="size-4 shrink-0 text-muted-foreground" />
        <input
          bind:this={inputEl}
          bind:value={query}
          type="text"
          placeholder="Search SpydDB documentation (SpydQL, pgwire, RBAC, APM, Raft...)"
          class="w-full bg-transparent text-sm text-foreground placeholder:text-muted-foreground focus:outline-none"
          aria-label="Search documentation"
        />
        <Dialog.Close
          class="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground"
          aria-label="Close search"
        >
          <X class="size-4" />
        </Dialog.Close>
      </div>

      <div class="max-h-[58vh] overflow-y-auto p-2">
        {#if results.length === 0}
          <div class="px-4 py-10 text-center text-sm text-muted-foreground">
            No matching documentation sections found for <span class="font-medium text-foreground">"{query}"</span>.
          </div>
        {:else}
          <ul class="space-y-1">
            {#each results as hit, idx (hit.href)}
              <li>
                <button
                  type="button"
                  onclick={() => navigateTo(hit.href)}
                  onmouseenter={() => (selectedIndex = idx)}
                  class={`flex w-full cursor-pointer items-center justify-between gap-3 rounded-lg px-3 py-2.5 text-left transition-colors ${
                    idx === selectedIndex ? 'bg-accent text-accent-foreground' : 'hover:bg-muted/70'
                  }`}
                >
                  <div class="flex min-w-0 items-start gap-2.5">
                    {#if hit.kind === 'heading'}
                      <Hash class="mt-0.5 size-4 shrink-0 text-primary" />
                    {:else}
                      <FileText class="mt-0.5 size-4 shrink-0 text-primary" />
                    {/if}
                    <div class="min-w-0">
                      <div class="truncate text-sm font-medium text-foreground">{hit.title}</div>
                      <div class="truncate text-xs text-muted-foreground">
                        {hit.sectionTitle} — {hit.subtitle}
                      </div>
                    </div>
                  </div>
                  {#if idx === selectedIndex}
                    <CornerDownLeft class="size-3.5 shrink-0 text-muted-foreground" />
                  {/if}
                </button>
              </li>
            {/each}
          </ul>
        {/if}
      </div>

      <div class="flex items-center justify-between border-t border-border bg-muted/50 px-4 py-2 text-[11px] text-muted-foreground">
        <div class="flex items-center gap-3">
          <span><kbd class="rounded border border-border bg-card px-1.5 py-0.5 font-mono">↑</kbd> <kbd class="rounded border border-border bg-card px-1.5 py-0.5 font-mono">↓</kbd> navigate</span>
          <span><kbd class="rounded border border-border bg-card px-1.5 py-0.5 font-mono">Enter</kbd> open</span>
        </div>
        <span><kbd class="rounded border border-border bg-card px-1.5 py-0.5 font-mono">Esc</kbd> close</span>
      </div>
    </Dialog.Content>
  </Dialog.Portal>
</Dialog.Root>
