<script lang="ts">
  import { page } from '$app/state';
  import Menu from '@lucide/svelte/icons/menu';
  import Moon from '@lucide/svelte/icons/moon';
  import Search from '@lucide/svelte/icons/search';
  import Sun from '@lucide/svelte/icons/sun';
  import { docsTheme } from '$lib/theme.svelte';
  import Badge from '$lib/components/ui/badge/Badge.svelte';

  interface Props {
    onOpenSearch: () => void;
    onOpenMobileNav: () => void;
  }

  let { onOpenSearch, onOpenMobileNav }: Props = $props();
  let path = $derived(page.url.pathname);

  const navLinks = [
    {
      href: '/docs/getting-started',
      label: 'Docs',
      match: (p: string) =>
        p.startsWith('/docs') &&
        !p.startsWith('/docs/api-reference') &&
        !p.startsWith('/docs/spydql') &&
        !p.startsWith('/docs/sdks') &&
        p !== '/docs/studio' &&
        p !== '/docs/operations',
    },
    { href: '/docs/spydql-overview', label: 'SpydQL', match: (p: string) => p.startsWith('/docs/spydql') },
    { href: '/docs/sdks/overview', label: 'SDKs', match: (p: string) => p.startsWith('/docs/sdks') },
    { href: '/docs/api-reference', label: 'API Reference', match: (p: string) => p === '/docs/api-reference' },
    { href: '/docs/studio', label: 'Studio', match: (p: string) => p === '/docs/studio' },
    { href: '/docs/operations', label: 'Operations', match: (p: string) => p === '/docs/operations' },
  ];
</script>

<header class="sticky top-0 z-40 border-b border-border/80 bg-background/85 backdrop-blur-md">
  <div class="mx-auto flex h-14 max-w-[1440px] items-center justify-between gap-4 px-4 sm:px-6 lg:px-8">
    <div class="flex items-center gap-3">
      <button
        type="button"
        onclick={onOpenMobileNav}
        class="inline-flex size-8 cursor-pointer items-center justify-center rounded-lg border border-border bg-card text-foreground lg:hidden"
        aria-label="Open menu"
      >
        <Menu class="size-4" />
      </button>

      <a href="/" class="flex items-center gap-2.5 text-foreground no-underline">
        <img src="/icon.svg" alt="SpydDB" class="size-7" />
        <span class="text-base font-semibold tracking-tight">SpydDB</span>
      </a>
      <Badge variant="info" class="hidden sm:inline-flex font-mono text-[11px]">1.0.0-rc.1</Badge>
    </div>

    <nav class="hidden items-center gap-1 lg:flex" aria-label="Primary">
      {#each navLinks as item (item.href)}
        {@const active = item.match(path)}
        <a
          href={item.href}
          class={`rounded-lg px-3 py-1.5 text-sm font-medium transition-colors ${
            active
              ? 'bg-accent text-accent-foreground'
              : 'text-muted-foreground hover:bg-muted hover:text-foreground'
          }`}
        >
          {item.label}
        </a>
      {/each}
    </nav>

    <div class="flex items-center gap-2">
      <button
        type="button"
        onclick={onOpenSearch}
        class="inline-flex h-8 w-44 cursor-pointer items-center justify-between gap-2 rounded-lg border border-border bg-card px-2.5 text-xs text-muted-foreground shadow-xs transition-colors hover:border-primary/40 hover:text-foreground sm:w-56"
        aria-label="Search documentation"
      >
        <span class="flex items-center gap-2">
          <Search class="size-3.5" />
          <span>Search docs...</span>
        </span>
        <kbd class="hidden rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] sm:inline-block">⌘K</kbd>
      </button>

      <button
        type="button"
        onclick={() => docsTheme.toggle()}
        class="inline-flex size-8 cursor-pointer items-center justify-center rounded-lg border border-border bg-card text-muted-foreground shadow-xs transition-colors hover:border-primary/40 hover:text-foreground"
        aria-label={docsTheme.current === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'}
        title={docsTheme.current === 'dark' ? 'Switch to Sea-Glass Light' : 'Switch to Obsidian Dark'}
      >
        {#if docsTheme.current === 'dark'}
          <Sun class="size-4" />
        {:else}
          <Moon class="size-4" />
        {/if}
      </button>
    </div>
  </div>
</header>
