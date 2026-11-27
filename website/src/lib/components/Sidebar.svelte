<script lang="ts">
  import { page } from '$app/state';
  import Activity from '@lucide/svelte/icons/activity';
  import BookOpen from '@lucide/svelte/icons/book-open';
  import Cable from '@lucide/svelte/icons/cable';
  import ChevronDown from '@lucide/svelte/icons/chevron-down';
  import Code2 from '@lucide/svelte/icons/code-2';
  import Database from '@lucide/svelte/icons/database';
  import Rocket from '@lucide/svelte/icons/rocket';
  import Server from '@lucide/svelte/icons/server';
  import ShieldCheck from '@lucide/svelte/icons/shield-check';
  import Terminal from '@lucide/svelte/icons/terminal';
  import Workflow from '@lucide/svelte/icons/workflow';
  import manifest from '$lib/generated/manifest.json';

  const iconMap = {
    Rocket,
    Terminal,
    Cable,
    Code2,
    Database,
    ShieldCheck,
    Activity,
    Server,
    Workflow,
    BookOpen,
  } as const;

  let currentPath = $derived(page.url.pathname);
  let collapsed = $state<Record<string, boolean>>({});

  function toggleSection(id: string) {
    collapsed[id] = !collapsed[id];
  }
</script>

<aside class="sticky top-14 hidden h-[calc(100vh-3.5rem)] w-68 shrink-0 overflow-y-auto border-r border-border/80 py-6 pr-4 lg:block">
  <div class="mb-4 flex items-center justify-between px-2.5 text-xs text-muted-foreground">
    <span class="font-medium">Documentation</span>
    <span class="rounded bg-muted px-1.5 py-0.5 font-mono text-[11px]">{manifest.totalDocs} guides</span>
  </div>

  <nav class="space-y-4" aria-label="Documentation sections">
    {#each manifest.sections as section (section.id)}
      {@const IconComp = iconMap[section.icon as keyof typeof iconMap] ?? BookOpen}
      {@const isClosed = Boolean(collapsed[section.id])}
      <div>
        <button
          type="button"
          onclick={() => toggleSection(section.id)}
          class="flex w-full cursor-pointer items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-semibold tracking-wide text-foreground/90 uppercase hover:bg-muted/70"
        >
          <span class="flex items-center gap-2">
            <IconComp class="size-3.5 text-primary" />
            <span>{section.title}</span>
          </span>
          <ChevronDown class={`size-3.5 text-muted-foreground transition-transform ${isClosed ? '-rotate-90' : ''}`} />
        </button>

        {#if !isClosed}
          <ul class="mt-1 space-y-0.5 border-l border-border/80 ml-4 pl-2.5">
            {#each section.items as item (item.slug)}
              {@const href = `/docs/${item.slug}`}
              {@const isActive = currentPath === href}
              <li>
                <a
                  {href}
                  class={`block rounded-md px-2.5 py-1.5 text-[13.5px] leading-snug transition-colors ${
                    isActive
                      ? 'bg-accent font-medium text-accent-foreground'
                      : 'text-muted-foreground hover:bg-muted/70 hover:text-foreground'
                  }`}
                >
                  {item.title}
                </a>
              </li>
            {/each}
          </ul>
        {/if}
      </div>
    {/each}
  </nav>
</aside>
