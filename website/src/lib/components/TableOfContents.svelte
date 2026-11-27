<script lang="ts">
  import ListTree from '@lucide/svelte/icons/list-tree';

  export interface TocHeading {
    id: string;
    text: string;
    level: number;
  }

  interface Props {
    headings: TocHeading[];
  }

  let { headings }: Props = $props();
  let activeId = $state<string>('');

  $effect(() => {
    if (headings.length === 0) {
      activeId = '';
      return;
    }
    activeId = headings[0]?.id ?? '';

    const observer = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (entry.isIntersecting) {
            activeId = entry.target.id;
            break;
          }
        }
      },
      { rootMargin: '-84px 0px -70% 0px', threshold: 0.1 },
    );

    for (const h of headings) {
      const el = document.getElementById(h.id);
      if (el) observer.observe(el);
    }

    return () => observer.disconnect();
  });
</script>

{#if headings.length > 0}
  <aside class="sticky top-20 hidden h-fit max-h-[calc(100vh-6rem)] w-60 shrink-0 overflow-y-auto pl-4 xl:block">
    <div class="mb-2.5 flex items-center gap-2 text-xs font-semibold tracking-wider text-muted-foreground uppercase">
      <ListTree class="size-3.5" />
      <span>On this page</span>
    </div>

    <ul class="space-y-1 border-l border-border text-[13px]">
      {#each headings as h (h.id)}
        <li>
          <a
            href={`#${h.id}`}
            class={`-ml-px block border-l-2 py-1 transition-colors ${
              h.level === 3 ? 'pl-5' : 'pl-3'
            } ${
              activeId === h.id
                ? 'border-primary font-medium text-primary'
                : 'border-transparent text-muted-foreground hover:border-border hover:text-foreground'
            }`}
          >
            {h.text}
          </a>
        </li>
      {/each}
    </ul>
  </aside>
{/if}
