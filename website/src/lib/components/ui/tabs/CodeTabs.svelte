<script lang="ts">
  import { Tabs } from 'bits-ui';
  import Check from '@lucide/svelte/icons/check';
  import Copy from '@lucide/svelte/icons/copy';

  export interface CodeTabItem {
    id: string;
    label: string;
    badge?: string;
    filename?: string;
    code: string;
    html?: string;
  }

  interface Props {
    items: CodeTabItem[];
    defaultValue?: string;
    compact?: boolean;
  }

  let { items, defaultValue, compact = false }: Props = $props();
  let active = $derived(defaultValue ?? items[0]?.id ?? '');
  let copiedId = $state<string | null>(null);

  async function copyTab(item: CodeTabItem) {
    try {
      await navigator.clipboard.writeText(item.code);
      copiedId = item.id;
      setTimeout(() => {
        if (copiedId === item.id) copiedId = null;
      }, 1600);
    } catch {
      // ignore clipboard errors
    }
  }
</script>

<Tabs.Root bind:value={active} class="w-full overflow-hidden rounded-xl border border-border bg-card shadow-xs">
  <div class="flex items-center justify-between gap-2 border-b border-border bg-muted/70 px-2.5 py-2">
    <Tabs.List class="flex min-w-0 flex-1 items-center gap-1 overflow-x-auto pb-0.5 sm:pb-0">
      {#each items as item (item.id)}
        <Tabs.Trigger
          value={item.id}
          class="inline-flex shrink-0 cursor-pointer items-center gap-1.5 rounded-lg border border-transparent px-2.5 py-1 text-xs font-medium text-muted-foreground hover:text-foreground data-[state=active]:border-border data-[state=active]:bg-card data-[state=active]:text-foreground data-[state=active]:shadow-xs"
        >
          <span>{item.label}</span>
          {#if item.badge}
            <span class="hidden rounded bg-secondary px-1.5 py-0.5 font-mono text-[10px] text-secondary-foreground xl:inline-block">
              {item.badge}
            </span>
          {/if}
        </Tabs.Trigger>
      {/each}
    </Tabs.List>

    {#each items as item (item.id)}
      {#if active === item.id}
        <button
          type="button"
          onclick={() => copyTab(item)}
          class="inline-flex shrink-0 cursor-pointer items-center gap-1.5 rounded-md border border-border bg-card px-2.5 py-1 text-xs font-medium text-foreground hover:border-primary/40 hover:bg-accent"
        >
          {#if copiedId === item.id}
            <Check class="size-3.5 text-[var(--success)]" />
            <span class="text-[var(--success)]">Copied</span>
          {:else}
            <Copy class="size-3.5" />
            <span>Copy</span>
          {/if}
        </button>
      {/if}
    {/each}
  </div>

  {#each items as item (item.id)}
    <Tabs.Content value={item.id} class="m-0 bg-card outline-none">
      {#if item.filename}
        <div class="border-b border-border/70 bg-muted/35 px-4 py-1.5 font-mono text-[11px] text-muted-foreground">
          {item.filename}
        </div>
      {/if}
      {#if item.html}
        <div class={`overflow-x-auto leading-relaxed ${compact ? 'px-4 py-3 text-xs' : 'px-5 py-4 text-[13.5px]'}`}>
          {@html item.html}
        </div>
      {:else}
        <pre class={`overflow-x-auto font-mono leading-relaxed text-foreground ${compact ? 'px-4 py-3 text-xs' : 'px-5 py-4 text-[13.5px]'}`}><code>{item.code}</code></pre>
      {/if}
    </Tabs.Content>
  {/each}
</Tabs.Root>
