<script lang="ts">
  import { page } from '$app/state';
  import { Dialog } from 'bits-ui';
  import X from '@lucide/svelte/icons/x';
  import manifest from '$lib/generated/manifest.json';

  interface Props {
    open?: boolean;
  }

  let { open = $bindable(false) }: Props = $props();
  let currentPath = $derived(page.url.pathname);
</script>

<Dialog.Root bind:open>
  <Dialog.Portal>
    <Dialog.Overlay class="fixed inset-0 z-50 bg-background/60 backdrop-blur-xs" />
    <Dialog.Content
      class="fixed inset-y-0 left-0 z-50 flex h-full w-[min(86vw,320px)] flex-col border-r border-border bg-card text-foreground shadow-[var(--shadow-float)] outline-none"
    >
      <div class="flex items-center justify-between border-b border-border px-4 py-3">
        <div class="flex items-center gap-2.5">
          <img src="/icon.svg" alt="SpydDB" class="size-6" />
          <span class="text-sm font-semibold tracking-tight">SpydDB Docs</span>
        </div>
        <Dialog.Close
          class="inline-flex size-8 cursor-pointer items-center justify-center rounded-lg text-muted-foreground hover:bg-accent hover:text-foreground"
          aria-label="Close navigation menu"
        >
          <X class="size-4" />
        </Dialog.Close>
      </div>

      <nav class="flex-1 overflow-y-auto px-3 py-4" aria-label="Mobile navigation">
        <div class="mb-4 flex flex-col gap-1 border-b border-border pb-4 text-sm font-medium">
          <a href="/" onclick={() => (open = false)} class="rounded-lg px-2.5 py-1.5 hover:bg-accent">Home</a>
          <a href="/docs/getting-started" onclick={() => (open = false)} class="rounded-lg px-2.5 py-1.5 hover:bg-accent">Documentation</a>
          <a href="/docs/api-reference" onclick={() => (open = false)} class="rounded-lg px-2.5 py-1.5 hover:bg-accent">API Reference</a>
        </div>

        <div class="space-y-5">
          {#each manifest.sections as section (section.id)}
            <div>
              <div class="px-2.5 pb-1.5 text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                {section.title}
              </div>
              <ul class="space-y-0.5">
                {#each section.items as item (item.slug)}
                  {@const href = `/docs/${item.slug}`}
                  {@const isActive = currentPath === href}
                  <li>
                    <a
                      {href}
                      onclick={() => (open = false)}
                      class={`block rounded-md px-2.5 py-1.5 text-sm transition-colors ${
                        isActive
                          ? 'bg-accent font-medium text-accent-foreground'
                          : 'text-muted-foreground hover:bg-muted hover:text-foreground'
                      }`}
                    >
                      {item.title}
                    </a>
                  </li>
                {/each}
              </ul>
            </div>
          {/each}
        </div>
      </nav>
    </Dialog.Content>
  </Dialog.Portal>
</Dialog.Root>
