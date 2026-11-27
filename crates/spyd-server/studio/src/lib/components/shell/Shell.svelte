<script lang="ts">
  import type { Snippet } from "svelte";
  import Search from "@lucide/svelte/icons/search";
  import * as Sidebar from "$lib/components/ui/sidebar";
  import * as Breadcrumb from "$lib/components/ui/breadcrumb";
  import { Separator } from "$lib/components/ui/separator";
  import { Kbd } from "$lib/components/ui/kbd";
  import AppSidebar from "./AppSidebar.svelte";
  import DatabaseSwitcher from "./DatabaseSwitcher.svelte";
  import ClusterSwitcher from "./ClusterSwitcher.svelte";
  import Globe from "@lucide/svelte/icons/globe";
  import { auth } from "$lib/session.svelte";
  import { ENVIRONMENT_LABEL, fleet } from "$lib/fleet.svelte";
  import { toast } from "svelte-sonner";
  import CommandPalette from "./CommandPalette.svelte";
  import { navItem } from "$lib/nav";
  import { router } from "$lib/router.svelte";

  let { children }: { children: Snippet } = $props();

  let paletteOpen = $state(false);
  const current = $derived(navItem(router.id));

  /** A readable label for a path segment: a section name, or a shortened ID. */
  function crumb(segment: string, index: number): string {
    if (index === 0) {
      const section = current.children?.find((child) => child.id === segment);
      if (section) return section.label;
    }
    return /^[0-9a-f]{16,}$/i.test(segment) ? segment.slice(0, 8) : segment;
  }
  const isMac = /Mac|iPhone|iPad/.test(navigator.platform);
</script>

<Sidebar.Provider>
  <AppSidebar />
  <Sidebar.Inset class="h-svh min-w-0 overflow-hidden">
    <header
      class="sticky top-0 z-20 flex h-12 shrink-0 items-center gap-2 border-b bg-background/85 px-3 backdrop-blur"
    >
      <Sidebar.Trigger class="text-muted-foreground" />
      <Separator orientation="vertical" class="mx-1 data-[orientation=vertical]:h-4" />
      <Breadcrumb.Root>
        <Breadcrumb.List>
          <Breadcrumb.Item>
            {#if router.rest.length}
              <Breadcrumb.Link
                href={router.href(router.id)}
                onclick={(event: MouseEvent) => {
                  event.preventDefault();
                  router.go(router.id);
                }}
              >
                {current.label}
              </Breadcrumb.Link>
            {:else}
              <Breadcrumb.Page>{current.label}</Breadcrumb.Page>
            {/if}
          </Breadcrumb.Item>
          {#each router.rest as segment, index (index)}
            <Breadcrumb.Separator />
            <Breadcrumb.Item>
              <Breadcrumb.Page class="max-w-64 truncate">{crumb(segment, index)}</Breadcrumb.Page>
            </Breadcrumb.Item>
          {/each}
        </Breadcrumb.List>
      </Breadcrumb.Root>

      <div class="ms-auto flex items-center gap-2">
        <button
          type="button"
          class="hidden h-8 w-64 items-center gap-2 rounded-md border px-2.5 text-sm text-muted-foreground transition-colors hover:bg-muted hover:text-foreground lg:flex"
          onclick={() => (paletteOpen = true)}
        >
          <Search class="size-4" />
          <span>Go to…</span>
          <Kbd class="ms-auto">{isMac ? "⌘" : "Ctrl"} K</Kbd>
        </button>
        <ClusterSwitcher />
        <DatabaseSwitcher />
      </div>
    </header>
    {#if auth.cluster}
      {@const viewed = fleet.clusters.find((cluster) => cluster.name === auth.cluster)}
      <div
        class="flex items-center gap-2 border-b bg-accent/60 px-4 py-1.5 text-xs text-accent-foreground"
        role="status"
      >
        <Globe class="size-3.5 shrink-0" />
        <span>
          Viewing the linked cluster <span class="font-medium">{auth.cluster}</span>{viewed
            ? ` · ${ENVIRONMENT_LABEL[viewed.environment]}`
            : ""}. Everything you do here runs there, with your own permissions on that cluster.
        </span>
        <button
          type="button"
          class="ms-auto rounded px-2 py-0.5 font-medium hover:bg-background/60"
          onclick={() =>
            auth
              .switchCluster("")
              .catch((error: unknown) =>
                toast.error(error instanceof Error ? error.message : "Could not switch back."),
              )}
        >
          Back to this cluster
        </button>
      </div>
    {/if}
    <main class="flex min-h-0 flex-1 flex-col overflow-y-auto">
      {@render children()}
    </main>
  </Sidebar.Inset>
</Sidebar.Provider>
<CommandPalette bind:open={paletteOpen} />
