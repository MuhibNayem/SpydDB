<script lang="ts">
  import { onMount, type Component } from "svelte";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import { Toaster } from "$lib/components/ui/sonner";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import Shell from "$lib/components/shell/Shell.svelte";
  import Login from "./routes/Login.svelte";
  import { auth } from "$lib/session.svelte";
  import { router, type RouteId } from "$lib/router.svelte";
  import { navItem } from "$lib/nav";
  import "$lib/theme.svelte";

  // Each screen is its own chunk, so the editor and chart libraries load only
  // when a screen that uses them opens.
  const screens: Record<RouteId, () => Promise<{ default: Component }>> = {
    data: () => import("./routes/data/DataView.svelte"),
    schema: () => import("./routes/schema/SchemaView.svelte"),
    search: () => import("./routes/search/SearchView.svelte"),
    query: () => import("./routes/query/QueryView.svelte"),
    security: () => import("./routes/security/SecurityView.svelte"),
    monitor: () => import("./routes/monitor/MonitorView.svelte"),
    apm: () => import("./routes/apm/ApmView.svelte"),
    alerts: () => import("./routes/alerts/AlertsView.svelte"),
  };

  let loaded = $state<{ id: RouteId; component: Component } | null>(null);
  let failure = $state("");

  $effect(() => {
    if (!auth.signedIn) return;
    const id = router.id;
    failure = "";
    screens[id]()
      .then((module) => {
        if (router.id === id) loaded = { id, component: module.default };
      })
      .catch(() => {
        failure = "This screen could not load. Reload the page to try again.";
      });
  });

  onMount(() => {
    void auth.restore();
  });

  $effect(() => {
    document.title = auth.signedIn
      ? `${navItem(router.id).label} · SpydDB Studio`
      : "Sign in · SpydDB Studio";
  });
</script>

<Tooltip.Provider delayDuration={300}>
  {#if auth.restoring}
    <div class="min-h-dvh bg-background"></div>
  {:else if !auth.signedIn}
    <Login />
  {:else}
    <Shell>
      {#if failure}
        <p
          class="m-5 rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive"
          role="alert"
        >
          {failure}
        </p>
      {:else if loaded && loaded.id === router.id}
        <!-- A screen unmounts as soon as the route leaves it, so its effects
             cannot act on another screen's address while the next one loads. -->
        <!-- Switching to another cluster starts the screen afresh against it. -->
        {#key `${loaded.id}\u0000${auth.cluster}`}<loaded.component />{/key}
      {:else}
        <div class="grid flex-1 place-items-center text-muted-foreground">
          <LoaderCircle class="size-5 animate-spin" />
        </div>
      {/if}
    </Shell>
  {/if}
</Tooltip.Provider>
<Toaster />
