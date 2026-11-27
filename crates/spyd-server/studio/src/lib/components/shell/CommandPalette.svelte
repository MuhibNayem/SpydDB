<script lang="ts">
  import Table2 from "@lucide/svelte/icons/table-2";
  import Eye from "@lucide/svelte/icons/eye";
  import * as Command from "$lib/components/ui/command";
  import { NAV, TONES } from "$lib/nav";
  import { router } from "$lib/router.svelte";
  import { auth } from "$lib/session.svelte";

  let { open = $bindable(false) }: { open?: boolean } = $props();

  const collections = $derived(auth.catalog?.collections ?? []);
  const views = $derived(auth.catalog?.views ?? []);

  function qualified(schema: string, name: string): string {
    return schema && schema !== "public" ? `${schema}.${name}` : name;
  }

  function go(run: () => void): void {
    open = false;
    run();
  }

  function onKeydown(event: KeyboardEvent): void {
    if (event.key.toLowerCase() === "k" && (event.metaKey || event.ctrlKey)) {
      event.preventDefault();
      open = !open;
    }
  }
</script>

<svelte:window onkeydown={onKeydown} />

<Command.Dialog bind:open title="Go to" description="Jump to a screen or a collection">
  <Command.Input placeholder="Go to a screen or collection…" />
  <Command.List>
    <Command.Empty>Nothing matches.</Command.Empty>
    {#each NAV as group (group.label)}
      <Command.Group heading={group.label}>
        {#each group.items as item (item.id)}
          <Command.Item
            value={`${item.label} ${item.hint}`}
            onSelect={() => go(() => router.go(item.id))}
          >
            <span class={["grid size-6 place-items-center rounded-md", TONES[item.tone].tile]}>
              <item.icon class="size-3.5" />
            </span>
            <span>{item.label}</span>
            <span class="ms-2 truncate text-xs text-muted-foreground">{item.hint}</span>
          </Command.Item>
        {/each}
      </Command.Group>
    {/each}
    {#if collections.length}
      <Command.Group heading="Collections">
        {#each collections as collection (qualified(collection.schema, collection.name))}
          {@const name = qualified(collection.schema, collection.name)}
          <Command.Item
            value={`collection ${name}`}
            onSelect={() => go(() => router.go("data", name))}
          >
            <Table2 />
            <span>{name}</span>
          </Command.Item>
        {/each}
      </Command.Group>
    {/if}
    {#if views.length}
      <Command.Group heading="Views">
        {#each views as view (qualified(view.schema, view.name))}
          {@const name = qualified(view.schema, view.name)}
          <Command.Item value={`view ${name}`} onSelect={() => go(() => router.go("data", name))}>
            <Eye />
            <span>{name}</span>
          </Command.Item>
        {/each}
      </Command.Group>
    {/if}
  </Command.List>
</Command.Dialog>
