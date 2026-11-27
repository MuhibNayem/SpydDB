<script lang="ts">
  import Check from "@lucide/svelte/icons/check";
  import ChevronsUpDown from "@lucide/svelte/icons/chevrons-up-down";
  import DatabaseIcon from "@lucide/svelte/icons/database";
  import { toast } from "svelte-sonner";
  import * as Popover from "$lib/components/ui/popover";
  import * as Command from "$lib/components/ui/command";
  import { Button } from "$lib/components/ui/button";
  import { auth } from "$lib/session.svelte";

  let open = $state(false);
  const databases = $derived(
    auth.session?.databases.length ? auth.session.databases : [auth.database],
  );

  async function choose(name: string): Promise<void> {
    open = false;
    try {
      await auth.switchDatabase(name);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not switch database.");
    }
  }
</script>

<Popover.Root bind:open>
  <Popover.Trigger>
    {#snippet child({ props })}
      <Button
        {...props}
        variant="outline"
        size="sm"
        class="h-8 gap-2 font-normal"
        aria-label="Active database"
      >
        <DatabaseIcon class="text-muted-foreground" />
        <span class="max-w-40 truncate font-medium">{auth.database}</span>
        <ChevronsUpDown class="text-muted-foreground" />
      </Button>
    {/snippet}
  </Popover.Trigger>
  <Popover.Content class="w-60 p-0" align="end">
    <Command.Root>
      {#if databases.length > 6}<Command.Input placeholder="Find a database" />{/if}
      <Command.List>
        <Command.Empty>No database found.</Command.Empty>
        <Command.Group heading="Databases">
          {#each databases as name (name)}
            <Command.Item value={name} onSelect={() => choose(name)}>
              <span class="truncate">{name}</span>
              {#if name === auth.database}<Check class="ms-auto" />{/if}
            </Command.Item>
          {/each}
        </Command.Group>
      </Command.List>
    </Command.Root>
  </Popover.Content>
</Popover.Root>
