<script lang="ts" generics="T extends string">
  import ChevronsUpDown from "@lucide/svelte/icons/chevrons-up-down";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import { Button } from "$lib/components/ui/button";
  import { cn } from "$lib/utils";

  // A custom listbox that replaces the native <select>.
  let {
    value = $bindable(),
    options,
    id,
    label,
    class: className = "",
  }: {
    value: T;
    options: { value: T; label: string; hint?: string }[];
    id?: string;
    /** Accessible name when no visible label points at `id`. */
    label?: string;
    class?: string;
  } = $props();

  const current = $derived(options.find((option) => option.value === value));
</script>

<DropdownMenu.Root>
  <DropdownMenu.Trigger>
    {#snippet child({ props })}
      <Button
        {...props}
        {id}
        type="button"
        variant="outline"
        aria-label={label}
        class={cn("h-9 w-full justify-between font-normal", className)}
      >
        <span class="truncate">{current?.label ?? "Choose…"}</span>
        <ChevronsUpDown class="opacity-50" />
      </Button>
    {/snippet}
  </DropdownMenu.Trigger>
  <DropdownMenu.Content align="start" class="w-(--bits-dropdown-menu-anchor-width) min-w-48">
    <DropdownMenu.RadioGroup bind:value>
      {#each options as option (option.value)}
        <DropdownMenu.RadioItem value={option.value}>
          <span class="flex flex-col">
            <span>{option.label}</span>
            {#if option.hint}<span class="text-xs text-muted-foreground">{option.hint}</span>{/if}
          </span>
        </DropdownMenu.RadioItem>
      {/each}
    </DropdownMenu.RadioGroup>
  </DropdownMenu.Content>
</DropdownMenu.Root>
