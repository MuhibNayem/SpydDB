<script lang="ts">
  import Check from "@lucide/svelte/icons/check";
  import { cn } from "$lib/utils";

  // A multi-select row of toggle chips; selection is shown by a check glyph,
  // not colour alone.
  let {
    options,
    selected = $bindable([]),
    label,
    disabled = false,
  }: {
    options: { value: string; label: string; hint?: string }[];
    selected?: string[];
    label: string;
    disabled?: boolean;
  } = $props();

  function toggle(value: string): void {
    selected = selected.includes(value)
      ? selected.filter((entry) => entry !== value)
      : [...selected, value];
  }
</script>

<div class="flex flex-wrap gap-1.5" role="group" aria-label={label}>
  {#each options as option (option.value)}
    {@const on = selected.includes(option.value)}
    <button
      type="button"
      aria-pressed={on}
      title={option.hint}
      {disabled}
      class={cn(
        "inline-flex h-7 items-center gap-1 rounded-md border px-2.5 text-xs font-medium transition-colors disabled:opacity-50",
        on
          ? "border-primary/40 bg-accent text-accent-foreground"
          : "text-muted-foreground hover:bg-muted hover:text-foreground",
      )}
      onclick={() => toggle(option.value)}
    >
      {#if on}<Check class="size-3" />{/if}
      {option.label}
    </button>
  {/each}
</div>
