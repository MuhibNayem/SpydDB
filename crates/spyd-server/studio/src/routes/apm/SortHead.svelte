<script lang="ts" generics="K extends string">
  import ArrowDown from "@lucide/svelte/icons/arrow-down";
  import ArrowUp from "@lucide/svelte/icons/arrow-up";
  import type { Sorter } from "./sort.svelte";

  let {
    sorter,
    column,
    label,
    numeric = false,
    class: className = "",
  }: { sorter: Sorter<K>; column: K; label: string; numeric?: boolean; class?: string } = $props();

  const active = $derived(sorter.key === column);
</script>

<th
  scope="col"
  class={["px-3 py-2 font-normal", numeric ? "text-right" : "text-left", className]}
  aria-sort={active ? (sorter.desc ? "descending" : "ascending") : "none"}
>
  <button
    type="button"
    class={[
      "group/sort inline-flex items-center gap-1 rounded text-2xs whitespace-nowrap transition-colors hover:text-foreground",
      active ? "text-foreground" : "text-muted-foreground",
      numeric && "flex-row-reverse",
    ]}
    onclick={() => sorter.toggle(column)}
  >
    {label}
    {#if active}
      {#if sorter.desc}<ArrowDown class="size-3" />{:else}<ArrowUp class="size-3" />{/if}
    {:else}
      <ArrowDown class="size-3 opacity-0 transition-opacity group-hover/sort:opacity-40" />
    {/if}
  </button>
</th>
