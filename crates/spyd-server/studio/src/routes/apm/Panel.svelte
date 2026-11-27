<script lang="ts">
  import type { Snippet } from "svelte";
  import { cn } from "$lib/utils";

  let {
    title,
    subtitle,
    actions,
    children,
    class: className = "",
    flush = false,
  }: {
    title?: string;
    subtitle?: string;
    actions?: Snippet;
    children: Snippet;
    class?: string;
    /** No inner padding, for tables that run edge to edge. */
    flush?: boolean;
  } = $props();
</script>

<section class={cn("flex min-w-0 flex-col rounded-xl border bg-card shadow-panel", className)}>
  {#if title || actions}
    <header class="flex min-h-11 items-center gap-3 px-4 pt-3 pb-1">
      <div class="min-w-0 flex-1">
        {#if title}<h2 class="truncate text-[0.8125rem] font-medium">{title}</h2>{/if}
        {#if subtitle}<p class="truncate text-2xs text-muted-foreground">{subtitle}</p>{/if}
      </div>
      {#if actions}<div class="flex shrink-0 items-center gap-1.5">{@render actions()}</div>{/if}
    </header>
  {/if}
  <div class={cn("min-w-0 flex-1", !flush && "px-4 pt-1 pb-3")}>
    {@render children()}
  </div>
</section>
