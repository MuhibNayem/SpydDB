<script lang="ts">
  import type { Component, Snippet } from "svelte";

  let {
    icon: Icon,
    title,
    description,
    children,
  }: {
    icon: Component;
    title: string;
    description?: string;
    children?: Snippet;
  } = $props();
</script>

<div class="mx-auto flex max-w-sm flex-col items-center text-center">
  <div class="mb-3 grid size-10 place-items-center rounded-lg bg-accent text-accent-foreground">
    <Icon class="size-5" />
  </div>
  <p class="text-sm font-medium">{title}</p>
  {#if description}<p class="mt-1 text-[0.8125rem] leading-relaxed text-muted-foreground">
      {description}
    </p>{/if}
  {#if children}<div class="mt-4 flex gap-2">{@render children()}</div>{/if}
</div>
