<script lang="ts">
  import type { Component, Snippet } from "svelte";
  import { TONES, type Tone } from "$lib/nav";

  let {
    title,
    description,
    icon: Icon,
    tone = "blue",
    meta,
    actions,
  }: {
    title: string;
    description?: string;
    icon?: Component;
    tone?: Tone;
    meta?: Snippet;
    actions?: Snippet;
  } = $props();
</script>

<div class="flex flex-wrap items-start gap-x-6 gap-y-3">
  {#if Icon}
    <span class={["grid size-9 shrink-0 place-items-center rounded-lg", TONES[tone].tile]}>
      <Icon class="size-[18px]" />
    </span>
  {/if}
  <div class="min-w-0 flex-1">
    <div class="flex min-w-0 items-center gap-2.5">
      <h1 class="truncate text-lg font-semibold tracking-tight">{title}</h1>
      {#if meta}{@render meta()}{/if}
    </div>
    {#if description}<p class="mt-0.5 text-[0.8125rem] text-muted-foreground">{description}</p>{/if}
  </div>
  {#if actions}<div class="flex shrink-0 items-center gap-2">{@render actions()}</div>{/if}
</div>
