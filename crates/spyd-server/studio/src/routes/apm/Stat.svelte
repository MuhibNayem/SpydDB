<script lang="ts">
  import type { Snippet } from "svelte";

  // One headline figure. Used sparingly, for values not shown anywhere else.
  let {
    label,
    value,
    hint,
    tone = "default",
    children,
  }: {
    label: string;
    value: string;
    hint?: string;
    tone?: "default" | "error";
    children?: Snippet;
  } = $props();
</script>

<div class="flex min-w-0 flex-col gap-0.5">
  <p class="text-2xs text-muted-foreground">{label}</p>
  <p
    class={[
      "tabular text-lg leading-tight font-semibold tracking-tight",
      tone === "error" && "text-destructive",
    ]}
  >
    {value}
  </p>
  {#if hint}<p class="tabular truncate text-2xs text-muted-foreground">{hint}</p>{/if}
  {#if children}{@render children()}{/if}
</div>
