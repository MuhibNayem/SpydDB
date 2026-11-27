<script lang="ts">
  import type { Snippet } from "svelte";
  import { Label } from "$lib/components/ui/label";

  let {
    id,
    label,
    hint,
    optional = false,
    children,
  }: { id: string; label: string; hint?: string; optional?: boolean; children: Snippet } = $props();
</script>

<div class="grid gap-1.5">
  <Label for={id}>
    {label}
    {#if optional}<span class="font-normal text-muted-foreground">(optional)</span>{/if}
  </Label>
  {@render children()}
  {#if hint}<p class="text-xs text-muted-foreground">{hint}</p>{/if}
</div>
