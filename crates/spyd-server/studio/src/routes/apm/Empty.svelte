<script lang="ts">
  import type { Snippet } from "svelte";
  import Illustration from "./Illustration.svelte";

  let {
    art,
    title,
    description,
    children,
  }: {
    art: "telemetry" | "traces" | "map" | "errors" | "browser" | "monitors" | "profiles";
    title: string;
    description?: string;
    children?: Snippet;
  } = $props();
</script>

<div class="mx-auto flex max-w-md flex-col items-center px-6 py-10 text-center">
  <Illustration kind={art} />
  <p class="mt-3 text-sm font-medium">{title}</p>
  {#if description}
    <p class="mt-1 text-[0.8125rem] leading-relaxed text-muted-foreground">{description}</p>
  {/if}
  {#if children}<div class="mt-4 flex flex-wrap justify-center gap-2">
      {@render children()}
    </div>{/if}
</div>
