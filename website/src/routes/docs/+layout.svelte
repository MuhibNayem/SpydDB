<script lang="ts">
  import type { Snippet } from 'svelte';
  import Sidebar from '$lib/components/Sidebar.svelte';

  interface Props {
    children: Snippet;
  }

  let { children }: Props = $props();
</script>

<div class="mx-auto flex w-full max-w-[1440px] gap-6 px-4 sm:px-6 lg:px-8">
  <Sidebar />
  <div class="min-w-0 flex-1 py-8 lg:py-10">
    {@render children()}
  </div>
</div>
