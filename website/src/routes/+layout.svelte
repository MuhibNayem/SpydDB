<script lang="ts">
  import type { Snippet } from 'svelte';
  import '../app.css';
  import Navbar from '$lib/components/Navbar.svelte';
  import SearchDialog from '$lib/components/ui/dialog/SearchDialog.svelte';
  import MobileNavSheet from '$lib/components/ui/sheet/MobileNavSheet.svelte';

  interface Props {
    children: Snippet;
  }

  let { children }: Props = $props();
  let searchOpen = $state(false);
  let mobileNavOpen = $state(false);

  function handleWindowKeydown(e: KeyboardEvent) {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      searchOpen = !searchOpen;
    }
  }
</script>

<svelte:window onkeydown={handleWindowKeydown} />

<div class="relative flex min-h-screen flex-col bg-background text-foreground">
  <Navbar onOpenSearch={() => (searchOpen = true)} onOpenMobileNav={() => (mobileNavOpen = true)} />
  <div class="flex-1">
    {@render children()}
  </div>
  <SearchDialog bind:open={searchOpen} />
  <MobileNavSheet bind:open={mobileNavOpen} />
</div>
