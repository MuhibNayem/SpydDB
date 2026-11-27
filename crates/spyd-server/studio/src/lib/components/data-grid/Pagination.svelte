<script lang="ts">
  import ChevronDown from "@lucide/svelte/icons/chevron-down";
  import ChevronLeft from "@lucide/svelte/icons/chevron-left";
  import ChevronRight from "@lucide/svelte/icons/chevron-right";
  import ChevronsLeft from "@lucide/svelte/icons/chevrons-left";
  import ChevronsRight from "@lucide/svelte/icons/chevrons-right";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import { Button } from "$lib/components/ui/button";
  import { formatNumber } from "$lib/format";

  let {
    page = $bindable(0),
    pageSize = $bindable(25),
    total,
    shown,
    pageSizes = [10, 25, 50, 100, 250, 500],
    disabled = false,
  }: {
    page?: number;
    pageSize?: number;
    /** Total rows, or null when the server could not count them. */
    total: number | null;
    /** Rows on the current page. */
    shown: number;
    pageSizes?: number[];
    disabled?: boolean;
  } = $props();

  const pageCount = $derived(total === null ? null : Math.max(1, Math.ceil(total / pageSize)));
  const from = $derived(shown ? page * pageSize + 1 : 0);
  const to = $derived(page * pageSize + shown);
  const hasNext = $derived(pageCount === null ? shown === pageSize : page + 1 < pageCount);

  // The page box follows the page, and the person can overwrite it while typing.
  let draft = $derived(String(page + 1));

  function go(target: number): void {
    const last = pageCount === null ? Number.MAX_SAFE_INTEGER : pageCount - 1;
    page = Math.min(Math.max(0, target), last);
  }

  function commit(): void {
    const parsed = Number.parseInt(draft, 10);
    if (Number.isFinite(parsed)) go(parsed - 1);
    draft = String(page + 1);
  }

  function setSize(size: number): void {
    // Keep the first visible row on screen when the page size changes.
    const firstRow = page * pageSize;
    pageSize = size;
    page = Math.floor(firstRow / size);
  }
</script>

<div class="flex h-10 items-center gap-3 border-t bg-muted/30 px-3 text-xs text-muted-foreground">
  <p class="tabular" aria-live="polite">
    {#if shown}
      <span class="font-medium text-foreground">{formatNumber(from)}–{formatNumber(to)}</span>
      {#if total !== null}of <span class="font-medium text-foreground">
          {formatNumber(total)}
        </span>{/if}
      {total === 1 ? "row" : "rows"}
    {:else}
      No rows
    {/if}
  </p>

  <div class="ms-auto flex items-center gap-3">
    <DropdownMenu.Root>
      <DropdownMenu.Trigger>
        {#snippet child({ props })}
          <Button
            {...props}
            variant="ghost"
            size="sm"
            class="h-7 gap-1 px-2 text-xs font-normal text-muted-foreground"
          >
            Rows per page
            <span class="tabular font-medium text-foreground">{pageSize}</span>
            <ChevronDown class="size-3.5" />
          </Button>
        {/snippet}
      </DropdownMenu.Trigger>
      <DropdownMenu.Content align="end" class="w-36">
        <DropdownMenu.RadioGroup
          value={String(pageSize)}
          onValueChange={(next) => setSize(Number(next))}
        >
          {#each pageSizes as size (size)}
            <DropdownMenu.RadioItem value={String(size)} class="tabular">
              {size} rows
            </DropdownMenu.RadioItem>
          {/each}
        </DropdownMenu.RadioGroup>
      </DropdownMenu.Content>
    </DropdownMenu.Root>

    <nav class="flex items-center gap-0.5" aria-label="Pages">
      <Button
        variant="ghost"
        size="icon-sm"
        class="size-7"
        aria-label="First page"
        disabled={disabled || page === 0}
        onclick={() => go(0)}
      >
        <ChevronsLeft />
      </Button>
      <Button
        variant="ghost"
        size="icon-sm"
        class="size-7"
        aria-label="Previous page"
        disabled={disabled || page === 0}
        onclick={() => go(page - 1)}
      >
        <ChevronLeft />
      </Button>
      <span class="flex items-center gap-1.5 px-1.5">
        Page
        <input
          bind:value={draft}
          onblur={commit}
          onkeydown={(event) => {
            if (event.key === "Enter") commit();
            if (event.key === "Escape") draft = String(page + 1);
          }}
          inputmode="numeric"
          aria-label="Page number"
          class="tabular h-7 w-11 rounded-md border bg-background text-center text-xs font-medium text-foreground outline-none focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring/30"
        />
        {#if pageCount !== null}of <span class="tabular">{formatNumber(pageCount)}</span>{/if}
      </span>
      <Button
        variant="ghost"
        size="icon-sm"
        class="size-7"
        aria-label="Next page"
        disabled={disabled || !hasNext}
        onclick={() => go(page + 1)}
      >
        <ChevronRight />
      </Button>
      <Button
        variant="ghost"
        size="icon-sm"
        class="size-7"
        aria-label="Last page"
        disabled={disabled || pageCount === null || page + 1 >= pageCount}
        onclick={() => pageCount !== null && go(pageCount - 1)}
      >
        <ChevronsRight />
      </Button>
    </nav>
  </div>
</div>
