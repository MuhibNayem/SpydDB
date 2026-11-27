<script lang="ts">
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import * as AlertDialog from "$lib/components/ui/alert-dialog";
  import { buttonVariants } from "$lib/components/ui/button";
  import { cn } from "$lib/utils";

  let {
    open = $bindable(false),
    title,
    description,
    statement,
    confirmLabel = "Confirm",
    destructive = false,
    onConfirm,
  }: {
    open?: boolean;
    title: string;
    description: string;
    /** The exact statement that will run, shown so nothing happens unseen. */
    statement?: string;
    confirmLabel?: string;
    destructive?: boolean;
    onConfirm: () => Promise<void>;
  } = $props();

  let busy = $state(false);
  let error = $state("");

  $effect(() => {
    if (open) error = "";
  });

  async function confirm(event: MouseEvent): Promise<void> {
    event.preventDefault();
    busy = true;
    error = "";
    try {
      await onConfirm();
      open = false;
    } catch (cause) {
      error = cause instanceof Error ? cause.message : "The action failed.";
    } finally {
      busy = false;
    }
  }
</script>

<AlertDialog.Root bind:open>
  <AlertDialog.Content class="sm:max-w-lg">
    <AlertDialog.Header>
      <AlertDialog.Title>{title}</AlertDialog.Title>
      <AlertDialog.Description>{description}</AlertDialog.Description>
    </AlertDialog.Header>
    {#if statement}
      <pre
        class="max-h-40 overflow-auto rounded-md border bg-recessed px-3 py-2 font-mono text-xs whitespace-pre-wrap">{statement}</pre>
    {/if}
    {#if error}
      <p class="rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive" role="alert">
        {error}
      </p>
    {/if}
    <AlertDialog.Footer>
      <AlertDialog.Cancel disabled={busy}>Cancel</AlertDialog.Cancel>
      <AlertDialog.Action
        class={cn(destructive && buttonVariants({ variant: "destructive" }))}
        disabled={busy}
        onclick={confirm}
      >
        {#if busy}<LoaderCircle class="animate-spin" />{/if}
        {confirmLabel}
      </AlertDialog.Action>
    </AlertDialog.Footer>
  </AlertDialog.Content>
</AlertDialog.Root>
