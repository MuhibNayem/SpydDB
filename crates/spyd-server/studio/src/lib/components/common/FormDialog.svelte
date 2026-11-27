<script lang="ts">
  import type { Snippet } from "svelte";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import * as Dialog from "$lib/components/ui/dialog";
  import { Button } from "$lib/components/ui/button";

  // A dialog with a form whose submit runs an async action.
  let {
    open = $bindable(false),
    title,
    description,
    submitLabel,
    onSubmit,
    children,
  }: {
    open?: boolean;
    title: string;
    description?: string;
    submitLabel: string;
    /** Throw an Error to keep the dialog open and show the message. */
    onSubmit: () => Promise<void>;
    children: Snippet;
  } = $props();

  let busy = $state(false);
  let error = $state("");

  $effect(() => {
    if (open) error = "";
  });

  async function submit(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    busy = true;
    error = "";
    try {
      await onSubmit();
      open = false;
    } catch (cause) {
      error = cause instanceof Error ? cause.message : "Something went wrong.";
    } finally {
      busy = false;
    }
  }
</script>

<Dialog.Root bind:open>
  <Dialog.Content class="gap-0 p-0 sm:max-w-lg">
    <form onsubmit={submit} class="flex max-h-[85dvh] flex-col">
      <Dialog.Header class="border-b px-5 py-4">
        <Dialog.Title>{title}</Dialog.Title>
        {#if description}<Dialog.Description>{description}</Dialog.Description>{/if}
      </Dialog.Header>
      <div class="flex flex-col gap-4 overflow-y-auto px-5 py-4">
        {@render children()}
        {#if error}
          <p
            class="rounded-md bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive"
            role="alert"
          >
            {error}
          </p>
        {/if}
      </div>
      <Dialog.Footer class="m-0 rounded-b-xl border-t px-5 py-3">
        <Button type="button" variant="outline" disabled={busy} onclick={() => (open = false)}>
          Cancel
        </Button>
        <Button type="submit" disabled={busy}>
          {#if busy}<LoaderCircle class="animate-spin" />{/if}
          {submitLabel}
        </Button>
      </Dialog.Footer>
    </form>
  </Dialog.Content>
</Dialog.Root>
