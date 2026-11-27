<script lang="ts">
  import type { Snippet } from "svelte";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import { toast } from "svelte-sonner";
  import * as Dialog from "$lib/components/ui/dialog";
  import { Button } from "$lib/components/ui/button";
  import { runQuery } from "$lib/api";
  import { cn } from "$lib/utils";

  // A form that compiles to one SpydQL statement, shown live before it runs.
  let {
    open = $bindable(false),
    title,
    description,
    submitLabel,
    destructive = false,
    compile,
    success,
    onDone,
    children,
    wide = false,
  }: {
    open?: boolean;
    title: string;
    description?: string;
    submitLabel: string;
    destructive?: boolean;
    /** Return the statement, or throw an Error naming what is missing. */
    compile: () => string;
    success: string;
    onDone: () => void | Promise<void>;
    children: Snippet;
    wide?: boolean;
  } = $props();

  let busy = $state(false);
  let error = $state("");

  $effect(() => {
    if (open) error = "";
  });

  const preview = $derived.by(() => {
    try {
      return { text: compile(), problem: "" };
    } catch (cause) {
      return { text: "", problem: cause instanceof Error ? cause.message : String(cause) };
    }
  });

  async function submit(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (preview.problem) {
      error = preview.problem;
      return;
    }
    busy = true;
    error = "";
    try {
      await runQuery(preview.text);
      toast.success(success);
      open = false;
      await onDone();
    } catch (cause) {
      error = cause instanceof Error ? cause.message : "The statement failed.";
    } finally {
      busy = false;
    }
  }
</script>

<Dialog.Root bind:open>
  <Dialog.Content class={cn("gap-0 p-0", wide ? "sm:max-w-2xl" : "sm:max-w-lg")}>
    <form onsubmit={submit} class="flex max-h-[85dvh] flex-col">
      <Dialog.Header class="border-b px-5 py-4">
        <Dialog.Title>{title}</Dialog.Title>
        {#if description}<Dialog.Description>{description}</Dialog.Description>{/if}
      </Dialog.Header>
      <div class="flex flex-col gap-4 overflow-y-auto px-5 py-4">
        {@render children()}
        <div class="grid gap-1.5">
          <p class="text-xs font-medium text-muted-foreground">Statement</p>
          {#if preview.text}
            <pre
              class="min-h-10 overflow-auto rounded-md border bg-recessed px-3 py-2 font-mono text-xs whitespace-pre-wrap">{preview.text}</pre>
          {:else}
            <p class="rounded-md border border-dashed px-3 py-2 text-xs text-muted-foreground">
              {preview.problem || "Fill in the form to see the statement."}
            </p>
          {/if}
        </div>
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
        <Button type="submit" variant={destructive ? "destructive" : "default"} disabled={busy}>
          {#if busy}<LoaderCircle class="animate-spin" />{/if}
          {submitLabel}
        </Button>
      </Dialog.Footer>
    </form>
  </Dialog.Content>
</Dialog.Root>
