<script lang="ts">
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Switch } from "$lib/components/ui/switch";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { api } from "$lib/api";
  import { auth } from "$lib/session.svelte";
  import Panel from "../Panel.svelte";
  import type { SamplingPolicy } from "../types";

  let saved = $state<SamplingPolicy | null>(null);
  let draft = $state<SamplingPolicy | null>(null);
  let failure = $state("");
  let saving = $state(false);

  $effect(() => {
    api<SamplingPolicy>("/v1/apm/sampling")
      .then((p) => {
        saved = p;
        draft = { ...p };
      })
      .catch((error: unknown) => {
        failure = error instanceof Error ? error.message : "Could not load the sampling policy.";
      });
  });

  const dirty = $derived(!!saved && !!draft && JSON.stringify(saved) !== JSON.stringify(draft));
  const canEdit = $derived(!!auth.session?.can_manage);
  const ratePct = $derived(draft ? Math.round(draft.baseline_rate * 100) : 100);
  const steps = $derived.by((): [string, string][] => {
    if (!draft) return [];
    if (!draft.enabled) return [["Sampling is off", "Every trace is stored as it arrives."]];
    return [
      ["Spans arrive", `Held for ${draft.decision_wait_ms} ms so the whole trace can finish.`],
      ["Failed?", draft.keep_errors ? "Kept." : "No special treatment."],
      [
        "Slow?",
        draft.min_latency_ms === null
          ? "No latency rule."
          : `Kept when it took ${draft.min_latency_ms} ms or more.`,
      ],
      ["Everything else", `${ratePct}% kept at random.`],
    ];
  });

  async function save(): Promise<void> {
    if (!draft) return;
    saving = true;
    try {
      saved = await api<SamplingPolicy>("/v1/apm/sampling", { method: "PUT", body: draft });
      draft = { ...saved };
      toast.success("Sampling policy saved");
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Could not save the policy.");
    } finally {
      saving = false;
    }
  }
</script>

{#if failure}
  <p class="rounded-lg bg-danger-soft px-3 py-2 text-[0.8125rem] text-destructive">{failure}</p>
{:else if !draft}
  <Skeleton class="h-80 rounded-xl" />
{:else}
  <div class="grid gap-3 xl:grid-cols-[3fr_2fr]">
    <Panel title="Tail-based sampling" subtitle="Decide which traces to keep after they finish">
      <div class="divide-y">
        <label class="flex items-center gap-4 py-3.5">
          <span class="flex-1">
            <span class="block text-[0.8125rem] font-medium">Sample traces</span>
            <span class="block text-xs text-muted-foreground">
              When off, every trace is stored.
            </span>
          </span>
          <Switch bind:checked={draft.enabled} disabled={!canEdit} />
        </label>
        <label class="flex items-center gap-4 py-3.5">
          <span class="flex-1">
            <span class="block text-[0.8125rem] font-medium">Always keep failed traces</span>
            <span class="block text-xs text-muted-foreground">
              Traces with any failed span are never dropped.
            </span>
          </span>
          <Switch bind:checked={draft.keep_errors} disabled={!canEdit || !draft.enabled} />
        </label>
        <div class="flex flex-wrap items-center gap-4 py-3.5">
          <span class="flex-1">
            <span class="block text-[0.8125rem] font-medium">Always keep slow traces</span>
            <span class="block text-xs text-muted-foreground">
              Traces at or above this duration are kept. Leave empty to turn off.
            </span>
          </span>
          <span class="flex items-center gap-2 text-xs text-muted-foreground">
            <Input
              class="h-8 w-24 text-right"
              inputmode="numeric"
              disabled={!canEdit || !draft.enabled}
              value={draft.min_latency_ms ?? ""}
              oninput={(event) => {
                const v = (event.currentTarget as HTMLInputElement).value.trim();
                draft!.min_latency_ms = v === "" ? null : Math.max(0, Math.round(Number(v)) || 0);
              }}
            />
            ms
          </span>
        </div>
        <div class="py-3.5">
          <div class="flex items-center gap-4">
            <span class="flex-1">
              <span class="block text-[0.8125rem] font-medium">Keep the rest at</span>
              <span class="block text-xs text-muted-foreground">
                Share of ordinary traces that are stored.
              </span>
            </span>
            <span class="tabular w-12 text-right text-[0.8125rem] font-medium">{ratePct}%</span>
          </div>
          <input
            type="range"
            min="0"
            max="100"
            step="1"
            value={ratePct}
            disabled={!canEdit || !draft.enabled}
            aria-label="Share of ordinary traces kept"
            class="range mt-3 w-full"
            style:--fill={`${ratePct}%`}
            oninput={(event) =>
              (draft!.baseline_rate =
                Number((event.currentTarget as HTMLInputElement).value) / 100)}
          />
        </div>
        <div class="grid gap-4 py-3.5 sm:grid-cols-2">
          <label class="flex flex-col gap-1.5">
            <span class="text-xs text-muted-foreground">Wait before deciding</span>
            <span class="flex items-center gap-2 text-xs text-muted-foreground">
              <Input
                class="h-8 w-28 text-right"
                type="number"
                min="0"
                disabled={!canEdit || !draft.enabled}
                bind:value={draft.decision_wait_ms}
              />
              ms
            </span>
          </label>
          <label class="flex flex-col gap-1.5">
            <span class="text-xs text-muted-foreground">Traces held in memory</span>
            <Input
              class="h-8 w-28 text-right"
              type="number"
              min="1"
              disabled={!canEdit || !draft.enabled}
              bind:value={draft.max_buffered_traces}
            />
          </label>
        </div>
      </div>
      {#if canEdit}
        <div class="flex justify-end gap-2 border-t pt-3">
          <Button
            variant="ghost"
            size="sm"
            disabled={!dirty || saving}
            onclick={() => (draft = saved ? { ...saved } : draft)}
          >
            Discard
          </Button>
          <Button size="sm" disabled={!dirty || saving} onclick={save}>Save policy</Button>
        </div>
      {:else}
        <p class="border-t pt-3 text-xs text-muted-foreground">
          Only administrators can change the sampling policy.
        </p>
      {/if}
    </Panel>

    <Panel title="How a trace is decided">
      <ol class="relative mt-1 space-y-4 border-s ps-5 text-[0.8125rem]">
        {#each steps as [title, body], i (i)}
          <li>
            <span
              class="absolute -start-[5px] mt-1.5 size-2.5 rounded-full border-2 border-card bg-primary"
            ></span>
            <p class="font-medium">{title}</p>
            <p class="text-xs text-muted-foreground">{body}</p>
          </li>
        {/each}
      </ol>
    </Panel>
  </div>
{/if}

<style>
  .range {
    appearance: none;
    height: 6px;
    border-radius: 999px;
    background: linear-gradient(to right, var(--primary) var(--fill), var(--muted) var(--fill));
    cursor: pointer;
  }
  .range:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
  .range::-webkit-slider-thumb {
    appearance: none;
    width: 16px;
    height: 16px;
    border-radius: 999px;
    background: var(--card);
    border: 2px solid var(--primary);
    box-shadow: var(--shadow-panel);
  }
  .range::-moz-range-thumb {
    width: 14px;
    height: 14px;
    border-radius: 999px;
    background: var(--card);
    border: 2px solid var(--primary);
  }
</style>
