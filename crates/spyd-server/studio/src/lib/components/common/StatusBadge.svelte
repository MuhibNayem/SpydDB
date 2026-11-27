<script lang="ts" module>
  export type Status = "ok" | "warning" | "error" | "info" | "neutral" | "pending";
</script>

<script lang="ts">
  import CircleCheck from "@lucide/svelte/icons/circle-check";
  import TriangleAlert from "@lucide/svelte/icons/triangle-alert";
  import OctagonX from "@lucide/svelte/icons/octagon-x";
  import Info from "@lucide/svelte/icons/info";
  import CircleDashed from "@lucide/svelte/icons/circle-dashed";
  import Clock from "@lucide/svelte/icons/clock";
  import { cn } from "$lib/utils";

  // Status is always a glyph and a word, never colour alone.
  let {
    status,
    label,
    class: className = "",
  }: { status: Status; label: string; class?: string } = $props();

  const styles: Record<Status, { icon: typeof CircleCheck; tone: string }> = {
    ok: { icon: CircleCheck, tone: "bg-success-soft text-success" },
    warning: { icon: TriangleAlert, tone: "bg-warning-soft text-warning" },
    error: { icon: OctagonX, tone: "bg-danger-soft text-destructive" },
    info: { icon: Info, tone: "bg-info-soft text-info" },
    neutral: { icon: CircleDashed, tone: "bg-muted text-muted-foreground" },
    pending: { icon: Clock, tone: "bg-warning-soft text-warning" },
  };
  const style = $derived(styles[status]);
</script>

<span
  class={cn(
    "inline-flex h-5.5 items-center gap-1 rounded-md px-1.5 text-xs font-medium whitespace-nowrap",
    style.tone,
    className,
  )}
>
  <style.icon class="size-3.5" />
  {label}
</span>
