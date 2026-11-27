import type { Status } from "$lib/components/common/StatusBadge.svelte";

/** Service health from its error rate, as a status glyph and a word. */
export function health(requests: number, errors: number): { status: Status; label: string } {
  if (!requests) return { status: "neutral", label: "Idle" };
  const rate = (errors / requests) * 100;
  if (rate >= 5) return { status: "error", label: "Failing" };
  if (rate >= 1) return { status: "warning", label: "Degraded" };
  return { status: "ok", label: "Healthy" };
}

export function pct(errors: number, requests: number): string {
  if (!requests) return "—";
  const value = (errors / requests) * 100;
  if (value === 0) return "0%";
  if (value < 0.1) return "< 0.1%";
  return `${value < 10 ? value.toFixed(1) : Math.round(value)}%`;
}
