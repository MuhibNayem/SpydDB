// Shared state for the APM screens: the time window every screen reads, the
// crosshair position that keeps charts on one screen in step, and the current
// section, which lives in the URL (/studio/apm/<section>/<detail>).

import { router } from "$lib/router.svelte";

export type Range = "15m" | "1h" | "4h" | "24h" | "7d";

export const RANGES: { value: Range; label: string; seconds: number }[] = [
  { value: "15m", label: "15m", seconds: 900 },
  { value: "1h", label: "1h", seconds: 3600 },
  { value: "4h", label: "4h", seconds: 14_400 },
  { value: "24h", label: "24h", seconds: 86_400 },
  { value: "7d", label: "7d", seconds: 604_800 },
];

export type Section =
  "services" | "traces" | "map" | "errors" | "browser" | "synthetics" | "profiles" | "sampling";

export const SECTIONS: { id: Section; label: string }[] = [
  { id: "services", label: "Services" },
  { id: "traces", label: "Traces" },
  { id: "map", label: "Service map" },
  { id: "errors", label: "Errors" },
  { id: "browser", label: "Browser" },
  { id: "synthetics", label: "Synthetics" },
  { id: "profiles", label: "Profiles" },
  { id: "sampling", label: "Sampling" },
];

const STORAGE_KEY = "spyd.apm.range";

function storedRange(): Range {
  try {
    const value = localStorage.getItem(STORAGE_KEY);
    if (value && RANGES.some((entry) => entry.value === value)) return value as Range;
  } catch {
    // Storage can be unavailable; the default range is fine.
  }
  return "1h";
}

class ApmState {
  range = $state<Range>(storedRange());
  /** Bumped by the refresh button and the live timer so screens reload. */
  tick = $state(0);
  /** When on, screens reload every 30 seconds. */
  live = $state(false);
  /** Shared crosshair: the hovered instant in µs, or null. */
  hoverUs = $state<number | null>(null);
  /** A window picked by dragging across a chart, applied by the trace explorer. */
  traceWindow = $state<{ from: number; to: number } | null>(null);
  /** The trace open in the side sheet. */
  traceId = $state<string | null>(null);
  traceOpen = $state(false);

  openTrace(id: string | null | undefined): void {
    if (!id) return;
    this.traceId = id;
    this.traceOpen = true;
  }

  /** Jump to the trace explorer narrowed to a window and, optionally, a service. */
  exploreWindow(from: number, to: number, service?: string): void {
    this.traceWindow = { from, to };
    this.traceService = service ?? "";
    this.go("traces");
  }

  /** Service filter handed to the trace explorer. */
  traceService = $state("");

  setRange(next: Range): void {
    this.range = next;
    try {
      localStorage.setItem(STORAGE_KEY, next);
    } catch {
      // Not persisted; harmless.
    }
  }

  refresh(): void {
    this.tick += 1;
  }

  get section(): Section {
    const head = router.rest[0];
    return SECTIONS.some((entry) => entry.id === head) ? (head as Section) : "services";
  }

  /** Second path segment, e.g. the service name on /apm/services/<name>. */
  get detail(): string | null {
    return router.rest[1] ?? null;
  }

  go(section: Section, detail?: string): void {
    if (detail) router.go("apm", section, detail);
    else router.go("apm", section);
  }
}

export const apm = new ApmState();

/** Query string fragment for the current window. */
export function rangeQuery(): string {
  return `range=${apm.range}`;
}

/** A short clock label suited to the window length. */
const dayLabel = new Intl.DateTimeFormat(undefined, { weekday: "short", day: "numeric" });
const clockLabel = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit" });
const fullLabel = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
});

export function timeLabel(us: number, range: Range): string {
  return (range === "7d" ? dayLabel : clockLabel).format(us / 1000);
}

/** Full tooltip label for a bucket start. */
export function bucketLabel(us: number): string {
  return fullLabel.format(us / 1000);
}

/** Requests per minute for a bucket of the given width. */
export function perMinute(count: number, bucketUs: number): number {
  return bucketUs > 0 ? count / (bucketUs / 60_000_000) : 0;
}

/** Shorten an identifier for display, keeping enough to recognise it. */
export function shortId(id: string, keep = 8): string {
  return id.length > keep ? id.slice(0, keep) : id;
}
