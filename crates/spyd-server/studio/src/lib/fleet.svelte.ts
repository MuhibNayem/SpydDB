// The live fleet: every linked cluster as this server sees it.
//
// One event stream (`/v1/cluster/fleet/stream`) feeds the whole Studio. It is
// read with `fetch`, so the bearer token travels in a header and never in a
// URL. The stream is reference-counted: it opens while at least one view uses
// it and closes when the last one goes away. A dropped stream reconnects with
// jittered backoff and starts again from a fresh snapshot.

import { authHeaders, notifyUnauthorized } from "$lib/api";

const MAX_SSE_EVENT_BYTES = 2 * 1024 * 1024;

export type ClusterStatus =
  "connected" | "connecting" | "waiting" | "reconnecting" | "unreachable" | "auth_failed";

export interface ClusterSummary {
  version?: string;
  ready?: boolean;
  draining?: boolean;
  uptime_secs?: number;
  active_queries?: number;
  queued_queries?: number;
  connections?: number;
  queries_total?: number;
  queries_failed?: number;
  p99_query_ms?: number | null;
  topology?: {
    node_id?: string;
    nodes?: number;
    healthy_nodes?: number;
    shards?: number;
    links?: number;
    ccr_subscriptions?: number;
    ccr_errors?: number;
    databases?: number;
    security?: { version: number; fingerprint: string; sync_enabled: boolean };
  };
}

export interface FleetCluster {
  name: string;
  is_local: boolean;
  environment: "production" | "staging" | "development" | "local";
  status: ClusterStatus;
  rtt_ms: number | null;
  last_event_us: number;
  last_error: string | null;
  summary: ClusterSummary | null;
  /** It dials in to publish: watched, but the hub cannot browse it. */
  dial_in: boolean;
}

class FleetStore {
  clusters = $state<FleetCluster[]>([]);
  /** Whether the stream is open now. */
  live = $state(false);
  /** Why the fleet is unavailable, when it is. */
  problem = $state("");

  #users = 0;
  #abort: AbortController | null = null;
  #timer: ReturnType<typeof setTimeout> | null = null;
  #failures = 0;

  /** Start following the fleet; call the returned function to stop. */
  use(): () => void {
    this.#users += 1;
    if (this.#users === 1) this.#open();
    return () => {
      this.#users -= 1;
      if (this.#users === 0) this.#close();
    };
  }

  #close(): void {
    this.#abort?.abort();
    this.#abort = null;
    if (this.#timer) clearTimeout(this.#timer);
    this.#timer = null;
    this.live = false;
  }

  #retry(): void {
    if (this.#users === 0) return;
    this.#failures += 1;
    const ceiling = Math.min(30_000, 1000 * 2 ** Math.min(this.#failures, 5));
    this.#timer = setTimeout(() => this.#open(), 500 + Math.random() * ceiling);
  }

  #apply(event: string, data: string): void {
    let body: { clusters: FleetCluster[]; removed?: string[] };
    try {
      body = JSON.parse(data) as { clusters: FleetCluster[]; removed?: string[] };
    } catch {
      return;
    }
    if (event === "snapshot") {
      this.clusters = body.clusters;
      return;
    }
    if (event !== "clusters") return;
    const removed = new Set(body.removed ?? []);
    const changed = Object.fromEntries(body.clusters.map((cluster) => [cluster.name, cluster]));
    const kept = this.clusters.filter(
      (cluster) => !removed.has(cluster.name) && !(cluster.name in changed),
    );
    this.clusters = [...kept, ...body.clusters].sort(
      (a, b) => Number(b.is_local) - Number(a.is_local) || a.name.localeCompare(b.name),
    );
  }

  async #open(): Promise<void> {
    const abort = new AbortController();
    this.#abort = abort;
    try {
      const response = await fetch("/v1/cluster/fleet/stream", {
        headers: { ...authHeaders(), Accept: "text/event-stream" },
        signal: abort.signal,
      });
      if (response.status === 401) {
        this.live = false;
        this.problem = "";
        notifyUnauthorized("Your session ended. Sign in again to continue.");
        return;
      }
      if (response.status === 403) {
        this.problem = "Fleet monitoring needs cluster administration or the monitor role.";
        this.live = false;
        return;
      }
      if (!response.ok || !response.body) throw new Error(`HTTP ${response.status}`);
      this.problem = "";
      this.live = true;
      this.#failures = 0;
      const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
      let buffer = "";
      let event = "";
      let data = "";
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += value;
        if (buffer.length > MAX_SSE_EVENT_BYTES) {
          throw new Error("The fleet stream event exceeded the size limit.");
        }
        let newline = buffer.indexOf("\n");
        while (newline >= 0) {
          const line = buffer.slice(0, newline).replace(/\r$/, "");
          buffer = buffer.slice(newline + 1);
          if (line === "") {
            if (event && data) this.#apply(event, data);
            event = "";
            data = "";
          } else if (line.startsWith("event: ")) {
            event = line.slice(7);
          } else if (line.startsWith("data: ")) {
            const piece = line.slice(6);
            if (data.length + piece.length + 1 > MAX_SSE_EVENT_BYTES) {
              throw new Error("The fleet stream event exceeded the size limit.");
            }
            data = data ? `${data}\n${piece}` : piece;
          }
          newline = buffer.indexOf("\n");
        }
      }
      throw new Error("The fleet stream closed.");
    } catch {
      if (abort.signal.aborted) return;
      this.live = false;
      this.#retry();
    }
  }
}

export const fleet = new FleetStore();

export const ENVIRONMENT_LABEL: Record<FleetCluster["environment"], string> = {
  production: "Production",
  staging: "Staging",
  development: "Development",
  local: "This cluster",
};
