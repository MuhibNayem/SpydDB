export interface ServiceSummary {
  service: string;
  requests: number;
  errors: number;
  error_rate_pct: number;
  avg_ms: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  last_seen_us: number;
}

export interface TraceSummary {
  trace_id: string;
  root_service: string;
  root_operation: string;
  duration_ms: number;
  span_count: number;
  error_count: number;
  status: string;
  services: string[];
  start_time_us: number;
}

export interface Span {
  span_id: string;
  parent_span_id: string | null;
  service: string;
  operation: string;
  kind: string;
  status: string;
  status_message: string | null;
  depth: number;
  offset_ms: number;
  duration_ms: number;
  start_time_us: number;
  attributes: Record<string, unknown>;
  events: SpanEvent[];
}

export interface TraceLog {
  ts_us: number;
  severity: string;
  service: string;
  span_id: string | null;
  body: string;
  attributes: Record<string, unknown> | null;
}

export interface SpanEvent {
  name: string;
  time_us: number;
  attributes: Record<string, unknown>;
}

export interface TraceDetail {
  trace_id: string;
  start_time_us: number;
  total_duration_ms: number;
  spans: Span[];
  logs: TraceLog[];
  profiles: Profile[];
}

export interface Profile {
  id: number;
  service: string;
  trace_id: string | null;
  profile_type: string;
  ts_us: number;
  duration_ms: number;
  unit: string;
  total_value: number;
}

export interface FlameNode {
  name: string;
  value: number;
  children: FlameNode[];
}

export interface Bucket {
  t_us: number;
  requests: number;
  errors: number;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
}

export interface Operation {
  operation: string;
  kind: string;
  requests: number;
  errors: number;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
  total_ms: number;
  time_share_pct: number;
}

export interface Totals {
  requests: number;
  errors: number;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
}

export interface ServiceSeries {
  service: string;
  requests: number[];
  errors: number[];
  p95_ms: (number | null)[];
  totals: Totals;
}

export interface TimeSeries {
  start_us: number;
  end_us: number;
  bucket_us: number;
  /** The window held more spans than the server aggregates. */
  truncated: boolean;
  totals: Totals;
  series: Bucket[];
  histogram: { lo_ms: number; hi_ms: number | null; count: number; errors: number }[];
  services: ServiceSeries[];
  operations: Operation[];
}

export interface SamplingPolicy {
  enabled: boolean;
  keep_errors: boolean;
  min_latency_ms: number | null;
  baseline_rate: number;
  max_buffered_traces: number;
  decision_wait_ms: number;
}

export interface MapNode {
  id: string;
  kind: string;
  requests: number;
  errors: number;
  avg_ms: number;
}

export interface MapEdge {
  kind?: string;
  source: string;
  target: string;
  calls: number;
  errors: number;
  avg_ms: number;
}

export interface ErrorGroup {
  fingerprint: string;
  service: string;
  error_type: string;
  message: string;
  occurrences: number;
  first_seen_us: number;
  last_seen_us: number;
  status: string;
  sample_trace_id: string | null;
  stacktrace: string | null;
}

export interface VitalBands {
  good: number;
  needs_improvement: number;
  poor: number;
}

export interface Rum {
  distribution: Record<"lcp" | "inp" | "cls" | "fcp" | "ttfb", VitalBands>;
  total_beacons: number;
  total_errors: number;
  vitals: {
    p75_lcp_ms: number | null;
    p75_inp_ms: number | null;
    p75_cls: number | null;
    p75_fcp_ms: number | null;
    p75_ttfb_ms: number | null;
  };
  pages: {
    page_url: string;
    views: number;
    errors: number;
    p75_lcp_ms: number | null;
    p75_inp_ms: number | null;
    p75_cls: number | null;
  }[];
  errors: {
    error_message: string;
    error_stack: string | null;
    page_url: string;
    service: string;
    trace_id: string | null;
    ts_us: number;
  }[];
}

export interface Monitor {
  id: number;
  name: string;
  kind: string;
  target: string;
  enabled: boolean;
  interval_secs: number;
  expected_status: number | null;
  last_status: string | null;
  last_run_us: number | null;
  uptime_pct: number | null;
  avg_latency_ms: number | null;
  total_runs: number;
}

export interface MonitorRun {
  id: number;
  monitor_id: number;
  monitor_name: string;
  status: string;
  http_status: number | null;
  latency_ms: number;
  error: string | null;
  ts_us: number;
}

/** A stable soft colour per service name, as complete Tailwind classes. */
const TONES = [
  { dot: "bg-tone-blue", bar: "bg-tone-blue/80", fill: "fill-tone-blue" },
  { dot: "bg-tone-teal", bar: "bg-tone-teal/80", fill: "fill-tone-teal" },
  { dot: "bg-tone-violet", bar: "bg-tone-violet/80", fill: "fill-tone-violet" },
  { dot: "bg-tone-sand", bar: "bg-tone-sand/80", fill: "fill-tone-sand" },
  { dot: "bg-tone-sage", bar: "bg-tone-sage/80", fill: "fill-tone-sage" },
  { dot: "bg-tone-sky", bar: "bg-tone-sky/80", fill: "fill-tone-sky" },
  { dot: "bg-tone-coral", bar: "bg-tone-coral/80", fill: "fill-tone-coral" },
];

export function serviceTone(service: string): { dot: string; bar: string; fill: string } {
  let hash = 0;
  for (const char of service) hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
  return TONES[hash % TONES.length]!;
}
