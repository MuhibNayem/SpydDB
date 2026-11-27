// Typed client for the spyd-server `/v1/*` HTTP API.
//
// Every request carries the bearer token and the active database. A 401 signs
// the user out through `onUnauthorized`, which the session store installs.

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(message: string, status: number, code: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }
}

interface Credentials {
  token: string;
  database: string;
  /** A linked cluster browsed through this server; empty for this one. */
  cluster?: string;
}

let credentials: Credentials = { token: "", database: "", cluster: "" };
let onUnauthorized: (message: string) => void = () => {};

export function setCredentials(next: Credentials): void {
  credentials = next;
}

export function setUnauthorizedHandler(handler: (message: string) => void): void {
  onUnauthorized = handler;
}

/** Notify the session store when a streaming or out-of-band request returns 401. */
export function notifyUnauthorized(message: string): void {
  onUnauthorized(message);
}

export interface RequestOptions {
  method?: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  body?: unknown;
  signal?: AbortSignal;
  /** Do not sign out on 401 (used while signing in). */
  allowUnauthorized?: boolean;
  /** Override the token for this request (used while signing in). */
  token?: string;
  database?: string;
  /** Always ask this server, never the linked cluster being browsed. */
  hub?: boolean;
  /** Override the cluster for this request ("" for this server). */
  cluster?: string;
}

/** The linked cluster requests currently go to; empty for this server. */
export function activeCluster(): string {
  return credentials.cluster ?? "";
}

/** Headers that carry the session, for requests made outside `api`. */
export function authHeaders(): Record<string, string> {
  return credentials.token ? { Authorization: `Bearer ${credentials.token}` } : {};
}

export async function api<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const headers: Record<string, string> = {};
  const token = options.token ?? credentials.token;
  const database = options.database ?? credentials.database;
  if (token) headers["Authorization"] = `Bearer ${token}`;
  if (database) headers["X-Spyd-Database"] = database;
  const cluster = options.hub ? "" : (options.cluster ?? credentials.cluster ?? "");
  if (cluster) headers["X-Spyd-Cluster"] = cluster;
  if (options.body !== undefined) headers["Content-Type"] = "application/json";

  const init: RequestInit = {
    method: options.method ?? (options.body !== undefined ? "POST" : "GET"),
    headers,
    body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
    signal: options.signal,
  };

  let response: Response;
  try {
    response = await fetch(path, init);
  } catch (error) {
    if (options.signal?.aborted) throw error;
    throw new ApiError(
      "Could not reach the SpydDB server. Check that it is running and try again.",
      0,
      "network_error",
    );
  }

  const text = await response.text();
  let data: unknown = {};
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { raw: text };
    }
  }

  if (!response.ok) {
    const envelope = data as { error?: { message?: string; code?: string } };
    const message = envelope.error?.message ?? `Request failed (HTTP ${response.status})`;
    if (response.status === 401 && !options.allowUnauthorized) {
      onUnauthorized("Your session ended. Sign in again to continue.");
    }
    throw new ApiError(message, response.status, envelope.error?.code ?? "http_error");
  }
  return data as T;
}

// ---- Response shapes -------------------------------------------------------

export interface Session {
  user: string;
  roles: string[];
  tenant: number | null;
  database: string;
  databases: string[];
  can_manage: boolean;
  version: string;
  draining: boolean;
}

export interface AuthProviders {
  password: boolean;
  bearer: boolean;
  sso: { name: string; kind: string }[];
}

export interface Field {
  name: string;
  data_type: string;
  nullable: boolean;
  primary_key: boolean;
  auto_increment: boolean;
  encrypted: boolean;
  default: string | null;
  layout: string;
}

export interface Index {
  name: string;
  fields: string[];
  unique: boolean;
  kind: string;
  building: boolean;
}

export interface ForeignKey {
  name: string;
  fields: string[];
  parent: string;
  parent_fields: string[];
}

export interface Collection {
  schema: string;
  name: string;
  schemaless: boolean;
  fields: Field[];
  indexes: Index[];
  foreign_keys: ForeignKey[];
}

export interface View {
  schema: string;
  name: string;
  materialized: boolean;
  source: string;
}

export interface PrivilegeRule {
  grant: boolean;
  privileges: string[];
  fields: Record<string, string[]>;
  object_kind: string;
  objects: string[];
}

export interface Role {
  name: string;
  rules: PrivilegeRule[];
}

export interface Policy {
  name: string;
  schema: string;
  collection: string;
  filter: string | null;
  deny: string | null;
  masks: { field: string; expression: string; roles: string[] }[];
}

export interface RulePolicy {
  name: string;
  rules: { condition: string; action: string }[];
  log: string | null;
}

export interface Catalog {
  schemas: string[];
  collections: Collection[];
  views: View[];
  roles: Role[];
  policies: Policy[];
  rule_policies: RulePolicy[];
  change_streams: string[];
  data_streams: string[];
  pipelines: string[];
  transforms: string[];
  stream_jobs: string[];
}

export interface Column {
  name: string;
  data_type: string;
}

export interface QueryResult {
  query_id: number;
  columns: Column[];
  rows: unknown[][];
  affected: number;
  message: string | null;
  elapsed_ms: number;
}

export function runQuery(
  sql: string,
  parameters: unknown[] = [],
  options: { signal?: AbortSignal; queryId?: number } = {},
): Promise<QueryResult> {
  const body: Record<string, unknown> = { sql, parameters };
  if (options.queryId !== undefined) body["query_id"] = options.queryId;
  return api<QueryResult>("/v1/query", { body, signal: options.signal });
}
