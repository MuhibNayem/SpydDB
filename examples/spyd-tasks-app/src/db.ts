/** Database connection pool, `.env` loader, and JSON serialization helpers. */

import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { Client, Pool } from "../../../clients/typescript/src/index.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const APP_ROOT = path.resolve(__dirname, "..");

/** Populate `process.env` from `.env` if present without overriding explicit env vars. */
export function loadDotEnv(envPath = path.join(APP_ROOT, ".env")): void {
  if (!existsSync(envPath)) return;
  const content = readFileSync(envPath, "utf8");
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    const eq = line.indexOf("=");
    if (eq <= 0) continue;
    const key = line.slice(0, eq).trim();
    let val = line.slice(eq + 1).trim();
    if (
      (val.startsWith('"') && val.endsWith('"')) ||
      (val.startsWith("'") && val.endsWith("'"))
    ) {
      val = val.slice(1, -1);
    }
    if (process.env[key] === undefined) {
      process.env[key] = val;
    }
  }
}

/** Create a TLS-verified SpydWire connection pool configured like an end user deployment. */
export function createPool(): Pool {
  loadDotEnv();
  const host = process.env.SPYD_HOST ?? "127.0.0.1";
  const port = Number(process.env.SPYD_WIRE_PORT ?? "5433");
  const token = process.env.SPYD_TOKEN;
  if (!token) {
    throw new Error("SPYD_TOKEN is not set (run ./scripts/setup-db.sh first)");
  }
  const caRaw = process.env.SPYD_CA ?? "./spyd/tls/ca.crt";
  const ca = path.isAbsolute(caRaw) ? caRaw : path.resolve(APP_ROOT, caRaw);
  const serverName = process.env.SPYD_SERVER_NAME ?? "localhost";

  return new Pool(
    {
      host,
      port,
      token,
      ca,
      serverName,
      tls: true,
      timeoutMs: 15_000,
    },
    {
      maxSize: 16,
      maxIdle: 8,
      validateOnCheckout: true,
    },
  );
}

/** Borrow a pooled SpydWire client and safely release/discard it. */
export async function withClient<T>(
  pool: Pool,
  fn: (client: Client) => Promise<T>,
): Promise<T> {
  const client = await pool.checkout();
  let broken = false;
  try {
    return await fn(client);
  } catch (error) {
    // Only transport/protocol failures mark the socket broken; query errors keep the session alive.
    const msg = error instanceof Error ? error.message.toLowerCase() : "";
    if (msg.includes("socket") || msg.includes("closed") || msg.includes("eof")) {
      broken = true;
    }
    throw error;
  } finally {
    await pool.release(client, broken);
  }
}

/** Convert BigInt and Date values recursively into JSON-safe primitives for HTTP responses. */
export function jsonSafe(value: unknown): unknown {
  if (typeof value === "bigint") {
    return value <= BigInt(Number.MAX_SAFE_INTEGER) &&
      value >= BigInt(Number.MIN_SAFE_INTEGER)
      ? Number(value)
      : value.toString();
  }
  if (value instanceof Date) {
    return value.toISOString();
  }
  if (Array.isArray(value)) {
    return value.map(jsonSafe);
  }
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      out[k] = jsonSafe(v);
    }
    return out;
  }
  return value;
}
