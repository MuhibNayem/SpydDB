/** Idempotent SpydQL schema migrations for spyd-tasks-app. */

import { pathToFileURL } from "node:url";
import type { Pool } from "../../../clients/typescript/src/index.ts";
import { createPool, withClient } from "./db.ts";

const MIGRATIONS: ReadonlyArray<{ name: string; ddl: string }> = [
  {
    name: "001_create_projects",
    ddl: `create collection projects {
      id: u64 primary auto_increment,
      slug: string(64) unique not_null,
      name: string(120) not_null,
      created_at: timestamp
    }`,
  },
  {
    name: "002_create_tasks",
    ddl: `create collection tasks {
      id: u64 primary auto_increment,
      project_id: u64 not_null,
      title: string(200) not_null,
      status: string(24) not_null,
      priority: u8 not_null,
      assignee: string(80),
      index idx_tasks_project on (project_id),
      index idx_tasks_status on (status)
    }`,
  },
  {
    name: "003_create_columnar_activity_events",
    ddl: `create collection activity_events {
      id: u64 primary auto_increment,
      project_id: u64 not_null,
      event_type: string(32) not_null,
      duration_ms: f64 not_null,
      store column for (id, project_id, event_type, duration_ms)
    }`,
  },
];

export async function runMigrations(pool: Pool): Promise<string[]> {
  const applied: string[] = [];
  await withClient(pool, async (client) => {
    for (const migration of MIGRATIONS) {
      try {
        await client.execute(migration.ddl);
        applied.push(migration.name);
      } catch (error) {
        const msg = error instanceof Error ? error.message.toLowerCase() : "";
        if (msg.includes("exists already") || msg.includes("already exists")) {
          continue;
        }
        throw error;
      }
    }
  });
  return applied;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const pool = createPool();
  try {
    const applied = await runMigrations(pool);
    console.log(
      applied.length > 0
        ? `Applied migrations: ${applied.join(", ")}`
        : "All migrations already applied.",
    );
  } finally {
    await pool.close();
  }
}
