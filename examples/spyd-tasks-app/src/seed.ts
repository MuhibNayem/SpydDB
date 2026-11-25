/** Idempotent starter data seeding over TLS SpydWire. */

import { pathToFileURL } from "node:url";
import { UIntValue } from "../../../clients/typescript/src/index.ts";
import type { Pool } from "../../../clients/typescript/src/index.ts";
import { createPool, withClient } from "./db.ts";

export async function runSeed(pool: Pool): Promise<boolean> {
  return withClient(pool, async (client) => {
    const countRes = await client.execute("projects | count");
    const existing = Number(countRes.scalar() ?? 0);
    if (existing > 0) {
      return false;
    }

    const now = new Date();
    const coreProj = await client.execute(
      `projects | insert { slug: $1, name: $2, created_at: $3 } | returning id`,
      ["core-platform", "Core Storage Platform", now],
    );
    const coreId = new UIntValue(coreProj.scalar() as bigint | number, 64);

    const portalProj = await client.execute(
      `projects | insert { slug: $1, name: $2, created_at: $3 } | returning id`,
      ["customer-portal", "Customer Portal", now],
    );
    const portalId = new UIntValue(portalProj.scalar() as bigint | number, 64);

    const starterTasks: Array<[UIntValue, string, string, number, string]> = [
      [coreId, "Enable mlockall & CAP_IPC_LOCK in prod", "done", 1, "Ada Lovelace"],
      [coreId, "Verify PITR restore on staging volume", "done", 1, "Grace Hopper"],
      [coreId, "Benchmark columnar activity aggregations", "in_progress", 2, "Alan Turing"],
      [portalId, "Ship TLS-authenticated SpydWire pool", "in_progress", 1, "Margaret Hamilton"],
      [portalId, "Add task status filter UI", "todo", 3, "Ken Thompson"],
    ];

    for (const [projectId, title, status, priority, assignee] of starterTasks) {
      await client.execute(
        `tasks | insert { project_id: $1, title: $2, status: $3, priority: $4, assignee: $5 }`,
        [projectId, title, status, new UIntValue(priority, 8), assignee],
      );
    }

    const starterEvents: Array<[UIntValue, string, number]> = [
      [coreId, "task_created", 1.8],
      [coreId, "task_completed", 4.2],
      [coreId, "task_completed", 3.5],
      [portalId, "task_created", 2.1],
      [portalId, "task_updated", 1.4],
      [portalId, "task_created", 1.9],
    ];

    for (const [projectId, eventType, durationMs] of starterEvents) {
      await client.execute(
        `activity_events | insert { project_id: $1, event_type: $2, duration_ms: $3 }`,
        [projectId, eventType, durationMs],
      );
    }

    return true;
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const pool = createPool();
  try {
    const seeded = await runSeed(pool);
    console.log(
      seeded ? "Seeded projects, tasks, and columnar activity_events." : "Database already seeded.",
    );
  } finally {
    await pool.close();
  }
}
