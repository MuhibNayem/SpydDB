/** End-to-end integration tests running against the Dockerized SpydDB instance. */

import assert from "node:assert/strict";
import test from "node:test";

import { createPool } from "../src/db.ts";
import { runMigrations } from "../src/migrate.ts";
import { runSeed } from "../src/seed.ts";
import { createAppServer } from "../src/server.ts";

test("end-user SpydTasks CRUD, columnar analytics, and db-stats over TLS SpydWire", async () => {
  const pool = createPool();
  const server = createAppServer(pool);

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert(address && typeof address === "object");
  const baseUrl = `http://127.0.0.1:${address.port}`;

  try {
    // 1. Migrations and seed are safely idempotent.
    const extraMigrations = await runMigrations(pool);
    assert.equal(extraMigrations.length, 0);
    const reseeded = await runSeed(pool);
    assert.equal(reseeded, false);

    // 2. Health check pings live SpydDB over TLS.
    const healthRes = await fetch(`${baseUrl}/healthz`);
    assert.equal(healthRes.status, 200);
    assert.deepEqual(await healthRes.json(), { status: "ok", database: "spyddb" });

    // 3. Seeded projects exist.
    const projectsBody = (await (await fetch(`${baseUrl}/api/projects`)).json()) as {
      projects: Array<{ id: number; slug: string }>;
    };
    assert(projectsBody.projects.length >= 2);
    const projectId = projectsBody.projects[0].id;

    // 4. Create -> Read -> Update -> Delete task persisted in SpydDB.
    const createRes = await fetch(`${baseUrl}/api/tasks`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        projectId,
        title: "Verify live Docker end-user workflow",
        priority: 1,
        assignee: "Integration Test",
      }),
    });
    assert.equal(createRes.status, 201);
    const created = (await createRes.json()) as { task: { id: number; status: string } };
    assert.equal(created.task.status, "todo");

    const listBody = (await (await fetch(`${baseUrl}/api/tasks?projectId=${projectId}`)).json()) as {
      tasks: Array<{ id: number; title: string }>;
    };
    assert(listBody.tasks.some((t) => t.id === created.task.id));

    const patchRes = await fetch(`${baseUrl}/api/tasks/${created.task.id}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ status: "done" }),
    });
    assert.equal(patchRes.status, 200);
    const patched = (await patchRes.json()) as { task: { status: string } };
    assert.equal(patched.task.status, "done");

    const delRes = await fetch(`${baseUrl}/api/tasks/${created.task.id}`, {
      method: "DELETE",
    });
    assert.equal(delRes.status, 200);

    // 5. Columnar analytics and engine stats work over the same pool.
    const analyticsRes = await fetch(`${baseUrl}/api/analytics`);
    assert.equal(analyticsRes.status, 200);
    const analytics = (await analyticsRes.json()) as {
      byStatus: Array<Record<string, unknown>>;
      columnarEvents: Array<{ event_type: string; events: number }>;
    };
    assert(analytics.byStatus.length > 0);
    assert(analytics.columnarEvents.some((e) => e.event_type === "task_completed"));

    const statsRes = await fetch(`${baseUrl}/api/db-stats`);
    assert.equal(statsRes.status, 200);
    const stats = (await statsRes.json()) as {
      wal: { last_lsn: number };
      bufferPool: { hits: number };
    };
    assert(stats.wal.last_lsn > 0);
    assert(stats.bufferPool.hits >= 0);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await pool.close();
  }
});
