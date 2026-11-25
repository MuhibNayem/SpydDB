/** Data-access repository translating app operations into parameterized SpydQL. */

import { UIntValue } from "../../../clients/typescript/src/index.ts";
import type { Pool } from "../../../clients/typescript/src/index.ts";
import { withClient } from "./db.ts";

export type TaskStatus = "todo" | "in_progress" | "done";

export interface CreateTaskInput {
  projectId: number | bigint;
  title: string;
  priority: number;
  assignee: string;
  status?: TaskStatus;
}

export function isValidStatus(value: string): value is TaskStatus {
  return value === "todo" || value === "in_progress" || value === "done";
}

export async function listProjects(pool: Pool): Promise<Array<Record<string, unknown>>> {
  return withClient(pool, async (client) => {
    const res = await client.execute(
      "projects | pick id, slug, name, created_at | sort id",
    );
    return res.dicts;
  });
}

export async function listTasks(
  pool: Pool,
  filters: { status?: string; projectId?: number } = {},
): Promise<Array<Record<string, unknown>>> {
  return withClient(pool, async (client) => {
    const predicates: string[] = [];
    const params: unknown[] = [];

    if (filters.status && isValidStatus(filters.status)) {
      params.push(filters.status);
      predicates.push(`status == $${params.length}`);
    }
    if (filters.projectId !== undefined && Number.isInteger(filters.projectId) && filters.projectId > 0) {
      params.push(new UIntValue(filters.projectId, 64));
      predicates.push(`project_id == $${params.length}`);
    }

    const whereClause = predicates.length > 0 ? ` | where ${predicates.join(" and ")}` : "";
    const res = await client.execute(
      `tasks${whereClause} | pick id, project_id, title, status, priority, assignee | sort priority, id`,
      params,
    );
    return res.dicts;
  });
}

export async function createTask(
  pool: Pool,
  input: CreateTaskInput,
): Promise<Record<string, unknown>> {
  const status: TaskStatus = input.status ?? "todo";
  const priority = Math.max(1, Math.min(5, Math.trunc(input.priority || 2)));
  const start = performance.now();

  return withClient(pool, async (client) => {
    const res = await client.execute(
      `tasks | insert { project_id: $1, title: $2, status: $3, priority: $4, assignee: $5 } | returning id, project_id, title, status, priority, assignee`,
      [
        new UIntValue(input.projectId, 64),
        input.title.trim(),
        status,
        new UIntValue(priority, 8),
        input.assignee.trim() || "Unassigned",
      ],
    );
    const created = res.one();
    const durationMs = Math.max(0.1, Number((performance.now() - start).toFixed(3)));
    await client.execute(
      `activity_events | insert { project_id: $1, event_type: $2, duration_ms: $3 }`,
      [new UIntValue(input.projectId, 64), "task_created", durationMs],
    );
    return created;
  });
}

export async function updateTaskStatus(
  pool: Pool,
  id: number | bigint,
  status: TaskStatus,
): Promise<Record<string, unknown> | null> {
  const start = performance.now();
  return withClient(pool, async (client) => {
    const res = await client.execute(
      `tasks | where id == $1 | set { status: $2 } | returning id, project_id, title, status, priority, assignee`,
      [new UIntValue(id, 64), status],
    );
    const updated = res.first();
    if (!updated) return null;

    const eventType = status === "done" ? "task_completed" : "task_updated";
    const durationMs = Math.max(0.1, Number((performance.now() - start).toFixed(3)));
    await client.execute(
      `activity_events | insert { project_id: $1, event_type: $2, duration_ms: $3 }`,
      [new UIntValue(updated.project_id as number | bigint, 64), eventType, durationMs],
    );
    return updated;
  });
}

export async function deleteTask(pool: Pool, id: number | bigint): Promise<boolean> {
  return withClient(pool, async (client) => {
    const existing = await client.execute(
      `tasks | where id == $1 | pick id, project_id`,
      [new UIntValue(id, 64)],
    );
    const task = existing.first();
    if (!task) return false;

    const del = await client.execute(`tasks | where id == $1 | delete`, [
      new UIntValue(id, 64),
    ]);
    if (del.affected > 0) {
      await client.execute(
        `activity_events | insert { project_id: $1, event_type: $2, duration_ms: $3 }`,
        [new UIntValue(task.project_id as number | bigint, 64), "task_deleted", 0.5],
      );
      return true;
    }
    return false;
  });
}

export async function getAnalytics(pool: Pool): Promise<{
  byStatus: Array<Record<string, unknown>>;
  columnarEvents: Array<Record<string, unknown>>;
}> {
  return withClient(pool, async (client) => {
    const statusRes = await client.execute(
      `tasks | group by status | agg count() as total | sort status`,
    );
    const eventsRes = await client.execute(
      `activity_events | group by event_type | agg count() as events, avg(duration_ms) as avg_ms | sort -events`,
    );
    return {
      byStatus: statusRes.dicts,
      columnarEvents: eventsRes.dicts,
    };
  });
}

export async function getDbStats(pool: Pool): Promise<{
  wal: Record<string, unknown>;
  bufferPool: Record<string, unknown>;
}> {
  return withClient(pool, async (client) => {
    const walRes = await client.execute("system | stats wal");
    const bpRes = await client.execute("system | stats buffer_pool");
    const toMap = (dicts: Array<Record<string, unknown>>) =>
      Object.fromEntries(dicts.map((d) => [String(d.metric), d.value]));
    return {
      wal: toMap(walRes.dicts),
      bufferPool: toMap(bpRes.dicts),
    };
  });
}
