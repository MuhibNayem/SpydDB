/** HTTP API & Web UI server backed by SpydDB. */

import http from "node:http";
import { pathToFileURL } from "node:url";
import type { Pool } from "../../../clients/typescript/src/index.ts";
import { createPool, jsonSafe, loadDotEnv, withClient } from "./db.ts";
import {
  createTask,
  deleteTask,
  getAnalytics,
  getDbStats,
  isValidStatus,
  listProjects,
  listTasks,
  updateTaskStatus,
} from "./repository.ts";
import { renderAppHtml } from "./ui.ts";

async function readJsonBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  return JSON.parse(raw) as Record<string, unknown>;
}

function sendJson(res: http.ServerResponse, status: number, payload: unknown): void {
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8" });
  res.end(JSON.stringify(jsonSafe(payload)));
}

export function createAppServer(pool: Pool): http.Server {
  return http.createServer(async (req, res) => {
    const method = req.method ?? "GET";
    const url = new URL(req.url ?? "/", "http://127.0.0.1");

    try {
      if (method === "GET" && url.pathname === "/") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(renderAppHtml());
        return;
      }

      if (method === "GET" && url.pathname === "/healthz") {
        await withClient(pool, (client) => client.ping());
        sendJson(res, 200, { status: "ok", database: "spyddb" });
        return;
      }

      if (method === "GET" && url.pathname === "/api/projects") {
        const projects = await listProjects(pool);
        sendJson(res, 200, { projects });
        return;
      }

      if (method === "GET" && url.pathname === "/api/tasks") {
        const status = url.searchParams.get("status") ?? undefined;
        const projRaw = url.searchParams.get("projectId");
        const projectId = projRaw ? Number(projRaw) : undefined;
        const tasks = await listTasks(pool, { status, projectId });
        sendJson(res, 200, { tasks });
        return;
      }

      if (method === "POST" && url.pathname === "/api/tasks") {
        const body = await readJsonBody(req);
        const title = String(body.title ?? "").trim();
        const projectId = Number(body.projectId ?? 1);
        const priority = Number(body.priority ?? 2);
        const assignee = String(body.assignee ?? "Dev User");
        if (!title) {
          sendJson(res, 400, { error: "title is required" });
          return;
        }
        const task = await createTask(pool, { projectId, title, priority, assignee });
        sendJson(res, 201, { task });
        return;
      }

      const taskMatch = /^\/api\/tasks\/(\d+)$/.exec(url.pathname);
      if (taskMatch) {
        const id = Number(taskMatch[1]);
        if (method === "PATCH") {
          const body = await readJsonBody(req);
          const status = String(body.status ?? "");
          if (!isValidStatus(status)) {
            sendJson(res, 400, { error: "status must be todo, in_progress, or done" });
            return;
          }
          const task = await updateTaskStatus(pool, id, status);
          if (!task) {
            sendJson(res, 404, { error: "task not found" });
            return;
          }
          sendJson(res, 200, { task });
          return;
        }
        if (method === "DELETE") {
          const deleted = await deleteTask(pool, id);
          if (!deleted) {
            sendJson(res, 404, { error: "task not found" });
            return;
          }
          sendJson(res, 200, { deleted: true });
          return;
        }
      }

      if (method === "GET" && url.pathname === "/api/analytics") {
        sendJson(res, 200, await getAnalytics(pool));
        return;
      }

      if (method === "GET" && url.pathname === "/api/db-stats") {
        sendJson(res, 200, await getDbStats(pool));
        return;
      }

      sendJson(res, 404, { error: "not found" });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      sendJson(res, 500, { error: message });
    }
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  loadDotEnv();
  const port = Number(process.env.APP_PORT ?? "3000");
  const pool = createPool();
  const server = createAppServer(pool);

  server.listen(port, "127.0.0.1", () => {
    console.log(`SpydTasks listening on http://127.0.0.1:${port}`);
  });

  const shutdown = async () => {
    server.close();
    await pool.close();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}
