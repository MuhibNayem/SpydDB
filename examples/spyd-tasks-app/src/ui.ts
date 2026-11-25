/** Self-contained dark-mode frontend for spyd-tasks-app. */

export function renderAppHtml(): string {
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>SpydTasks — Powered by SpydDB</title>
  <style>
    :root {
      --bg: #0d1117; --panel: #131922; --elevated: #1a2230;
      --border: #2c384c; --text: #ebf1f8; --muted: #8b9bb4;
      --accent: #38bdf8; --ok: #34d399; --warn: #fbbf24; --danger: #fb7185;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; font-family: system-ui, -apple-system, sans-serif;
      background: var(--bg); color: var(--text); line-height: 1.5;
    }
    header {
      display: flex; justify-content: space-between; align-items: center;
      padding: 16px 28px; background: var(--panel); border-bottom: 1px solid var(--border);
    }
    .brand { font-size: 18px; font-weight: 700; color: var(--accent); }
    .badge {
      font-size: 12px; padding: 3px 10px; border-radius: 999px;
      background: rgba(52,211,153,0.14); color: var(--ok); border: 1px solid rgba(52,211,153,0.4);
    }
    main { max-width: 1120px; margin: 24px auto; padding: 0 20px; display: grid; grid-template-columns: 2fr 1fr; gap: 20px; }
    @media (max-width: 860px) { main { grid-template-columns: 1fr; } }
    .card {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 10px; padding: 18px;
    }
    h2 { margin: 0 0 12px; font-size: 15px; color: var(--text); text-transform: uppercase; letter-spacing: 0.04em; }
    form.create { display: grid; grid-template-columns: 1fr 140px 90px 140px auto; gap: 8px; margin-bottom: 16px; }
    @media (max-width: 720px) { form.create { grid-template-columns: 1fr; } }
    input, select, button {
      background: var(--elevated); color: var(--text); border: 1px solid var(--border);
      border-radius: 6px; padding: 8px 10px; font-size: 13px;
    }
    button.primary { background: var(--accent); color: #06131f; font-weight: 600; border: none; cursor: pointer; }
    button.ghost { cursor: pointer; }
    button.danger { color: var(--danger); border-color: rgba(251,113,133,0.4); cursor: pointer; }
    .filters { display: flex; gap: 8px; margin-bottom: 12px; }
    .filters button.active { border-color: var(--accent); color: var(--accent); }
    .task-row {
      display: flex; align-items: center; justify-content: space-between;
      padding: 10px 12px; border: 1px solid var(--border); border-radius: 8px;
      background: var(--elevated); margin-bottom: 8px;
    }
    .task-meta { font-size: 12px; color: var(--muted); }
    .stat-row { display: flex; justify-content: space-between; padding: 6px 0; border-bottom: 1px solid var(--border); font-size: 13px; }
    .stat-row:last-child { border-bottom: none; }
    .mono { font-family: ui-monospace, monospace; }
  </style>
</head>
<body>
  <header>
    <div class="brand">⚡ SpydTasks <span style="color:var(--muted);font-weight:400;font-size:13px;">Primary DB: SpydDB (TLS SpydWire)</span></div>
    <div id="db-pill" class="badge">Connected</div>
  </header>

  <main>
    <section class="card">
      <h2>Tasks</h2>
      <form class="create" id="create-form">
        <input id="title" placeholder="New task title..." required />
        <select id="project"></select>
        <select id="priority">
          <option value="1">P1 High</option>
          <option value="2" selected>P2 Med</option>
          <option value="3">P3 Low</option>
        </select>
        <input id="assignee" placeholder="Assignee" value="Dev User" />
        <button class="primary" type="submit">+ Add Task</button>
      </form>

      <div class="filters">
        <button class="ghost active" data-status="">All</button>
        <button class="ghost" data-status="todo">To Do</button>
        <button class="ghost" data-status="in_progress">In Progress</button>
        <button class="ghost" data-status="done">Done</button>
      </div>

      <div id="task-list">Loading...</div>
    </section>

    <aside style="display:flex;flex-direction:column;gap:20px;">
      <div class="card">
        <h2>Columnar Analytics</h2>
        <div id="analytics-box">Loading...</div>
      </div>
      <div class="card">
        <h2>SpydDB Engine</h2>
        <div id="stats-box">Loading...</div>
      </div>
    </aside>
  </main>

  <script>
    let activeStatus = "";
    const projectsById = new Map();

    async function api(url, opts) {
      const res = await fetch(url, opts);
      if (!res.ok) throw new Error(await res.text());
      return res.json();
    }

    async function loadProjects() {
      const { projects } = await api("/api/projects");
      const sel = document.getElementById("project");
      sel.innerHTML = "";
      for (const p of projects) {
        projectsById.set(String(p.id), p.name);
        const opt = document.createElement("option");
        opt.value = p.id;
        opt.textContent = p.name;
        sel.appendChild(opt);
      }
    }

    function nextStatus(cur) {
      return cur === "todo" ? "in_progress" : cur === "in_progress" ? "done" : "todo";
    }

    async function refresh() {
      const qs = activeStatus ? "?status=" + encodeURIComponent(activeStatus) : "";
      const [{ tasks }, analytics, stats] = await Promise.all([
        api("/api/tasks" + qs),
        api("/api/analytics"),
        api("/api/db-stats"),
      ]);

      const list = document.getElementById("task-list");
      list.innerHTML = tasks.length ? "" : '<div style="color:var(--muted)">No matching tasks.</div>';
      for (const t of tasks) {
        const row = document.createElement("div");
        row.className = "task-row";
        row.innerHTML = \`
          <div>
            <div><strong>#\${t.id}</strong> \${t.title}</div>
            <div class="task-meta">\${projectsById.get(String(t.project_id)) || "Project " + t.project_id} • P\${t.priority} • \${t.assignee} • <span class="mono">\${t.status}</span></div>
          </div>
          <div style="display:flex;gap:6px;">
            <button class="ghost" onclick="advanceTask(\${t.id}, '\${t.status}')">Advance →</button>
            <button class="danger" onclick="removeTask(\${t.id})">Delete</button>
          </div>\`;
        list.appendChild(row);
      }

      const ab = document.getElementById("analytics-box");
      ab.innerHTML = analytics.columnarEvents.map(e =>
        \`<div class="stat-row"><span>\${e.event_type}</span><span class="mono">\${e.events} (avg \${Number(e.avg_ms).toFixed(2)}ms)</span></div>\`
      ).join("") || '<div class="task-meta">No events yet.</div>';

      const sb = document.getElementById("stats-box");
      sb.innerHTML = \`
        <div class="stat-row"><span>WAL Last LSN</span><span class="mono">\${stats.wal.last_lsn ?? 0}</span></div>
        <div class="stat-row"><span>WAL Segments</span><span class="mono">\${stats.wal.segments ?? 0}</span></div>
        <div class="stat-row"><span>Buffer Pool Hits</span><span class="mono">\${stats.bufferPool.hits ?? 0}</span></div>
        <div class="stat-row"><span>Resident Pages</span><span class="mono">\${stats.bufferPool.resident_pages ?? 0}</span></div>\`;
    }

    window.advanceTask = async (id, cur) => {
      await api("/api/tasks/" + id, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ status: nextStatus(cur) }),
      });
      await refresh();
    };

    window.removeTask = async (id) => {
      await api("/api/tasks/" + id, { method: "DELETE" });
      await refresh();
    };

    document.getElementById("create-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      await api("/api/tasks", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          projectId: Number(document.getElementById("project").value),
          title: document.getElementById("title").value,
          priority: Number(document.getElementById("priority").value),
          assignee: document.getElementById("assignee").value,
        }),
      });
      document.getElementById("title").value = "";
      await refresh();
    });

    for (const btn of document.querySelectorAll(".filters button")) {
      btn.addEventListener("click", async () => {
        document.querySelectorAll(".filters button").forEach(b => b.classList.remove("active"));
        btn.classList.add("active");
        activeStatus = btn.dataset.status || "";
        await refresh();
      });
    }

    loadProjects().then(refresh);
  </script>
</body>
</html>`;
}
