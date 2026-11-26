(function () {
  "use strict";

  const FIELD_TYPES = [
    "u64", "i64", "u32", "i32", "f64", "bool", "text",
    "string(64)", "string(120)", "string(255)", "decimal(12, 2)",
    "timestamp", "date", "uuid", "json", "bytes",
    "vector(4)", "geo_point", "inet"
  ];

  const LATENCY_LABELS = ["≤1ms", "≤5ms", "≤10ms", "≤50ms", "≤100ms", "≤500ms", "≤1s", "≤5s"];

  const SNIPPETS = [
    {
      title: "System Overview (All Stats)",
      desc: "Buffer pool, WAL, storage, access, catalog, and security metrics",
      sql: "system | stats all"
    },
    {
      title: "Active Queries",
      desc: "Inspect currently running statements",
      sql: "system | queries active"
    },
    {
      title: "Collections & Indexes Catalog",
      desc: "Inspect collections and B-Tree/FullText/HNSW/R-Tree/Blind indexes",
      sql: "system | stats indexes"
    },
    {
      title: "Security & Access Audit Stats",
      desc: "Roles, row policies, and security counters",
      sql: "system | stats security"
    },
    {
      title: "Create Relational Collection",
      desc: "Typed collection with primary key, constraints, and secondary index",
      sql: "create collection orders {\n  id: u64 primary auto_increment,\n  customer: string(80) not_null,\n  amount: f64 not_null,\n  status: string(24) default \"pending\",\n  index idx_customer on (customer)\n}"
    },
    {
      title: "Create Full-Text Schemaless Collection",
      desc: "Document collection with trigram & BM25 full-text index",
      sql: "create collection articles {\n  id: u64 primary,\n  title: text not_null,\n  body: text,\n  schemaless,\n  index ft_title on (title) using fulltext,\n  index ft_body on (body) using fulltext\n}"
    },
    {
      title: "Create Columnar Analytics Collection",
      desc: "Columnar layout for vectorized analytics scans",
      sql: "create collection events {\n  id: u64 primary,\n  region: string(32),\n  latency_ms: f64,\n  status_code: u16,\n  store column for (id, region, latency_ms, status_code)\n}"
    },
    {
      title: "Parameterized Filter Query ($1)",
      desc: "Open the Params drawer and add JSON values for $1",
      sql: "orders | where amount >= $1 | sort amount desc | take 25"
    },
    {
      title: "Grouped Aggregation Pipeline",
      desc: "Group rows, aggregate counts & sums, and sort descending",
      sql: "orders\n  | group by status\n  | agg count = count(), revenue = sum(amount)\n  | sort revenue desc"
    }
  ];

  const state = {
    token: "",
    remember: false,
    database: "",
    session: null,
    catalog: null,
    activeView: "data",
    nextQueryId: 1000,
    activeSchemaFilter: "all",
    schemaSelected: null,
    schemaActiveTab: "cols",
    data: {
      collection: null,
      where: "",
      sort: "",
      dir: "asc",
      limit: 25,
      offset: 0,
      total: null,
      columns: [],
      rows: []
    },
    search: {
      query: "",
      selectedCollections: [],
      allFacets: {},
      hits: [],
      suggestItems: [],
      suggestIndex: -1,
      timer: null,
      inspectHit: null,
      searchAbort: null,
      suggestAbort: null
    },
    query: {
      nextTabId: 1,
      activeTabId: 1,
      tabs: [
        {
          id: 1,
          title: "Query 1",
          sql: "system | stats collections",
          params: [],
          result: null,
          error: "",
          running: false,
          runningQueryId: null,
          outTab: "table"
        }
      ],
      history: []
    },
    ops: {
      activeTab: "all",
      intervalId: null
    },
    apm: {
      activeTab: "services",
      selectedTraceId: null,
      selectedSpanId: null,
      flameRoot: null,
      flameStack: []
    },
    alerts: {
      activeTab: "slos"
    },
    toastTimer: null,
    confirmAction: null,
    ddlContext: null,
    rowEditContext: null
  };

  function $(id) {
    return document.getElementById(id);
  }

  function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    if (attrs) {
      for (const [key, val] of Object.entries(attrs)) {
        if (val === undefined || val === null || val === false) continue;
        if (key === "className") {
          node.className = val;
        } else if (key === "dataset") {
          for (const [dk, dv] of Object.entries(val)) {
            node.dataset[dk] = dv;
          }
        } else if (key.startsWith("on") && typeof val === "function") {
          node.addEventListener(key.slice(2).toLowerCase(), val);
        } else if (key === "checked" || key === "disabled" || key === "hidden" || key === "required" || key === "selected") {
          node[key] = Boolean(val);
        } else if (key === "value") {
          node.value = val;
        } else {
          node.setAttribute(key, val === true ? "" : String(val));
        }
      }
    }
    for (const child of children) {
      if (child === null || child === undefined || child === false) continue;
      if (typeof child === "string" || typeof child === "number") {
        node.appendChild(document.createTextNode(String(child)));
      } else if (Array.isArray(child)) {
        for (const item of child) {
          if (item !== null && item !== undefined && item !== false) {
            node.appendChild(typeof item === "object" ? item : document.createTextNode(String(item)));
          }
        }
      } else {
        node.appendChild(child);
      }
    }
    return node;
  }

  function appendHighlightedText(parent, text) {
    const raw = String(text ?? "");
    let pos = 0;
    while (pos < raw.length) {
      const start = raw.indexOf("<em>", pos);
      if (start === -1) {
        parent.appendChild(document.createTextNode(raw.slice(pos)));
        break;
      }
      if (start > pos) {
        parent.appendChild(document.createTextNode(raw.slice(pos, start)));
      }
      const end = raw.indexOf("</em>", start + 4);
      if (end === -1) {
        parent.appendChild(document.createTextNode(raw.slice(start)));
        break;
      }
      const em = document.createElement("em");
      em.textContent = raw.slice(start + 4, end);
      parent.appendChild(em);
      pos = end + 5;
    }
  }

  function showToast(msg) {
    const toast = $("global-toast");
    toast.textContent = msg;
    toast.hidden = false;
    if (state.toastTimer) clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(() => {
      toast.hidden = true;
    }, 3200);
  }

  function quoteIdent(name) {
    return "`" + String(name).replace(/`/g, "``") + "`";
  }

  function qualifiedTarget(schema, name) {
    if (schema && schema !== "public") {
      return `${quoteIdent(schema)}.${quoteIdent(name)}`;
    }
    return quoteIdent(name);
  }

  function toSpydLiteral(val) {
    if (val === null || val === undefined) return "null";
    if (typeof val === "boolean") return val ? "true" : "false";
    if (typeof val === "number") return Number.isFinite(val) ? String(val) : "null";
    if (typeof val === "string") return JSON.stringify(val);
    return JSON.stringify(val);
  }

  function unwrapValue(v) {
    if (v === null || v === undefined) return null;
    if (typeof v !== "object" || Array.isArray(v)) return v;
    const keys = Object.keys(v);
    if (keys.length === 1) {
      const k = keys[0];
      if (
        k === "Json" || k === "Vector" || k === "Decimal" ||
        k === "Timestamp" || k === "Date" || k === "Uuid" ||
        k === "Inet" || k === "GeoPoint" || k === "Bytes"
      ) {
        return v[k];
      }
    }
    return v;
  }

  function formatCell(raw) {
    const v = unwrapValue(raw);
    if (v === null || v === undefined) return "null";
    if (typeof v === "string") return v;
    if (typeof v === "number" || typeof v === "boolean") return String(v);
    return JSON.stringify(v);
  }

  function downloadFile(filename, mime, content) {
    const blob = new Blob([content], { type: mime });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  function csvEscape(s) {
    const str = String(s ?? "");
    return /[",\n\r]/.test(str) ? `"${str.replace(/"/g, '""')}"` : str;
  }

  function renderTable(container, columns, rows, rowActionsFn, captionText) {
    container.replaceChildren();
    if (!columns || columns.length === 0) {
      container.appendChild(el("div", { className: "empty-card" }, "Statement executed with no result columns."));
      return;
    }
    const colNames = columns.map((c) => (typeof c === "string" ? c : c.name));
    const table = el("table");
    if (captionText) {
      table.appendChild(el("caption", { className: "visually-hidden" }, captionText));
    }
    const theadRow = el("tr");
    for (const name of colNames) {
      theadRow.appendChild(el("th", { scope: "col" }, name));
    }
    if (rowActionsFn) {
      theadRow.appendChild(el("th", { scope: "col" }, "Actions"));
    }
    table.appendChild(el("thead", null, theadRow));

    const tbody = el("tbody");
    if (!rows || rows.length === 0) {
      const span = colNames.length + (rowActionsFn ? 1 : 0);
      tbody.appendChild(
        el("tr", null, el("td", { colspan: String(span), className: "muted" }, "No rows returned."))
      );
    } else {
      rows.forEach((row, idx) => {
        const tr = el("tr");
        colNames.forEach((colName, cIdx) => {
          const text = formatCell(row[cIdx]);
          tr.appendChild(el("td", { "data-label": colName, title: text }, text));
        });
        if (rowActionsFn) {
          const actionsEl = rowActionsFn(row, colNames, idx);
          tr.appendChild(el("td", { className: "actions-cell", "data-label": "Actions" }, actionsEl));
        }
        tbody.appendChild(tr);
      });
    }
    table.appendChild(tbody);
    container.appendChild(table);
  }

  async function api(path, opts = {}) {
    const headers = Object.assign({}, opts.headers || {});
    if (state.token) {
      headers["Authorization"] = `Bearer ${state.token}`;
    }
    if (state.database) {
      headers["X-Spyd-Database"] = state.database;
    }
    if (opts.body !== undefined && !headers["Content-Type"]) {
      headers["Content-Type"] = "application/json";
    }
    const fetchOpts = {
      method: opts.method || (opts.body !== undefined ? "POST" : "GET"),
      headers,
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined
    };
    if (opts.signal) fetchOpts.signal = opts.signal;

    let res;
    try {
      res = await fetch(path, fetchOpts);
    } catch (firstErr) {
      if (firstErr?.name === "AbortError" || opts.signal?.aborted) {
        throw firstErr;
      }
      await new Promise((r) => setTimeout(r, 250));
      if (opts.signal?.aborted) {
        throw firstErr;
      }
      try {
        res = await fetch(path, fetchOpts);
      } catch {
        const netErr = new Error("Could not reach SpydDB server. Verify spyd-server is running and try again.");
        netErr.code = "network_error";
        throw netErr;
      }
    }

    const text = await res.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : {};
    } catch {
      data = { raw: text };
    }
    if (!res.ok) {
      if (res.status === 401 && !opts.allowUnauthorized) {
        signOut("Session expired or unauthorized. Please sign in again.");
      }
      const msg = data?.error?.message || `HTTP ${res.status} error`;
      const err = new Error(msg);
      err.status = res.status;
      err.code = data?.error?.code || "http_error";
      throw err;
    }
    return data;
  }

  function runSql(sql, parameters = [], queryId) {
    const body = { sql, parameters };
    if (queryId) body.query_id = queryId;
    return api("/v1/query", { method: "POST", body });
  }

  function allocQueryId() {
    state.nextQueryId += 1;
    return state.nextQueryId;
  }

  /* =========================================================
     Theme, Dialog & Popover Fallbacks (modern-web-guidance)
  ========================================================= */

  function initTheme() {
    const saved = localStorage.getItem("spyd_theme") || "light";
    $("theme-select").value = saved;
    applyTheme(saved);
    $("theme-select").addEventListener("change", (e) => {
      const val = e.target.value;
      localStorage.setItem("spyd_theme", val);
      applyTheme(val);
    });
  }

  function applyTheme(mode) {
    document.documentElement.dataset.theme = mode || "light";
  }

  const reducedMotionMq = window.matchMedia ? window.matchMedia("(prefers-reduced-motion: reduce)") : { matches: false };

  function supportsAnimatedTopLayer() {
    return (
      !reducedMotionMq.matches &&
      typeof CSS !== "undefined" &&
      typeof CSS.supports === "function" &&
      CSS.supports("transition-behavior", "allow-discrete")
    );
  }

  function closeTopLayer(dialog) {
    if (!dialog || !dialog.open) return;
    if (dialog.hasAttribute("data-closing")) return;
    if (!supportsAnimatedTopLayer()) {
      dialog.close();
      return;
    }
    dialog.setAttribute("data-closing", "");
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      dialog.removeEventListener("transitionend", onEnd);
      clearTimeout(timer);
      dialog.removeAttribute("data-closing");
      if (dialog.open) dialog.close();
    };
    const onEnd = (e) => {
      if (e.target === dialog) finish();
    };
    const timer = setTimeout(finish, 240);
    dialog.addEventListener("transitionend", onEnd);
  }

  function setupDialogBehaviors(dialog) {
    dialog.addEventListener("close", () => {
      dialog.removeAttribute("data-closing");
      dialog.returnValue = "";
    });
    dialog.addEventListener("cancel", (event) => {
      event.preventDefault();
      closeTopLayer(dialog);
    });
    if (!("closedBy" in HTMLDialogElement.prototype)) {
      dialog.addEventListener("click", (event) => {
        if (event.clientX === 0 && event.clientY === 0) return;
        const rect = dialog.getBoundingClientRect();
        const inside =
          event.clientX >= rect.left &&
          event.clientX <= rect.right &&
          event.clientY >= rect.top &&
          event.clientY <= rect.bottom;
        if (!inside) closeTopLayer(dialog);
      });
    }
  }

  function hidePopoverSafe(idOrEl) {
    const pop = typeof idOrEl === "string" ? $(idOrEl) : idOrEl;
    if (!pop) return;
    if (Object.hasOwn(HTMLElement.prototype, "popover")) {
      if (pop.matches(":popover-open")) {
        try { pop.hidePopover(); } catch {}
      }
    } else {
      pop.hidden = true;
      delete pop.dataset.fallbackOpen;
      if (pop.id) {
        document.querySelectorAll(`[popovertarget="${pop.id}"]`).forEach((b) => {
          b.setAttribute("aria-expanded", "false");
        });
      }
    }
  }

  const scrollFadeObservers = new WeakMap();

  function refreshScrollFadeObserver(scroller) {
    if (!scroller || CSS.supports("animation-timeline", "scroll()")) return;
    const prev = scrollFadeObservers.get(scroller);
    if (prev) prev.disconnect();
    const first = scroller.firstElementChild;
    const last = scroller.lastElementChild;
    if (!first || !last) {
      scroller.classList.remove("more-start", "more-end");
      return;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        for (const { target, intersectionRatio } of entries) {
          if (target === first) scroller.classList.toggle("more-start", intersectionRatio < 1);
          if (target === last) scroller.classList.toggle("more-end", intersectionRatio < 1);
        }
      },
      { root: scroller, threshold: 1, rootMargin: "1px" }
    );
    observer.observe(first);
    observer.observe(last);
    scrollFadeObservers.set(scroller, observer);
  }

  function initScrollFadeFallbacks() {
    if (CSS.supports("animation-timeline", "scroll()")) return;
    document.querySelectorAll(".query-tabstrip, .tablist").forEach((scroller) => {
      refreshScrollFadeObserver(scroller);
    });
  }

  function initPopovers() {
    const hasNative = Object.hasOwn(HTMLElement.prototype, "popover");
    document.querySelectorAll("[popovertarget]").forEach((btn) => {
      const target = $(btn.getAttribute("popovertarget"));
      if (!target) return;
      if (hasNative) {
        target.addEventListener("toggle", (e) => {
          btn.setAttribute("aria-expanded", String(e.newState === "open"));
        });
      } else {
        target.hidden = true;
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const open = target.hidden;
          document.querySelectorAll(".popover-panel").forEach((p) => {
            p.hidden = true;
            delete p.dataset.fallbackOpen;
          });
          target.hidden = !open;
          if (open) target.dataset.fallbackOpen = "true";
          btn.setAttribute("aria-expanded", String(open));
        });
        document.addEventListener("click", (e) => {
          if (!target.hidden && !target.contains(e.target) && e.target !== btn) {
            target.hidden = true;
            delete target.dataset.fallbackOpen;
            btn.setAttribute("aria-expanded", "false");
          }
        });
      }
    });
  }

  function initTopbarScrollShadow() {
    const topbar = $("topbar");
    const onScroll = () => {
      topbar.classList.toggle("scrolled", window.scrollY > 4);
    };
    window.addEventListener("scroll", onScroll, { passive: true });
  }

  function initMobileDrawer() {
    const drawer = $("nav-drawer");
    const openBtn = $("drawer-open");
    const closeBtn = $("drawer-close");
    const scroller = drawer.querySelector(".Drawer-scroller");
    const sheet = drawer.querySelector(".Drawer-sheet");

    async function openDrawer() {
      drawer.showModal();
      if (!CSS.supports("scroll-initial-target", "nearest")) {
        scroller.scrollTo({ left: scroller.offsetWidth, behavior: "instant" });
        await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      }
      scroller.scrollTo({ left: 0, behavior: "auto" });
    }

    function closeDrawer() {
      scroller.scrollTo({ left: scroller.offsetWidth, behavior: "auto" });
    }

    if (!CSS.supports("animation-timeline", "scroll()")) {
      scroller.addEventListener("scroll", () => {
        const w = sheet.offsetWidth || 260;
        const ratio = Math.max(0, Math.min(1, 1 - scroller.scrollLeft / w));
        drawer.style.setProperty("--drawer-backdrop", String(ratio));
      });
    }

    const visibleThreshold = Math.min(0.5, 1 / Math.max(window.innerWidth, 320));
    const observer = new IntersectionObserver(
      (entries) => {
        const entry = entries[entries.length - 1];
        if (!entry) return;
        if (entry.intersectionRatio < visibleThreshold && drawer.open) {
          drawer.close();
          openBtn.setAttribute("aria-expanded", "false");
        } else if (entry.intersectionRatio === 1) {
          openBtn.setAttribute("aria-expanded", "true");
        }
      },
      { root: drawer, threshold: [visibleThreshold, 1] }
    );
    observer.observe(sheet);

    openBtn.addEventListener("click", openDrawer);
    closeBtn.addEventListener("click", closeDrawer);
    drawer.addEventListener("click", (e) => {
      if (drawer.open && !sheet.contains(e.target)) closeDrawer();
    });
    drawer.addEventListener("cancel", (e) => {
      if (e.cancelable) {
        e.preventDefault();
        closeDrawer();
      }
    });
    $("mobile-nav-links").querySelectorAll(".nav-item").forEach((item) => {
      item.addEventListener("click", () => {
        switchView(item.dataset.view);
        closeDrawer();
      });
    });
  }

  /* =========================================================
     Authentication & Boot
  ========================================================= */

  async function checkHealth() {
    try {
      await api("/v1/health", { allowUnauthorized: true });
    } catch {
      if (!$("auth-screen").hidden) {
        const errBox = $("auth-error");
        errBox.textContent = "Cannot reach SpydDB server.";
        errBox.hidden = false;
      } else {
        showToast("Warning: SpydDB server health check failed.");
      }
    }
  }

  async function loadAuthProviders() {
    try {
      const res = await api("/v1/auth/providers", { allowUnauthorized: true });
      const ssoList = $("auth-sso-list");
      ssoList.replaceChildren();
      if (Array.isArray(res.sso) && res.sso.length > 0) {
        res.sso.forEach((p) => {
          const btn = el("button", {
            type: "button",
            className: "ghost-btn full-width",
            onClick: () => {
              window.location.href = `/v1/auth/${encodeURIComponent(p.name)}/login`;
            }
          }, `Sign in with ${p.name} (${p.kind.toUpperCase()})`);
          ssoList.appendChild(btn);
        });
        $("auth-sso-wrap").hidden = false;
      }
    } catch {
      // keep default bearer form
    }
  }

  async function authenticateWith(token, database, remember) {
    state.token = token.trim();
    state.database = database.trim();
    state.remember = remember;
    const sess = await api("/v1/session", { allowUnauthorized: true });
    state.session = sess;
    state.database = sess.database;
    sessionStorage.setItem("spyd_token", state.token);
    sessionStorage.setItem("spyd_database", state.database);
    if (remember) {
      localStorage.setItem("spyd_token", state.token);
      localStorage.setItem("spyd_database", state.database);
    } else {
      localStorage.removeItem("spyd_token");
      localStorage.removeItem("spyd_database");
    }
    enterStudio();
  }

  function resetAuthInputs() {
    const pwForm = $("auth-password-form");
    const tokForm = $("auth-form");
    if (pwForm) pwForm.reset();
    if (tokForm) tokForm.reset();
    ["auth-username", "auth-password", "auth-token"].forEach((id) => {
      const field = $(id);
      if (field) field.removeAttribute("aria-invalid");
    });
    const passInp = $("auth-password");
    const passBtn = $("auth-pass-toggle");
    if (passInp && passBtn) {
      passInp.type = "password";
      passBtn.setAttribute("aria-pressed", "false");
      passBtn.setAttribute("aria-label", "Show password");
      const label = passBtn.querySelector(".vis-label");
      if (label) label.textContent = "Show";
    }
    const tokInp = $("auth-token");
    const tokBtn = $("auth-toggle-vis");
    if (tokInp && tokBtn) {
      tokInp.type = "password";
      tokBtn.setAttribute("aria-pressed", "false");
      tokBtn.textContent = "Show";
    }
  }

  async function signOut(message) {
    const currentToken = state.token;
    state.token = "";
    state.session = null;
    state.catalog = null;
    sessionStorage.removeItem("spyd_token");
    localStorage.removeItem("spyd_token");
    if (state.ops.intervalId) {
      clearInterval(state.ops.intervalId);
      state.ops.intervalId = null;
    }
    if (currentToken) {
      try {
        await fetch("/v1/auth/logout", {
          method: "POST",
          headers: { Authorization: `Bearer ${currentToken}` }
        });
      } catch {
        // Best-effort revocation; local session state is already cleared.
      }
    }
    resetAuthInputs();
    $("studio-shell").hidden = true;
    $("auth-screen").hidden = false;
    const pop = $("session-popover");
    if (pop.matches(":popover-open")) {
      try { pop.hidePopover(); } catch {}
    }
    if (message) {
      const errBox = $("auth-error");
      errBox.textContent = message;
      errBox.hidden = false;
    } else {
      $("auth-error").hidden = true;
    }
    ($("auth-panel-password").hidden ? $("auth-token") : $("auth-username")).focus();
  }

  function enterStudio() {
    resetAuthInputs();
    $("auth-error").hidden = true;
    $("auth-screen").hidden = true;
    $("studio-shell").hidden = false;
    renderSessionChrome();
    refreshAll();
  }

  function renderSessionChrome() {
    const sess = state.session;
    if (!sess) return;
    $("session-avatar").textContent = (sess.user || "U").slice(0, 1).toUpperCase();
    $("session-label").textContent = sess.user + (sess.can_manage ? " · Admin" : "");
    $("pop-user").textContent = sess.user;
    $("pop-roles").textContent = sess.roles.length ? sess.roles.join(", ") : "(none)";
    $("pop-tenant").textContent = sess.tenant !== null && sess.tenant !== undefined ? String(sess.tenant) : "(none)";
    $("pop-manage").textContent = sess.can_manage ? "Manage (Admin)" : "Standard User";

    const dbSelect = $("db-select");
    dbSelect.replaceChildren();
    const dbs = sess.databases && sess.databases.length ? sess.databases : [sess.database];
    for (const db of dbs) {
      dbSelect.appendChild(el("option", { value: db, selected: db === state.database }, db));
    }
  }

  async function refreshAll() {
    try {
      const [sess, catalog] = await Promise.all([api("/v1/session"), api("/v1/catalog")]);
      state.session = sess;
      state.catalog = catalog;
      renderSessionChrome();
      renderDataCatalogList();
      renderSchemaView();
      renderSecurityView();
      refreshActiveViewData();
    } catch (err) {
      showToast(err.message);
    }
  }

  function refreshActiveViewData() {
    if (state.activeView === "data" && state.data.collection) {
      loadDataRows();
    } else if (state.activeView === "search" && state.search.query) {
      executeSearch();
    } else if (state.activeView === "ops") {
      refreshOpsView();
    } else if (state.activeView === "apm") {
      refreshApmView();
    } else if (state.activeView === "alerts") {
      refreshAlertsView();
    }
  }

  function switchView(view) {
    state.activeView = view;
    const views = ["data", "schema", "search", "query", "security", "ops", "apm", "alerts"];
    views.forEach((v) => {
      const section = $(`view-${v}`);
      if (section) section.hidden = v !== view;
    });
    document.querySelectorAll(".nav-item[data-view]").forEach((btn) => {
      if (btn.dataset.view === view) {
        btn.setAttribute("aria-current", "page");
      } else {
        btn.removeAttribute("aria-current");
      }
    });
    if (view === "data" && !state.data.collection && state.catalog?.collections?.length) {
      selectDataCollection(state.catalog.collections[0]);
    } else if (view === "data" && state.data.collection) {
      loadDataRows();
    } else if (view === "ops") {
      refreshOpsView();
    } else if (view === "apm") {
      refreshApmView();
    } else if (view === "alerts") {
      refreshAlertsView();
    } else if (view === "search" && !state.search.hits.length && !$("search-input").value.trim()) {
      $("search-input").value = "base";
      state.search.query = "base";
      executeSearch();
    }
  }

  /* =========================================================
     1. DATA EXPLORER & ROW CRUD
  ========================================================= */

  function findCollection(schema, name) {
    return (state.catalog?.collections || []).find(
      (c) => c.name === name && (!schema || c.schema === schema)
    );
  }

  function reconcileObjectList(container, items, { emptyText, getKey, getLabel, getBadge, getBadgeClass, isSelected, onSelect }) {
    if (!items.length) {
      container.replaceChildren(el("div", { className: "muted" }, emptyText));
      return;
    }
    const existing = Array.from(container.children);
    const matches =
      existing.length === items.length &&
      existing.every((node, idx) => {
        const item = items[idx];
        return (
          node.tagName === "BUTTON" &&
          node.classList.contains("object-item") &&
          node.dataset.objKey === getKey(item) &&
          node.dataset.badgeText === getBadge(item)
        );
      });
    if (matches) {
      existing.forEach((btn, idx) => {
        if (isSelected(items[idx])) {
          btn.setAttribute("aria-current", "true");
        } else {
          btn.removeAttribute("aria-current");
        }
      });
      return;
    }
    const frag = document.createDocumentFragment();
    items.forEach((item) => {
      const badge = getBadge(item);
      frag.appendChild(
        el(
          "button",
          {
            type: "button",
            className: "object-item",
            dataset: { objKey: getKey(item), badgeText: badge },
            "aria-current": isSelected(item) ? "true" : undefined,
            onClick: () => onSelect(item)
          },
          el("span", null, getLabel(item)),
          el("span", { className: getBadgeClass(item) }, badge)
        )
      );
    });
    container.replaceChildren(frag);
  }

  function renderDataCatalogList() {
    const list = $("data-collection-list");
    const cols = state.catalog?.collections || [];
    if (state.data.collection) {
      const refreshed = findCollection(state.data.collection.schema, state.data.collection.name);
      state.data.collection = refreshed || null;
    } else if (cols.length > 0 && state.activeView === "data") {
      selectDataCollection(cols[0]);
      return;
    }
    reconcileObjectList(list, cols, {
      emptyText: "No collections yet. Click + Table.",
      getKey: (col) => `${col.schema}\0${col.name}`,
      getLabel: (col) => (col.schema && col.schema !== "public" ? `${col.schema}.${col.name}` : col.name),
      getBadge: (col) => String(col.fields.length),
      getBadgeClass: () => "badge-pill mono",
      isSelected: (col) =>
        Boolean(
          state.data.collection &&
          state.data.collection.name === col.name &&
          state.data.collection.schema === col.schema
        ),
      onSelect: (col) => {
        if (
          state.data.collection &&
          state.data.collection.name === col.name &&
          state.data.collection.schema === col.schema
        ) {
          return;
        }
        const fresh = findCollection(col.schema, col.name);
        if (fresh) selectDataCollection(fresh);
      }
    });
  }

  function selectDataCollection(col) {
    state.data.collection = col;
    state.data.offset = 0;
    state.data.where = "";
    state.data.sort = col.fields.find((f) => f.primary_key)?.name || col.fields[0]?.name || "";
    state.data.dir = "asc";
    $("data-where-input").value = "";
    renderDataControls();
    renderDataCatalogList();
    loadDataRows();
  }

  function renderDataControls() {
    const col = state.data.collection;
    const sortSel = $("data-sort-select");
    sortSel.replaceChildren();
    sortSel.appendChild(el("option", { value: "" }, "Default order"));
    if (!col) {
      $("data-active-name").textContent = "Select a collection";
      $("data-active-meta").hidden = true;
      return;
    }
    const label = col.schema && col.schema !== "public" ? `${col.schema}.${col.name}` : col.name;
    $("data-active-name").textContent = label;
    const meta = $("data-active-meta");
    meta.textContent = col.schemaless ? "Schemaless" : `${col.fields.length} fields`;
    meta.hidden = false;

    col.fields.forEach((f) => {
      sortSel.appendChild(el("option", { value: f.name, selected: f.name === state.data.sort }, f.name));
    });
  }

  async function loadDataRows() {
    const col = state.data.collection;
    if (!col) return;
    $("data-error").hidden = true;
    $("data-status").textContent = "Loading rows…";
    const target = qualifiedTarget(col.schema, col.name);
    const whereClause = state.data.where.trim() ? ` | where (${state.data.where.trim()})` : "";
    const sortClause = state.data.sort
      ? ` | sort ${quoteIdent(state.data.sort)} ${state.data.dir === "desc" ? "desc" : "asc"}`
      : "";
    const dataSql = `${target}${whereClause}${sortClause} | skip ${state.data.offset} | take ${state.data.limit}`;
    const countSql = `${target}${whereClause} | count`;

    try {
      const [res, countRes] = await Promise.all([runSql(dataSql), runSql(countSql)]);
      const total = Number(unwrapValue(countRes?.rows?.[0]?.[0]) ?? 0);
      state.data.total = Number.isFinite(total) ? total : null;
      state.data.columns = res.columns || [];
      state.data.rows = res.rows || [];
      const from = state.data.rows.length ? state.data.offset + 1 : 0;
      const to = state.data.offset + state.data.rows.length;
      const totalStr = state.data.total !== null ? ` of ${state.data.total}` : "";
      $("data-status").textContent = `Showing ${from}–${to}${totalStr} rows · ${res.elapsed_ms} ms`;
      $("data-page-label").textContent = state.data.total !== null
        ? `Page ${Math.floor(state.data.offset / state.data.limit) + 1} / ${Math.max(1, Math.ceil(state.data.total / state.data.limit))}`
        : `Offset ${state.data.offset}`;
      $("data-prev-btn").disabled = state.data.offset <= 0;
      $("data-next-btn").disabled = state.data.total !== null
        ? state.data.offset + state.data.limit >= state.data.total
        : state.data.rows.length < state.data.limit;

      renderTable(
        $("data-table-wrap"),
        state.data.columns,
        state.data.rows,
        (row, colNames) => {
          const obj = {};
          colNames.forEach((cn, i) => { obj[cn] = unwrapValue(row[i]); });
          return el("div", { className: "cell-actions" },
            el("button", {
              type: "button",
              className: "ghost-btn compact",
              onClick: () => openDocInspector({ collection: col.name, id: obj.id ?? "", document: obj, highlights: {} })
            }, "Inspect"),
            el("button", {
              type: "button",
              className: "ghost-btn compact",
              onClick: () => openRowDialog(col, "edit", obj)
            }, "Edit"),
            el("button", {
              type: "button",
              className: "danger-btn compact",
              onClick: () => openDeleteRowConfirm(col, obj)
            }, "Delete")
          );
        },
        `${col.name} table rows`
      );
    } catch (err) {
      $("data-error").textContent = err.message;
      $("data-error").hidden = false;
      $("data-status").textContent = "Query failed";
    }
  }

  function buildRowWherePredicate(col, obj) {
    const pks = col.fields.filter((f) => f.primary_key);
    const keys = pks.length ? pks : col.fields;
    const clauses = [];
    for (const f of keys) {
      if (Object.prototype.hasOwnProperty.call(obj, f.name) && obj[f.name] !== null && obj[f.name] !== undefined) {
        clauses.push(`${quoteIdent(f.name)} == ${toSpydLiteral(obj[f.name])}`);
      }
    }
    return clauses.join(" and ");
  }

  function parseTypedFieldInput(field, rawValue, isNullChecked) {
    if (isNullChecked) return null;
    const dt = field.data_type || "";
    if (dt === "Bool") return Boolean(rawValue);
    const str = String(rawValue ?? "");
    if (/^(U8|U16|U32|U64|I8|I16|I32|I64)$/.test(dt)) {
      if (!/^-?\d+$/.test(str.trim())) {
        throw new Error(`Field "${field.name}" must be an integer (${dt}).`);
      }
      return Number(str.trim());
    }
    if (/^(F32|F64)$/.test(dt)) {
      const n = Number(str.trim());
      if (!Number.isFinite(n) || str.trim() === "") {
        throw new Error(`Field "${field.name}" must be a finite number (${dt}).`);
      }
      return n;
    }
    if (dt.startsWith("Vector") || dt === "Json") {
      try {
        return JSON.parse(str);
      } catch {
        throw new Error(`Field "${field.name}" must be valid JSON.`);
      }
    }
    return str;
  }

  function openRowDialog(col, mode, existingObj) {
    state.rowEditContext = { col, mode, existingObj: existingObj || {} };
    $("row-dialog-title").textContent =
      mode === "insert" ? `Insert into ${col.name}` : `Edit Row in ${col.name}`;
    $("row-dialog-error").hidden = true;
    const container = $("row-form-fields");
    container.replaceChildren();

    const inputsMap = {};

    col.fields.forEach((f) => {
      const wrap = el("div", { className: "field" });
      const tags = [];
      if (f.primary_key) tags.push("PK");
      if (!f.nullable) tags.push("NOT NULL");
      if (f.auto_increment) tags.push("AUTO INC");
      if (f.encrypted) tags.push("ENCRYPTED");
      const labelText = `${f.name} (${f.data_type}${tags.length ? " · " + tags.join(", ") : ""})`;
      const inputId = `rf-${f.name}`;
      wrap.appendChild(el("label", { for: inputId }, labelText));

      const currentVal = mode === "edit" ? existingObj[f.name] : undefined;
      let ctrl;
      if (f.data_type === "Bool") {
        ctrl = el("input", {
          id: inputId,
          type: "checkbox",
          checked: Boolean(currentVal)
        });
      } else if (f.data_type === "Text" || f.data_type === "Json" || f.data_type.startsWith("Vector")) {
        const textVal =
          currentVal === undefined || currentVal === null
            ? ""
            : typeof currentVal === "string"
              ? currentVal
              : JSON.stringify(currentVal, null, 2);
        ctrl = el("textarea", {
          id: inputId,
          rows: "2",
          autocorrect: "off",
          autocapitalize: "none",
          spellcheck: "false",
          value: textVal
        });
        ctrl.value = textVal;
      } else {
        const strVal =
          currentVal === undefined || currentVal === null
            ? ""
            : typeof currentVal === "object"
              ? JSON.stringify(currentVal)
              : String(currentVal);
        const placeholder =
          mode === "insert" && f.auto_increment
            ? "Leave blank to auto-generate"
            : f.default !== null && f.default !== undefined
              ? `Default: ${f.default}`
              : "";
        ctrl = el("input", {
          id: inputId,
          type: "text",
          autocorrect: "off",
          autocapitalize: "none",
          spellcheck: "false",
          placeholder,
          value: strVal
        });
      }
      ctrl.addEventListener("input", updatePreview);
      ctrl.addEventListener("change", updatePreview);

      let nullBox = null;
      if (f.nullable) {
        nullBox = el("input", {
          type: "checkbox",
          checked: mode === "edit" && (currentVal === null || currentVal === undefined),
          onChange: () => {
            ctrl.disabled = nullBox.checked;
            updatePreview();
          }
        });
        if (nullBox.checked) ctrl.disabled = true;
      }

      wrap.appendChild(ctrl);
      if (nullBox) {
        wrap.appendChild(
          el("label", { className: "checkbox-inline" }, nullBox, el("span", { className: "muted" }, "Set NULL"))
        );
      }
      container.appendChild(wrap);
      inputsMap[f.name] = { field: f, ctrl, nullBox };
    });

    let extrasCtrl = null;
    if (col.schemaless) {
      const extras = {};
      if (mode === "edit" && existingObj) {
        const known = new Set(col.fields.map((f) => f.name));
        for (const [k, v] of Object.entries(existingObj)) {
          if (!known.has(k) && k !== "__doc") extras[k] = v;
        }
      }
      extrasCtrl = el("textarea", {
        id: "rf-schemaless-extras",
        rows: "3",
        autocorrect: "off",
        autocapitalize: "none",
        spellcheck: "false",
        placeholder: '{"category": "engineering"}'
      });
      extrasCtrl.value = Object.keys(extras).length ? JSON.stringify(extras, null, 2) : "";
      extrasCtrl.addEventListener("input", updatePreview);
      container.appendChild(
        el(
          "div",
          { className: "field" },
          el("label", { for: "rf-schemaless-extras" }, "Schemaless extra fields (JSON object)"),
          extrasCtrl
        )
      );
    }

    function compileRowSql() {
      const target = qualifiedTarget(col.schema, col.name);
      const recordParts = [];
      const assignParts = [];

      for (const f of col.fields) {
        const entry = inputsMap[f.name];
        const isNull = entry.nullBox ? entry.nullBox.checked : false;
        const raw = f.data_type === "Bool" ? entry.ctrl.checked : entry.ctrl.value;
        if (mode === "insert" && f.auto_increment && !isNull && String(raw).trim() === "") {
          continue;
        }
        if (mode === "insert" && f.default !== null && f.default !== undefined && !isNull && String(raw).trim() === "") {
          continue;
        }
        const parsed = parseTypedFieldInput(f, raw, isNull);
        const lit = toSpydLiteral(parsed);
        recordParts.push(`${quoteIdent(f.name)}: ${lit}`);
        if (mode === "edit" && (!f.primary_key || JSON.stringify(parsed) !== JSON.stringify(existingObj?.[f.name]))) {
          assignParts.push(`${quoteIdent(f.name)}: ${lit}`);
        }
      }

      if (extrasCtrl && extrasCtrl.value.trim()) {
        let extraObj;
        try {
          extraObj = JSON.parse(extrasCtrl.value);
        } catch {
          throw new Error("Schemaless extra fields must be valid JSON.");
        }
        if (!extraObj || typeof extraObj !== "object" || Array.isArray(extraObj)) {
          throw new Error("Schemaless extra fields must be a JSON object.");
        }
        for (const [ek, ev] of Object.entries(extraObj)) {
          const lit = toSpydLiteral(ev);
          recordParts.push(`${quoteIdent(ek)}: ${lit}`);
          assignParts.push(`${quoteIdent(ek)}: ${lit}`);
        }
      }

      if (mode === "insert") {
        return `${target} | insert [{ ${recordParts.join(", ")} }]`;
      }
      const pred = buildRowWherePredicate(col, existingObj);
      if (!pred) throw new Error("Cannot uniquely identify row without key fields.");
      if (!assignParts.length) return "-- No fields modified";
      return `${target} | where ${pred} | set { ${assignParts.join(", ")} }`;
    }

    function updatePreview() {
      try {
        $("row-spydql-preview").textContent = compileRowSql();
      } catch (e) {
        $("row-spydql-preview").textContent = `-- ${e.message}`;
      }
    }

    state.rowEditContext.compile = compileRowSql;
    updatePreview();
    $("row-dialog").showModal();
  }

  function openDeleteRowConfirm(col, obj) {
    const target = qualifiedTarget(col.schema, col.name);
    const pred = buildRowWherePredicate(col, obj);
    if (!pred) {
      showToast("Cannot build delete predicate for row without key values.");
      return;
    }
    const sql = `${target} | where ${pred} | delete`;
    openConfirmDialog(
      "Delete Row",
      `Delete the selected row from ${col.name}? This operation modifies stored data.`,
      sql,
      async () => {
        await runSql(sql);
        showToast("Row deleted");
        await loadDataRows();
      }
    );
  }

  /* =========================================================
     2. SCHEMA DESIGNER & CREATE TABLE WIZARD
  ========================================================= */

  function renderSchemaView() {
    const cat = state.catalog;
    if (!cat) return;

    const pills = $("schema-pills");
    const schemaNames = ["all", ...(cat.schemas || ["public"])];
    const uniqueSchemas = [...new Set(schemaNames)];
    if (!uniqueSchemas.includes(state.activeSchemaFilter)) {
      state.activeSchemaFilter = "all";
    }
    const existingPills = Array.from(pills.children);
    const pillsMatch =
      existingPills.length === uniqueSchemas.length &&
      existingPills.every((node, idx) => node.tagName === "BUTTON" && node.dataset.schema === uniqueSchemas[idx]);
    if (pillsMatch) {
      existingPills.forEach((btn, idx) => {
        const s = uniqueSchemas[idx];
        btn.setAttribute("aria-pressed", state.activeSchemaFilter === s ? "true" : "false");
      });
    } else {
      const frag = document.createDocumentFragment();
      uniqueSchemas.forEach((s) => {
        frag.appendChild(
          el(
            "button",
            {
              type: "button",
              className: "pill-btn",
              dataset: { schema: s },
              "aria-pressed": state.activeSchemaFilter === s ? "true" : "false",
              onClick: () => {
                if (state.activeSchemaFilter === s) return;
                state.activeSchemaFilter = s;
                renderSchemaView();
              }
            },
            s === "all" ? "All schemas" : s
          )
        );
      });
      pills.replaceChildren(frag);
    }
    $("schema-drop-schema-btn").hidden =
      state.activeSchemaFilter === "all" || state.activeSchemaFilter === "public";

    const filteredCols = (cat.collections || []).filter(
      (c) => state.activeSchemaFilter === "all" || c.schema === state.activeSchemaFilter
    );
    const filteredViews = (cat.views || []).filter(
      (v) => state.activeSchemaFilter === "all" || v.schema === state.activeSchemaFilter
    );
    if (!state.schemaSelected && filteredCols.length) {
      state.schemaSelected = { kind: "collection", schema: filteredCols[0].schema, name: filteredCols[0].name };
    }

    reconcileObjectList($("schema-collection-list"), filteredCols, {
      emptyText: "No collections in scope.",
      getKey: (c) => `${c.schema}\0${c.name}`,
      getLabel: (c) => (c.schema && c.schema !== "public" ? `${c.schema}.${c.name}` : c.name),
      getBadge: (c) => `${c.fields.length}f/${c.indexes.length}i`,
      getBadgeClass: () => "badge-pill mono",
      isSelected: (c) =>
        Boolean(
          state.schemaSelected?.kind === "collection" &&
          state.schemaSelected.schema === c.schema &&
          state.schemaSelected.name === c.name
        ),
      onSelect: (c) => {
        if (
          state.schemaSelected?.kind === "collection" &&
          state.schemaSelected.schema === c.schema &&
          state.schemaSelected.name === c.name
        ) {
          return;
        }
        state.schemaSelected = { kind: "collection", schema: c.schema, name: c.name };
        renderSchemaView();
      }
    });

    reconcileObjectList($("schema-view-list"), filteredViews, {
      emptyText: "No views defined.",
      getKey: (v) => `${v.schema}\0${v.name}`,
      getLabel: (v) => (v.schema && v.schema !== "public" ? `${v.schema}.${v.name}` : v.name),
      getBadge: (v) => (v.materialized ? "MAT" : "VIEW"),
      getBadgeClass: () => "badge-pill",
      isSelected: (v) =>
        Boolean(
          state.schemaSelected?.kind === "view" &&
          state.schemaSelected.schema === v.schema &&
          state.schemaSelected.name === v.name
        ),
      onSelect: (v) => {
        if (
          state.schemaSelected?.kind === "view" &&
          state.schemaSelected.schema === v.schema &&
          state.schemaSelected.name === v.name
        ) {
          return;
        }
        state.schemaSelected = { kind: "view", schema: v.schema, name: v.name };
        renderSchemaView();
      }
    });

    renderSchemaInspector();
  }

  function renderSchemaInspector() {
    const sel = state.schemaSelected;
    $("schema-empty-state").hidden = true;
    $("schema-collection-detail").hidden = true;
    $("schema-view-detail").hidden = true;

    if (!sel) {
      $("schema-empty-state").hidden = false;
      return;
    }

    if (sel.kind === "collection") {
      const col = findCollection(sel.schema, sel.name);
      if (!col) {
        state.schemaSelected = null;
        $("schema-empty-state").hidden = false;
        return;
      }
      $("schema-collection-detail").hidden = false;
      const target = qualifiedTarget(col.schema, col.name);
      $("sc-name").textContent = col.schema !== "public" ? `${col.schema}.${col.name}` : col.name;
      $("sc-subtitle").textContent =
        `${col.fields.length} columns · ${col.indexes.length} indexes · ${col.schemaless ? "Schemaless document enabled" : "Strict schema"}`;

      const colRows = col.fields.map((f) => [
        f.name,
        f.data_type,
        f.nullable ? "Yes" : "No",
        f.primary_key ? "PK" : "-",
        f.auto_increment ? "Yes" : "No",
        f.encrypted ? "Yes" : "No",
        f.layout || "row",
        f.default ?? "-"
      ]);
      renderTable(
        $("sc-cols-table"),
        ["Name", "Type", "Nullable", "Key", "Auto Inc", "Encrypted", "Layout", "Default"],
        colRows,
        (row) => {
          const fname = row[0];
          return el("div", { className: "cell-actions" },
            el("button", {
              type: "button",
              className: "ghost-btn compact",
              onClick: () => openDdlDialog("rename_column", { col, field: fname })
            }, "Rename"),
            el("button", {
              type: "button",
              className: "danger-btn compact",
              onClick: () =>
                openConfirmDialog(
                  "Drop Column",
                  `Drop column "${fname}" from ${col.name}?`,
                  `alter collection ${target} { drop ${quoteIdent(fname)} }`,
                  async () => {
                    await runSql(`alter collection ${target} { drop ${quoteIdent(fname)} }`);
                    showToast(`Dropped column ${fname}`);
                    await refreshAll();
                  }
                )
            }, "Drop")
          );
        },
        "Collection columns"
      );

      const idxRows = col.indexes.map((ix) => [
        ix.name,
        ix.kind,
        (ix.fields || []).join(", "),
        ix.unique ? "Unique" : "Non-unique",
        ix.building ? "Building" : "Ready"
      ]);
      renderTable(
        $("sc-idx-table"),
        ["Name", "Kind", "Fields", "Uniqueness", "State"],
        idxRows,
        (row) => {
          const ixName = row[0];
          return el("div", { className: "cell-actions" },
            el("button", {
              type: "button",
              className: "ghost-btn compact",
              onClick: async () => {
                try {
                  await runSql(`reindex index ${quoteIdent(ixName)} on ${target}`);
                  showToast(`Reindexed ${ixName}`);
                  await refreshAll();
                } catch (e) {
                  showToast(e.message);
                }
              }
            }, "Reindex"),
            el("button", {
              type: "button",
              className: "danger-btn compact",
              onClick: () =>
                openConfirmDialog(
                  "Drop Index",
                  `Drop index "${ixName}" from ${col.name}?`,
                  `drop index ${quoteIdent(ixName)} on ${target}`,
                  async () => {
                    await runSql(`drop index ${quoteIdent(ixName)} on ${target}`);
                    showToast(`Dropped index ${ixName}`);
                    await refreshAll();
                  }
                )
            }, "Drop")
          );
        },
        "Collection indexes"
      );

      $("sc-ddl-pre").textContent = generateCollectionDdl(col);
      const fkRows = (col.foreign_keys || []).map((fk) => [
        fk.name || "-",
        (fk.fields || []).join(", "),
        fk.parent,
        (fk.parent_fields || []).join(", ")
      ]);
      renderTable(
        $("sc-fk-table"),
        ["Constraint", "Fields", "References", "Parent Fields"],
        fkRows,
        null,
        "Foreign key constraints"
      );
    } else if (sel.kind === "view") {
      const v = (state.catalog?.views || []).find((x) => x.schema === sel.schema && x.name === sel.name);
      if (!v) {
        state.schemaSelected = null;
        $("schema-empty-state").hidden = false;
        return;
      }
      $("schema-view-detail").hidden = false;
      $("sv-name").textContent = v.schema !== "public" ? `${v.schema}.${v.name}` : v.name;
      $("sv-subtitle").textContent = v.materialized ? "Materialized View (cached storage)" : "Virtual View";
      $("sv-source-pre").textContent = v.source;
      $("sv-refresh-btn").hidden = !v.materialized;
    }
  }

  function formatFieldDataType(dt) {
    if (dt === "U64") return "u64";
    if (dt === "I64") return "i64";
    if (dt === "U32") return "u32";
    if (dt === "I32") return "i32";
    if (dt === "U16") return "u16";
    if (dt === "I16") return "i16";
    if (dt === "U8") return "u8";
    if (dt === "I8") return "i8";
    if (dt === "F64") return "f64";
    if (dt === "F32") return "f32";
    if (dt === "Bool") return "bool";
    if (dt === "Text") return "text";
    if (dt === "Json") return "json";
    if (dt === "Bytes") return "bytes";
    if (dt === "Uuid") return "uuid";
    if (dt === "Timestamp") return "timestamp";
    if (dt === "Date") return "date";
    if (dt === "Inet") return "inet";
    if (dt === "GeoPoint") return "geo_point";
    const sm = /^String \{ max_len: Some\((\d+)\) \}$/.exec(dt);
    if (sm) return `string(${sm[1]})`;
    if (dt.startsWith("String")) return "string";
    const vm = /^Vector\((\d+)\)$/.exec(dt);
    if (vm) return `vector(${vm[1]})`;
    const dm = /^Decimal \{ precision: (\d+), scale: (\d+) \}$/.exec(dt);
    if (dm) return `decimal(${dm[1]}, ${dm[2]})`;
    return dt.toLowerCase();
  }

  function generateCollectionDdl(col) {
    const items = col.fields.map((f) => {
      let line = `  ${quoteIdent(f.name)}: ${formatFieldDataType(f.data_type)}`;
      if (f.primary_key) line += " primary";
      if (!f.nullable) line += " not_null";
      if (f.auto_increment) line += " auto_increment";
      if (f.encrypted) line += " encrypted";
      if (f.default !== null && f.default !== undefined) line += ` default (${f.default})`;
      return line;
    });
    if (col.schemaless) items.push("  schemaless");
    const colFields = col.fields.filter((f) => f.layout === "column").map((f) => quoteIdent(f.name));
    if (colFields.length) items.push(`  store column for (${colFields.join(", ")})`);
    col.indexes.forEach((ix) => {
      const uq = ix.unique ? "unique " : "";
      items.push(
        `  ${uq}index ${quoteIdent(ix.name)} on (${(ix.fields || []).map(quoteIdent).join(", ")}) using ${ix.kind}`
      );
    });
    return `create collection ${qualifiedTarget(col.schema, col.name)} {\n${items.join(",\n")}\n}`;
  }

  function openCreateTableDialog() {
    $("ct-schema").value = state.activeSchemaFilter !== "all" ? state.activeSchemaFilter : "public";
    $("ct-name").value = "";
    $("ct-schemaless").checked = false;
    $("ct-columnar").checked = false;
    $("ct-idx-name").value = "";
    $("ct-idx-fields").value = "";
    $("ct-idx-kind").value = "btree";
    $("ct-error").hidden = true;

    const list = $("ct-fields-list");
    list.replaceChildren();
    addFieldRow({ name: "id", type: "u64", primary: true, notNull: true, autoInc: true, encrypted: false });
    addFieldRow({ name: "name", type: "text", primary: false, notNull: true, autoInc: false, encrypted: false });
    updateCtPreview();
    $("create-table-dialog").showModal();
  }

  function addFieldRow(initial = {}) {
    const typeSel = el("select", { "aria-label": "Field type" },
      FIELD_TYPES.map((t) => el("option", { value: t, selected: t === (initial.type || "text") }, t))
    );
    const nameInput = el("input", {
      type: "text",
      placeholder: "field_name",
      value: initial.name || "",
      autocorrect: "off",
      autocapitalize: "none",
      spellcheck: "false"
    });
    const pkBox = el("input", { type: "checkbox", checked: Boolean(initial.primary) });
    const nnBox = el("input", { type: "checkbox", checked: Boolean(initial.notNull) });
    const aiBox = el("input", { type: "checkbox", checked: Boolean(initial.autoInc) });
    const encBox = el("input", { type: "checkbox", checked: Boolean(initial.encrypted) });

    const row = el(
      "div",
      { className: "builder-row" },
      nameInput,
      typeSel,
      el("label", { className: "checkbox-inline" }, pkBox, "PK"),
      el("label", { className: "checkbox-inline" }, nnBox, "NN"),
      el("label", { className: "checkbox-inline" }, aiBox, "Auto"),
      el("label", { className: "checkbox-inline" }, encBox, "Enc"),
      el("button", {
        type: "button",
        className: "ghost-btn compact",
        onClick: () => {
          row.remove();
          updateCtPreview();
        }
      }, "Remove")
    );
    [nameInput, typeSel, pkBox, nnBox, aiBox, encBox].forEach((c) => {
      c.addEventListener("input", updateCtPreview);
      c.addEventListener("change", updateCtPreview);
    });
    $("ct-fields-list").appendChild(row);
  }

  function compileCtDdl() {
    const schema = $("ct-schema").value.trim() || "public";
    const name = $("ct-name").value.trim();
    if (!name) throw new Error("Collection name is required.");
    const rows = Array.from($("ct-fields-list").querySelectorAll(".builder-row"));
    const items = [];
    const fieldNames = [];
    rows.forEach((r) => {
      const inputs = r.querySelectorAll("input, select");
      const fname = inputs[0].value.trim();
      if (!fname) return;
      const ftype = inputs[1].value;
      const pk = inputs[2].checked;
      const nn = inputs[3].checked;
      const ai = inputs[4].checked;
      const enc = inputs[5].checked;
      fieldNames.push(quoteIdent(fname));
      let line = `  ${quoteIdent(fname)}: ${ftype}`;
      if (pk) line += " primary";
      if (nn) line += " not_null";
      if (ai) line += " auto_increment";
      if (enc) line += " encrypted";
      items.push(line);
    });
    if (!items.length) throw new Error("Add at least one named field.");
    if ($("ct-schemaless").checked) items.push("  schemaless");
    if ($("ct-columnar").checked) items.push(`  store column for (${fieldNames.join(", ")})`);
    const idxName = $("ct-idx-name").value.trim();
    const idxFields = $("ct-idx-fields").value.trim();
    if (idxName && idxFields) {
      const cols = idxFields.split(",").map((s) => quoteIdent(s.trim())).filter((s) => s !== "``");
      if (cols.length) {
        items.push(`  index ${quoteIdent(idxName)} on (${cols.join(", ")}) using ${$("ct-idx-kind").value}`);
      }
    }
    return `create collection ${qualifiedTarget(schema, name)} {\n${items.join(",\n")}\n}`;
  }

  function updateCtPreview() {
    try {
      $("ct-ddl-preview").textContent = compileCtDdl();
    } catch (e) {
      $("ct-ddl-preview").textContent = `-- ${e.message}`;
    }
  }

  /* =========================================================
     3. REUSABLE DDL / SECURITY / IMPORT BUILDER DIALOG
  ========================================================= */

  function openDdlDialog(kind, extra = {}) {
    $("ddl-error").hidden = true;
    const wrap = $("ddl-fields-wrap");
    wrap.replaceChildren();
    let compile = () => "";

    const refreshPreview = () => {
      try {
        $("ddl-preview").textContent = compile();
      } catch (e) {
        $("ddl-preview").textContent = `-- ${e.message}`;
      }
    };

    const makeInput = (id, label, placeholder = "", defaultValue = "") => {
      const inp = el("input", {
        id,
        type: "text",
        placeholder,
        value: defaultValue,
        autocorrect: "off",
        autocapitalize: "none",
        spellcheck: "false"
      });
      inp.addEventListener("input", refreshPreview);
      wrap.appendChild(el("div", { className: "field" }, el("label", { for: id }, label), inp));
      return inp;
    };

    if (kind === "new_schema") {
      $("ddl-dialog-title").textContent = "Create Schema";
      const sInp = makeInput("ddl-schema-name", "Schema name", "e.g. analytics");
      compile = () => {
        if (!sInp.value.trim()) throw new Error("Schema name is required.");
        return `create schema if not exists ${quoteIdent(sInp.value.trim())}`;
      };
    } else if (kind === "add_column") {
      const col = extra.col;
      $("ddl-dialog-title").textContent = `Add Column to ${col.name}`;
      const fInp = makeInput("ddl-col-name", "Field name", "e.g. category");
      const tSel = el("select", { id: "ddl-col-type" },
        FIELD_TYPES.map((t) => el("option", { value: t, selected: t === "text" }, t))
      );
      tSel.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "field" }, el("label", { for: "ddl-col-type" }, "Type"), tSel));
      const nnBox = el("input", { id: "ddl-col-nn", type: "checkbox" });
      nnBox.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "checkbox-row" }, nnBox, el("label", { for: "ddl-col-nn" }, "NOT NULL")));
      const defInp = makeInput("ddl-col-def", "Default expression (optional)", 'e.g. "general" or 0');
      compile = () => {
        if (!fInp.value.trim()) throw new Error("Column name is required.");
        let spec = `${quoteIdent(fInp.value.trim())}: ${tSel.value}`;
        if (nnBox.checked) spec += " not_null";
        if (defInp.value.trim()) spec += ` default ${defInp.value.trim()}`;
        return `alter collection ${qualifiedTarget(col.schema, col.name)} { add ${spec} }`;
      };
    } else if (kind === "rename_column") {
      const col = extra.col;
      $("ddl-dialog-title").textContent = `Rename Column "${extra.field}"`;
      const newInp = makeInput("ddl-rename-to", "New field name", "new_name", extra.field);
      compile = () => {
        if (!newInp.value.trim()) throw new Error("New name is required.");
        return `alter collection ${qualifiedTarget(col.schema, col.name)} { rename ${quoteIdent(extra.field)} to ${quoteIdent(newInp.value.trim())} }`;
      };
    } else if (kind === "create_index") {
      const col = extra.col;
      $("ddl-dialog-title").textContent = `Create Index on ${col.name}`;
      const ixName = makeInput("ddl-ix-name", "Index name", "e.g. idx_field");
      const ixFields = makeInput("ddl-ix-fields", "Fields (comma-separated, optional desc)", col.fields[0]?.name || "id");
      const kSel = el("select", { id: "ddl-ix-kind" },
        ["btree", "hash", "fulltext", "hnsw", "rtree", "blind"].map((k) => el("option", { value: k }, k))
      );
      kSel.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "field" }, el("label", { for: "ddl-ix-kind" }, "Index kind"), kSel));
      const uqBox = el("input", { id: "ddl-ix-uq", type: "checkbox" });
      uqBox.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "checkbox-row" }, uqBox, el("label", { for: "ddl-ix-uq" }, "Unique index")));
      compile = () => {
        if (!ixName.value.trim()) throw new Error("Index name is required.");
        if (!ixFields.value.trim()) throw new Error("Specify at least one field.");
        const uq = uqBox.checked ? "unique " : "";
        return `create ${uq}index ${quoteIdent(ixName.value.trim())} on ${qualifiedTarget(col.schema, col.name)} (${ixFields.value.trim()}) using ${kSel.value}`;
      };
    } else if (kind === "create_view") {
      $("ddl-dialog-title").textContent = "Create View / Materialized View";
      const vName = makeInput("ddl-view-name", "View name", "e.g. active_orders");
      const matBox = el("input", { id: "ddl-view-mat", type: "checkbox" });
      matBox.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "checkbox-row" }, matBox, el("label", { for: "ddl-view-mat" }, "Materialized view")));
      const qInp = el("textarea", { id: "ddl-view-sql", rows: "3", autocorrect: "off", autocapitalize: "none", spellcheck: "false" });
      qInp.value = state.catalog?.collections?.[0]
        ? `${qualifiedTarget(state.catalog.collections[0].schema, state.catalog.collections[0].name)} | take 50`
        : "orders | take 50";
      qInp.addEventListener("input", refreshPreview);
      wrap.appendChild(el("div", { className: "field" }, el("label", { for: "ddl-view-sql" }, "SpydQL Pipeline"), qInp));
      compile = () => {
        if (!vName.value.trim() || !qInp.value.trim()) throw new Error("View name and pipeline query are required.");
        const mat = matBox.checked ? "materialized " : "";
        return `create ${mat}view ${quoteIdent(vName.value.trim())} as ${qInp.value.trim()}`;
      };
    } else if (kind === "bulk_import") {
      const col = extra.col;
      $("ddl-dialog-title").textContent = `Bulk JSON Import into ${col.name}`;
      const jsonArea = el("textarea", {
        id: "ddl-bulk-json",
        rows: "8",
        autocorrect: "off",
        autocapitalize: "none",
        spellcheck: "false",
        placeholder: '[\n  { "name": "Item A" },\n  { "name": "Item B" }\n]'
      });
      jsonArea.addEventListener("input", refreshPreview);
      wrap.appendChild(el("div", { className: "field" }, el("label", { for: "ddl-bulk-json" }, "JSON Array of Records"), jsonArea));
      compile = () => {
        let arr;
        try { arr = JSON.parse(jsonArea.value); } catch { throw new Error("Enter a valid JSON array."); }
        if (!Array.isArray(arr) || !arr.length) throw new Error("JSON must be a non-empty array of objects.");
        const rows = arr.map((obj) => {
          if (!obj || typeof obj !== "object" || Array.isArray(obj)) throw new Error("Every element must be a JSON object.");
          const pairs = Object.entries(obj).map(([k, v]) => `${quoteIdent(k)}: ${toSpydLiteral(v)}`);
          return `{ ${pairs.join(", ")} }`;
        });
        return `${qualifiedTarget(col.schema, col.name)} | insert [\n  ${rows.join(",\n  ")}\n]`;
      };
    } else if (kind === "create_role") {
      $("ddl-dialog-title").textContent = "Create RBAC Role";
      const rName = makeInput("ddl-role-name", "Role name", "e.g. analyst_reader");
      const actSel = el("select", { id: "ddl-role-act" }, [el("option", { value: "grant" }, "grant"), el("option", { value: "deny" }, "deny")]);
      const privInp = makeInput("ddl-role-priv", "Privileges (comma-separated: select, insert, update, delete, read, write, manage, all)", "select, insert", "select");
      const kindSel = el("select", { id: "ddl-role-kind" }, ["collection", "collections", "database", "all"].map((k) => el("option", { value: k }, k)));
      const objInp = makeInput("ddl-role-objs", "Target objects (* or collection names)", "* or orders, articles", "*");
      [actSel, kindSel].forEach((s) => s.addEventListener("change", refreshPreview));
      wrap.appendChild(el("div", { className: "grid-2" },
        el("div", { className: "field" }, el("label", { for: "ddl-role-act" }, "Action"), actSel),
        el("div", { className: "field" }, el("label", { for: "ddl-role-kind" }, "Object kind"), kindSel)
      ));
      compile = () => {
        if (!rName.value.trim() || !privInp.value.trim() || !objInp.value.trim()) {
          throw new Error("Role name, privileges, and targets are required.");
        }
        return `create role ${quoteIdent(rName.value.trim())} {\n  ${actSel.value} ${privInp.value.trim()} on ${kindSel.value}(${objInp.value.trim()})\n}`;
      };
    } else if (kind === "create_collection_policy") {
      $("ddl-dialog-title").textContent = "Create Collection RLS Policy";
      const pName = makeInput("ddl-pol-name", "Policy name", "e.g. tenant_isolation");
      const pCol = makeInput("ddl-pol-col", "Collection name", "e.g. orders", state.catalog?.collections?.[0]?.name || "");
      const pFilter = makeInput("ddl-pol-filter", "filter: expression (optional)", "session.user_id == row.tenant");
      const pDeny = makeInput("ddl-pol-deny", "deny where expression (optional)", 'status == "restricted"');
      const pMaskField = makeInput("ddl-pol-maskf", "mask field name (optional)", "email");
      const pMaskExpr = makeInput("ddl-pol-maske", "mask expression (when masking field)", '"***"');
      compile = () => {
        if (!pName.value.trim() || !pCol.value.trim()) throw new Error("Policy name and collection are required.");
        const lines = [];
        if (pFilter.value.trim()) lines.push(`  filter: ${pFilter.value.trim()}`);
        if (pDeny.value.trim()) lines.push(`  deny where ${pDeny.value.trim()}`);
        if (pMaskField.value.trim() && pMaskExpr.value.trim()) {
          lines.push(`  mask ${quoteIdent(pMaskField.value.trim())}: ${pMaskExpr.value.trim()}`);
        }
        if (!lines.length) throw new Error("Provide at least one filter, deny where, or mask rule.");
        return `policy ${quoteIdent(pName.value.trim())} on ${pCol.value.trim()} {\n${lines.join("\n")}\n}`;
      };
    } else if (kind === "create_global_rule") {
      $("ddl-dialog-title").textContent = "Create Global Rule Policy";
      const nameInp = makeInput("ddl-gp-name", "Policy name", "e.g. block_cross_tenant");
      const condInp = makeInput("ddl-gp-cond", "when <condition>", "session.user_id != row.tenant");
      const actSel = el("select", { id: "ddl-gp-act" }, [el("option", { value: "deny" }, "deny"), el("option", { value: "audit" }, "audit")]);
      actSel.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "field" }, el("label", { for: "ddl-gp-act" }, "then action"), actSel));
      const logBox = el("input", { id: "ddl-gp-log", type: "checkbox" });
      logBox.addEventListener("change", refreshPreview);
      wrap.appendChild(el("div", { className: "checkbox-row" }, logBox, el("label", { for: "ddl-gp-log" }, "Write audit log (log: true)")));
      compile = () => {
        if (!nameInp.value.trim() || !condInp.value.trim()) throw new Error("Policy name and condition are required.");
        const logLine = logBox.checked ? "\n  log: true" : "";
        return `create policy ${quoteIdent(nameInp.value.trim())} {\n  when ${condInp.value.trim()} then ${actSel.value}${logLine}\n}`;
      };
    } else if (kind === "create_audit") {
      $("ddl-dialog-title").textContent = "Create Audit Policy";
      const colInp = makeInput("ddl-au-col", "Collection name", "e.g. orders", state.catalog?.collections?.[0]?.name || "");
      const trackInp = makeInput("ddl-au-track", "Track actions (comma-separated)", "select, insert, update, delete", "insert, update, delete");
      compile = () => {
        if (!colInp.value.trim() || !trackInp.value.trim()) throw new Error("Collection and tracked actions required.");
        return `audit on ${quoteIdent(colInp.value.trim())} {\n  track: ${trackInp.value.trim()}\n}`;
      };
    }

    state.ddlContext = { compile, kind };
    refreshPreview();
    $("ddl-dialog").showModal();
  }

  function openConfirmDialog(title, message, sql, onConfirm) {
    $("confirm-title").textContent = title;
    $("confirm-message").textContent = message;
    $("confirm-sql").textContent = sql;
    $("confirm-error").hidden = true;
    state.confirmAction = onConfirm;
    $("confirm-dialog").showModal();
  }

  /* =========================================================
     4. SEARCH WORKBENCH
  ========================================================= */

  function parseBoosts(str) {
    const out = {};
    for (const part of String(str || "").split(",")) {
      const [k, v] = part.split(":").map((s) => s.trim());
      if (k && v && Number.isFinite(Number(v)) && Number(v) > 0) {
        out[k] = Number(v);
      }
    }
    return out;
  }

  async function executeSearch() {
    const q = $("search-input").value.trim();
    state.search.query = q;
    $("search-clear-btn").hidden = !q;
    $("search-input").parentElement.classList.toggle("has-clear", Boolean(q));
    $("search-error").hidden = true;
    if (!q) {
      $("search-hits").replaceChildren();
      $("search-facets").replaceChildren();
      $("search-status").textContent = "Enter a search term above";
      return;
    }

    const take = Math.max(1, Math.min(1000, Number($("search-take").value) || 25));
    const skip = Math.max(0, Number($("search-skip").value) || 0);
    const minMatchVal = $("search-min-match").value.trim();
    const body = {
      query: q,
      boost: parseBoosts($("search-boost-input").value),
      take,
      skip
    };
    if (minMatchVal) body.min_match = Number(minMatchVal);
    if (state.search.selectedCollections.length) {
      body.collections = state.search.selectedCollections;
    }
    if (state.search.searchAbort) {
      state.search.searchAbort.abort();
    }
    const ac = new AbortController();
    state.search.searchAbort = ac;

    try {
      const [filteredRes, allRes] = await Promise.all([
        api("/v1/search", { method: "POST", body, signal: ac.signal }),
        state.search.selectedCollections.length
          ? api("/v1/search", { method: "POST", body: { ...body, collections: [] }, signal: ac.signal })
          : Promise.resolve(null)
      ]);
      const facetsSource = allRes ? allRes.facets : filteredRes.facets;
      state.search.allFacets = facetsSource || {};
      state.search.hits = filteredRes.hits || [];
      const totalHits = Object.values(state.search.allFacets).reduce((a, b) => a + b, 0);
      $("search-status").textContent = `${filteredRes.total} ${filteredRes.total === 1 ? "result" : "results"} · ${filteredRes.took_ms} ms`;
      renderSearchFacets(totalHits);
      renderSearchHits();
    } catch (err) {
      if (err?.name === "AbortError" || ac.signal.aborted) return;
      $("search-error").textContent = err.message;
      $("search-error").hidden = false;
    }
  }

  async function fetchSuggestions() {
    const prefix = $("search-input").value.trim();
    const list = $("suggest-list");
    if (prefix.length < 2) {
      if (state.search.suggestAbort) {
        state.search.suggestAbort.abort();
        state.search.suggestAbort = null;
      }
      list.hidden = true;
      $("search-input").setAttribute("aria-expanded", "false");
      return;
    }
    if (state.search.suggestAbort) {
      state.search.suggestAbort.abort();
    }
    const ac = new AbortController();
    state.search.suggestAbort = ac;
    try {
      const res = await api("/v1/suggest", {
        method: "POST",
        body: { prefix, take: 8, collections: state.search.selectedCollections },
        signal: ac.signal
      });
      state.search.suggestItems = res.suggestions || [];
      state.search.suggestIndex = -1;
      list.replaceChildren();
      if (!state.search.suggestItems.length) {
        list.hidden = true;
        $("search-input").setAttribute("aria-expanded", "false");
        return;
      }
      state.search.suggestItems.forEach((s, idx) => {
        const li = el(
          "li",
          {
            className: "suggest-item",
            role: "option",
            "aria-selected": "false",
            onMouseDown: (e) => {
              e.preventDefault();
              applySuggestion(idx);
            }
          },
          el("strong", null, s.term),
          el("span", { className: "muted mono" }, `${s.collection} · ${s.documents} docs`)
        );
        list.appendChild(li);
      });
      list.hidden = false;
      $("search-input").setAttribute("aria-expanded", "true");
    } catch (err) {
      if (err?.name === "AbortError" || ac.signal.aborted) return;
      list.hidden = true;
    }
  }

  function applySuggestion(idx) {
    const item = state.search.suggestItems[idx];
    if (!item) return;
    $("search-input").value = item.term;
    $("suggest-list").hidden = true;
    $("search-input").setAttribute("aria-expanded", "false");
    executeSearch();
  }

  function renderSearchFacets(totalAll) {
    const wrap = $("search-facets");
    const entries = Object.entries(state.search.allFacets || {});
    if (!entries.length && !state.search.selectedCollections.length) {
      wrap.replaceChildren();
      return;
    }
    const items = [
      {
        key: "__all__",
        label: `All (${totalAll})`,
        pressed: state.search.selectedCollections.length === 0
      },
      ...entries.map(([coll, count]) => ({
        key: coll,
        label: `${coll} (${count})`,
        pressed: state.search.selectedCollections.includes(coll)
      }))
    ];
    const existing = Array.from(wrap.children);
    const matches =
      existing.length === items.length &&
      existing.every((node, i) => node.tagName === "BUTTON" && node.dataset.facetKey === items[i].key);
    if (matches) {
      existing.forEach((btn, i) => {
        if (btn.textContent !== items[i].label) btn.textContent = items[i].label;
        btn.setAttribute("aria-pressed", items[i].pressed ? "true" : "false");
      });
      return;
    }
    const frag = document.createDocumentFragment();
    items.forEach((item) => {
      const key = item.key;
      frag.appendChild(
        el(
          "button",
          {
            type: "button",
            className: "pill-btn",
            dataset: { facetKey: key },
            "aria-pressed": item.pressed ? "true" : "false",
            onClick: () => {
              if (key === "__all__") {
                if (state.search.selectedCollections.length === 0) return;
                state.search.selectedCollections = [];
              } else {
                const isActive = state.search.selectedCollections.includes(key);
                state.search.selectedCollections = isActive ? [] : [key];
              }
              Array.from(wrap.children).forEach((btn) => {
                const fk = btn.dataset.facetKey;
                const pressed =
                  fk === "__all__"
                    ? state.search.selectedCollections.length === 0
                    : state.search.selectedCollections.includes(fk);
                btn.setAttribute("aria-pressed", pressed ? "true" : "false");
              });
              executeSearch();
            }
          },
          item.label
        )
      );
    });
    wrap.replaceChildren(frag);
  }

  function renderSearchHits() {
    const wrap = $("search-hits");
    wrap.replaceChildren();
    if (!state.search.hits.length) {
      wrap.appendChild(el("div", { className: "empty-card" }, "No matching documents."));
      return;
    }
    state.search.hits.forEach((hit) => {
      const doc = hit.document || {};
      const titleText =
        hit.highlights?.title ||
        doc.title ||
        doc.name ||
        `${hit.collection} #${hit.id}`;
      const bodyText =
        hit.highlights?.body ||
        hit.highlights?.[hit.field] ||
        hit.snippet ||
        "";

      const titleEl = el("h3", { className: "hit-title" });
      appendHighlightedText(titleEl, titleText);
      const bodyEl = el("p", { className: "hit-body" });
      appendHighlightedText(bodyEl, bodyText);

      const card = el(
        "article",
        {
          className: "hit-card",
          tabindex: "0",
          onClick: () => openDocInspector(hit),
          onKeyDown: (e) => {
            if (e.key === "Enter" || e.key === " ") {
              e.preventDefault();
              openDocInspector(hit);
            }
          }
        },
        el(
          "div",
          { className: "hit-meta" },
          el("span", { className: "badge-pill" }, hit.collection),
          hit.id !== "" ? el("span", { className: "mono" }, `#${hit.id}`) : null,
          typeof hit.score === "number" ? el("span", { className: "mono" }, `score ${hit.score.toFixed(3)}`) : null
        ),
        titleEl,
        bodyEl
      );
      wrap.appendChild(card);
    });
  }

  function openDocInspector(hit) {
    state.search.inspectHit = hit;
    $("doc-dialog-meta").textContent = hit.id !== "" ? `${hit.collection} · #${hit.id}` : hit.collection;
    const doc = hit.document || {};
    $("doc-dialog-title").textContent = String(doc.title || doc.name || "Document");
    const fieldsWrap = $("doc-dialog-fields");
    fieldsWrap.replaceChildren();

    Object.entries(doc).forEach(([k, v]) => {
      const row = el("div", { className: "doc-field-row" });
      row.appendChild(el("div", { className: "doc-field-label" }, k));
      const valDiv = el("div");
      if (hit.highlights && hit.highlights[k]) {
        appendHighlightedText(valDiv, hit.highlights[k]);
      } else {
        valDiv.textContent = typeof v === "string" ? v : JSON.stringify(v);
      }
      row.appendChild(valDiv);
      fieldsWrap.appendChild(row);
    });
    $("doc-dialog-json").textContent = JSON.stringify(doc, null, 2);
    $("doc-dialog").showModal();
  }

  /* =========================================================
     5. QUERY CONSOLE (MULTI-TAB DEV TOOLS)
  ========================================================= */

  function activeQueryTab() {
    return state.query.tabs.find((t) => t.id === state.query.activeTabId) || state.query.tabs[0];
  }

  function renderQueryConsole() {
    const tab = activeQueryTab();
    const strip = $("query-tabs");
    const showClose = state.query.tabs.length > 1;
    const existingChips = Array.from(strip.children);
    const chipsMatch =
      existingChips.length === state.query.tabs.length &&
      existingChips.every((chip, idx) => {
        const t = state.query.tabs[idx];
        const hasClose = Boolean(chip.querySelector(".query-tab-close"));
        return chip.dataset.tabId === String(t.id) && hasClose === showClose;
      });
    if (chipsMatch) {
      existingChips.forEach((chip, idx) => {
        const t = state.query.tabs[idx];
        const isActive = t.id === tab.id;
        chip.dataset.active = String(isActive);
        const tabBtn = chip.querySelector('[role="tab"]');
        if (tabBtn) {
          tabBtn.setAttribute("aria-selected", String(isActive));
          if (tabBtn.textContent !== t.title) tabBtn.textContent = t.title;
        }
      });
    } else {
      const frag = document.createDocumentFragment();
      state.query.tabs.forEach((t) => {
        const chip = el(
          "div",
          { className: "query-tab-chip", dataset: { tabId: String(t.id), active: String(t.id === tab.id) } },
          el(
            "button",
            {
              type: "button",
              role: "tab",
              "aria-selected": String(t.id === tab.id),
              className: "text-link",
              onClick: () => {
                if (state.query.activeTabId === t.id) return;
                state.query.activeTabId = t.id;
                renderQueryConsole();
              }
            },
            t.title
          ),
          showClose
            ? el("button", {
                type: "button",
                className: "query-tab-close",
                "aria-label": `Close ${t.title}`,
                onClick: () => {
                  state.query.tabs = state.query.tabs.filter((x) => x.id !== t.id);
                  if (state.query.activeTabId === t.id) {
                    state.query.activeTabId = state.query.tabs[0].id;
                  }
                  renderQueryConsole();
                }
              }, "×")
            : null
        );
        frag.appendChild(chip);
      });
      strip.replaceChildren(frag);
    }

    const activeChip = strip.querySelector('.query-tab-chip[data-active="true"]');
    if (activeChip && strip.scrollWidth > strip.clientWidth) {
      activeChip.scrollIntoView({ inline: "nearest", block: "nearest" });
    }
    refreshScrollFadeObserver(strip);

    $("query-sql").value = tab.sql;
    $("query-cancel-btn").hidden = !tab.running;
    $("query-run-btn").disabled = tab.running;
    renderQueryParams(tab);
    renderQueryOutput(tab);
  }

  function renderQueryParams(tab) {
    const list = $("query-params-list");
    list.replaceChildren();
    if (!tab.params.length) {
      list.appendChild(el("span", { className: "muted" }, "No parameters defined."));
      return;
    }
    tab.params.forEach((p, idx) => {
      const inp = el("input", {
        type: "text",
        value: p,
        autocorrect: "off",
        autocapitalize: "none",
        spellcheck: "false",
        onInput: (e) => { tab.params[idx] = e.target.value; }
      });
      list.appendChild(
        el("div", { className: "param-row" },
          el("span", null, `$${idx + 1}`),
          inp,
          el("button", {
            type: "button",
            className: "ghost-btn compact",
            onClick: () => {
              tab.params.splice(idx, 1);
              renderQueryParams(tab);
            }
          }, "Remove")
        )
      );
    });
  }

  function renderQueryOutput(tab) {
    const qErr = $("query-error");
    qErr.hidden = !tab.error;
    qErr.textContent = tab.error || "";

    const views = ["table", "json", "history"];
    views.forEach((v) => {
      $(`qview-tab-${v}`).setAttribute("aria-selected", String(tab.outTab === v));
      $(`query-out-${v}`).hidden = tab.outTab !== v;
    });

    const res = tab.result;
    if (tab.running) {
      $("query-status").textContent = `Running (query_id ${tab.runningQueryId})…`;
    } else if (res) {
      const rowCount = res.rows ? res.rows.length : 0;
      const msgPart = res.message ? ` · ${res.message}` : "";
      $("query-status").textContent = `${rowCount} rows · ${res.affected} affected · ${res.elapsed_ms} ms${msgPart}`;
      renderTable($("query-table-wrap"), res.columns, res.rows, null, "Query execution results");
      $("query-json-pre").textContent = JSON.stringify(res, null, 2);
    } else if (!tab.error) {
      $("query-status").textContent = "Ready";
      $("query-table-wrap").replaceChildren(
        el("div", { className: "empty-card" }, "Run a SpydQL statement to inspect tabular or JSON output.")
      );
      $("query-json-pre").textContent = "";
    }

    const hList = $("query-history-list");
    hList.replaceChildren();
    if (!state.query.history.length) {
      hList.appendChild(el("div", { className: "empty-card" }, "Executed queries appear here."));
    } else {
      state.query.history.forEach((h) => {
        hList.appendChild(
          el("button", {
            type: "button",
            className: "history-item",
            onClick: () => {
              tab.sql = h.sql;
              tab.outTab = "table";
              renderQueryConsole();
            }
          },
          el("span", { className: "mono" }, h.sql.replace(/\s+/g, " ").slice(0, 100)),
          el("span", { className: "muted mono" }, `${h.elapsed_ms} ms`))
        );
      });
    }
  }

  async function executeQueryTab(mode = "run") {
    const tab = activeQueryTab();
    let sql = $("query-sql").value.trim();
    tab.sql = $("query-sql").value;
    if (!sql) {
      tab.error = "Enter a SpydQL statement first.";
      renderQueryOutput(tab);
      return;
    }
    if (mode === "explain" && !/^explain\b/i.test(sql)) {
      sql = `explain ${sql}`;
    } else if (mode === "analyze" && !/^explain\b/i.test(sql)) {
      sql = `explain analyze ${sql}`;
    }

    let parsedParams = [];
    try {
      parsedParams = tab.params.map((raw, i) => {
        try { return JSON.parse(raw); } catch {
          throw new Error(`Parameter $${i + 1} is not valid JSON.`);
        }
      });
    } catch (e) {
      tab.error = e.message;
      renderQueryOutput(tab);
      return;
    }

    const qid = allocQueryId();
    tab.running = true;
    tab.runningQueryId = qid;
    tab.error = "";
    renderQueryConsole();

    try {
      const res = await runSql(sql, parsedParams, qid);
      tab.result = res;
      state.query.history.unshift({ sql, elapsed_ms: res.elapsed_ms });
      state.query.history = state.query.history.slice(0, 20);
      if (/^(create|drop|alter|truncate|policy|audit|refresh|maintain)\b/i.test(sql)) {
        refreshAll();
      }
    } catch (e) {
      tab.error = e.message;
    } finally {
      tab.running = false;
      tab.runningQueryId = null;
      renderQueryConsole();
    }
  }

  function initSnippets() {
    const list = $("snippets-list");
    list.replaceChildren();
    SNIPPETS.forEach((s) => {
      list.appendChild(
        el("button", {
          type: "button",
          className: "snippet-btn",
          onClick: () => {
            const tab = activeQueryTab();
            tab.sql = s.sql;
            hidePopoverSafe("snippets-popover");
            renderQueryConsole();
          }
        }, el("strong", null, s.title), el("span", { className: "muted" }, s.desc))
      );
    });
  }

  /* =========================================================
     6. SECURITY & MONITORING
  ========================================================= */

  function renderSecurityView() {
    const cat = state.catalog;
    const sess = state.session;
    if (!cat || !sess) return;
    const notice = $("sec-notice");
    const isAdmin = Boolean(sess.can_manage);
    notice.hidden = isAdmin;
    if (!isAdmin) {
      notice.textContent = `Signed in as "${sess.user}". Roles and policies catalog inspection requires the "manage" privilege on database security.`;
    }
    ["sec-create-role-btn", "sec-create-policy-btn", "sec-create-rule-btn", "sec-audit-btn"].forEach((id) => {
      $(id).disabled = !isAdmin;
    });

    const rolesWrap = $("sec-roles-wrap");
    rolesWrap.replaceChildren();
    if (!cat.roles || !cat.roles.length) {
      rolesWrap.appendChild(el("div", { className: "empty-card" }, isAdmin ? "No custom roles created yet." : "Restricted to admin role."));
    } else {
      cat.roles.forEach((role) => {
        const ruleLines = (role.rules || []).map((r) =>
          el("div", { className: "mono" }, `${r.grant ? "GRANT" : "DENY"} ${r.privileges.join(", ")} ON ${r.object_kind}(${r.objects.join(", ")})`)
        );
        rolesWrap.appendChild(
          el("div", { className: "panel-card" },
            el("h3", null, role.name),
            ...ruleLines
          )
        );
      });
    }

    const polRows = (cat.policies || []).map((p) => [
      p.name,
      p.schema !== "public" ? `${p.schema}.${p.collection}` : p.collection,
      p.filter || "-",
      p.deny || "-",
      (p.masks || []).map((m) => `${m.field}: ${m.expression}`).join("; ") || "-"
    ]);
    renderTable($("sec-policies-wrap"), ["Name", "Collection", "Filter", "Deny Where", "Masks"], polRows, null, "Collection RLS policies");

    const ruleRows = (cat.rule_policies || []).map((rp) => [
      rp.name,
      (rp.rules || []).map((r) => `when ${r.condition} then ${r.action}`).join("; "),
      rp.log || "-"
    ]);
    renderTable($("sec-rules-wrap"), ["Name", "Rules", "Audit Log Expr"], ruleRows, null, "Global rule policies");
  }

  async function loadSecurityStats() {
    const wrap = $("sec-stats-table");
    if (!wrap) return;
    try {
      const res = await runSql("system | stats security");
      renderTable(wrap, res.columns, res.rows, null, "Security telemetry");
    } catch (err) {
      wrap.replaceChildren(el("div", { className: "alert-box" }, err.message));
    }
  }

  async function refreshOpsView() {
    $("ops-error").hidden = true;
    const isAdmin = Boolean(state.session?.can_manage);

    if (isAdmin) {
      try {
        const s = await api("/v1/stats");
        renderStatsCards(s);
      } catch (e) {
        $("ops-kpi-grid").replaceChildren();
        $("ops-latency-card").hidden = true;
        $("ops-error").textContent = e.message;
        $("ops-error").hidden = false;
      }
    } else {
      $("ops-kpi-grid").replaceChildren(
        el("div", { className: "notice-banner" }, "HTTP server counters (/v1/stats) require admin privileges.")
      );
      $("ops-latency-card").hidden = true;
    }

    const active = state.ops.activeTab;
    const isCluster = active === "cluster";
    $("ops-telemetry-wrap").hidden = isCluster;
    $("ops-cluster-wrap").hidden = !isCluster;
    if (isCluster) {
      await loadClusterOps();
      return;
    }

    const maintBtn = $("ops-maintain-btn");
    if (maintBtn) maintBtn.hidden = active !== "all";
    const targetSql =
      active === "queries"
        ? "system | queries active"
        : active === "access"
          ? "system | stats access"
          : active === "streams"
            ? "system | stats change_streams"
            : "system | stats all";
    try {
      const res = await runSql(targetSql);
      renderTable($("ops-telemetry-table"), res.columns, res.rows, null, "Engine telemetry");
    } catch (e) {
      $("ops-telemetry-table").replaceChildren(el("div", { className: "alert-box" }, e.message));
    }
  }

  function renderStatsCards(s) {
    const avgMs = s.query_latency_count
      ? (s.query_latency_sum_micros / s.query_latency_count / 1000).toFixed(2)
      : "0.00";
    const cards = [
      ["Connections", String(s.connections_total), `${s.active_connections} active · ${s.authentication_failures_total} auth fails`],
      ["Queries Executed", String(s.queries_total), `${s.queries_failed_total} failed · ${s.queries_cancelled_total} cancelled`],
      ["Worker Pool", `${s.pool.active} / ${s.pool.max_workers}`, `${s.pool.waiting} queued (cap ${s.pool.max_waiting})`],
      ["Prepared Statements", String(s.prepared_hits_total), `${s.prepared_created_total} created · ${s.prepared_expired_total} expired`],
      ["Avg Query Latency", `${avgMs} ms`, `${s.query_latency_count} samples`],
      ["HTTP Requests", String(s.http_requests_total), `${s.http_requests_failed_total} HTTP 4xx/5xx`]
    ];
    const grid = $("ops-kpi-grid");
    grid.replaceChildren();
    cards.forEach(([label, val, sub]) => {
      grid.appendChild(
        el("div", { className: "kpi-card" },
          el("div", { className: "kpi-label" }, label),
          el("div", { className: "kpi-val" }, val),
          el("div", { className: "kpi-sub" }, sub)
        )
      );
    });

    const buckets = s.query_latency_buckets || [];
    if (buckets.length) {
      $("ops-latency-card").hidden = false;
      const bars = $("ops-latency-bars");
      bars.replaceChildren();
      const maxVal = Math.max(1, ...buckets);
      buckets.forEach((cnt, idx) => {
        const pct = Math.max(4, Math.round((cnt / maxVal) * 100));
        const fill = el("div", { className: "latency-fill" });
        fill.style.height = `${pct}%`;
        bars.appendChild(
          el("div", { className: "latency-col" },
            el("div", { className: "latency-track" }, fill),
            el("span", { className: "mono" }, `${LATENCY_LABELS[idx] || idx}: ${cnt}`)
          )
        );
      });
    }
  }

  /* =========================================================
     7. OBSERVABILITY (APM, ALERTS & SLOS, CLUSTER OPS)
  ========================================================= */

  function statusBadge(stateStr, labelOverride) {
    const norm = String(stateStr || "").toLowerCase();
    let cls = "status-neutral";
    let glyph = "•";
    if (["ok", "healthy", "resolved", "up", "good", "open" === norm ? "" : norm].includes(norm)) {
      cls = "status-ok";
      glyph = norm === "resolved" ? "✓" : "●";
    }
    if (["pending", "draining", "degraded", "needs_improvement", "ignored", "warning"].includes(norm)) {
      cls = "status-warn";
      glyph = norm === "pending" ? "◷" : "◐";
    }
    if (["error", "firing", "critical", "down", "unreachable", "poor", "open"].includes(norm)) {
      cls = "status-err";
      glyph = norm === "open" ? "!" : "▲";
    }
    const label = labelOverride || String(stateStr || "Unknown");
    return el("span", { className: `status-badge ${cls}` },
      el("span", { "aria-hidden": "true" }, glyph),
      el("span", null, label)
    );
  }

  function openStudioFormDialog(title, fields, submitLabel, onSubmit) {
    const dlg = $("studio-form-dialog");
    $("sf-dialog-title").textContent = title;
    $("sf-submit-btn").textContent = submitLabel || "Save";
    $("sf-error").hidden = true;
    const wrap = $("sf-fields-wrap");
    wrap.replaceChildren();
    const ctrls = {};

    fields.forEach((f) => {
      const box = el("div", { className: "field" });
      box.appendChild(el("label", { for: `sf-${f.name}` }, f.label));
      let ctrl;
      if (f.type === "select") {
        ctrl = el("select", { id: `sf-${f.name}`, className: "studio-select" });
        (f.options || []).forEach(([val, lbl]) => {
          ctrl.appendChild(el("option", { value: val, selected: val === f.value }, lbl));
        });
      } else if (f.type === "textarea") {
        ctrl = el("textarea", {
          id: `sf-${f.name}`,
          rows: "3",
          placeholder: f.placeholder || "",
          value: f.value ?? ""
        });
        ctrl.value = f.value ?? "";
      } else {
        ctrl = el("input", {
          id: `sf-${f.name}`,
          type: f.type || "text",
          placeholder: f.placeholder || "",
          value: f.value ?? ""
        });
      }
      box.appendChild(ctrl);
      wrap.appendChild(box);
      ctrls[f.name] = ctrl;
    });

    const form = $("sf-form");
    form.onsubmit = async (e) => {
      e.preventDefault();
      $("sf-error").hidden = true;
      $("sf-submit-btn").disabled = true;
      try {
        const vals = {};
        for (const f of fields) vals[f.name] = ctrls[f.name].value;
        await onSubmit(vals);
        closeTopLayer(dlg);
      } catch (err) {
        $("sf-error").textContent = err.message;
        $("sf-error").hidden = false;
      } finally {
        $("sf-submit-btn").disabled = false;
      }
    };
    dlg.showModal();
  }

  async function refreshApmView() {
    $("apm-error").hidden = true;
    const tab = state.apm.activeTab;
    ["services", "traces", "map", "errors", "profiling", "rum", "synthetics"].forEach((k) => {
      const panel = $(`apm-panel-${k}`);
      if (panel) panel.hidden = k !== tab;
    });
    try {
      if (tab === "services") await loadApmServices();
      else if (tab === "traces") await loadApmTraces();
      else if (tab === "map") await loadApmServiceMap();
      else if (tab === "errors") await loadApmErrors();
      else if (tab === "profiling") await loadApmProfiling();
      else if (tab === "rum") await loadApmRum();
      else if (tab === "synthetics") await loadApmSynthetics();
    } catch (err) {
      $("apm-error").textContent = err.message;
      $("apm-error").hidden = false;
    }
  }

  async function loadApmServices() {
    const res = await api("/v1/apm/services");
    const svcs = res.services || [];
    const wrap = $("apm-services-table");
    if (!svcs.length) {
      wrap.replaceChildren(el("div", { className: "empty-card" }, "No OTLP spans ingested yet. Send spans to POST /v1/traces or OTLP gRPC."));
      return;
    }
    const cols = ["Service", "Requests", "Errors", "Error Rate", "Avg (ms)", "p50 (ms)", "p95 (ms)", "p99 (ms)"];
    const rows = svcs.map((s) => [
      s.service,
      s.requests,
      s.errors,
      `${Number(s.error_rate_pct || 0).toFixed(2)}%`,
      Number(s.avg_ms || 0).toFixed(2),
      Number(s.p50_ms || 0).toFixed(2),
      Number(s.p95_ms || 0).toFixed(2),
      Number(s.p99_ms || 0).toFixed(2)
    ]);
    renderTable(wrap, cols, rows, (row) => el("button", {
      type: "button",
      className: "ghost-btn compact",
      onClick: () => {
        $("apm-trace-svc").value = String(row[0]);
        state.apm.activeTab = "traces";
        document.querySelectorAll("[data-apm-panel]").forEach((b) => b.setAttribute("aria-selected", String(b.dataset.apmPanel === "traces")));
        refreshApmView();
      }
    }, "View Traces"), "APM Services");
  }

  async function loadApmTraces() {
    const qs = new URLSearchParams();
    const svc = $("apm-trace-svc").value.trim();
    const st = $("apm-trace-status").value;
    const minMs = $("apm-trace-minms").value.trim();
    if (svc) qs.set("service", svc);
    if (st) qs.set("status", st);
    if (minMs) qs.set("min_ms", minMs);
    const res = await api(`/v1/apm/traces?${qs.toString()}`);
    const traces = res.traces || [];
    const listEl = $("apm-traces-list");
    listEl.replaceChildren();
    if (!traces.length) {
      listEl.appendChild(el("div", { className: "empty-card" }, "No matching traces."));
      $("apm-waterfall-pane").replaceChildren(el("div", { className: "empty-card" }, "No trace selected."));
      return;
    }
    if (!state.apm.selectedTraceId || !traces.some((t) => t.trace_id === state.apm.selectedTraceId)) {
      state.apm.selectedTraceId = traces[0].trace_id;
    }
    traces.forEach((t) => {
      const card = el("button", {
        type: "button",
        className: "trace-card",
        "aria-current": t.trace_id === state.apm.selectedTraceId ? "true" : undefined,
        onClick: () => {
          state.apm.selectedTraceId = t.trace_id;
          listEl.querySelectorAll(".trace-card").forEach((c) => {
            if (c === card) c.setAttribute("aria-current", "true");
            else c.removeAttribute("aria-current");
          });
          loadTraceDetail(t.trace_id);
        }
      },
        el("div", { className: "trace-card-top" },
          el("strong", null, `${t.root_service} · ${t.root_operation}`),
          statusBadge(t.status === "ERROR" ? "error" : "ok", t.status)
        ),
        el("div", { className: "muted mono" }, `${t.duration_ms.toFixed(2)} ms · ${t.span_count} spans · ${t.trace_id.slice(0, 12)}…`)
      );
      listEl.appendChild(card);
    });
    await loadTraceDetail(state.apm.selectedTraceId);
  }

  async function loadTraceDetail(traceId) {
    const detail = await api(`/v1/apm/traces/${encodeURIComponent(traceId)}`);
    const pane = $("apm-waterfall-pane");
    pane.replaceChildren();
    const totalMs = Math.max(0.01, Number(detail.total_duration_ms || 0.01));
    pane.appendChild(
      el("div", { className: "pane-head" },
        el("strong", { className: "mono" }, `Trace ${detail.trace_id}`),
        el("span", { className: "muted" }, `${totalMs.toFixed(2)} ms total · ${(detail.spans || []).length} spans`)
      )
    );

    const wfRows = el("div", { className: "wf-rows" });
    const detailBox = el("pre", { className: "code-block" }, "Click any span bar to inspect attributes and events.");
    const spans = detail.spans || [];
    spans.forEach((sp, idx) => {
      const offsetPct = Math.max(0, Math.min(98, ((Number(sp.offset_ms || 0)) / totalMs) * 100));
      const widthPct = Math.max(1.5, Math.min(100 - offsetPct, ((Number(sp.duration_ms || 0)) / totalMs) * 100));
      const bar = el("div", {
        className: `wf-bar ${sp.status === "ERROR" ? "wf-bar-err" : "wf-bar-ok"}`
      });
      bar.style.left = `${offsetPct.toFixed(2)}%`;
      bar.style.width = `${widthPct.toFixed(2)}%`;

      const lbl = el("span", { className: "wf-label" }, `${sp.service}: ${sp.operation}`);
      lbl.style.paddingLeft = `${Math.min(6, Number(sp.depth || 0)) * 10}px`;

      const rowBtn = el("button", {
        type: "button",
        className: "wf-row",
        "aria-current": idx === 0 ? "true" : undefined,
        onClick: () => {
          wfRows.querySelectorAll(".wf-row").forEach((r) => r.removeAttribute("aria-current"));
          rowBtn.setAttribute("aria-current", "true");
          detailBox.textContent = JSON.stringify(sp, null, 2);
        }
      }, lbl, el("div", { className: "wf-track" }, bar), el("span", { className: "wf-dur mono" }, `${Number(sp.duration_ms || 0).toFixed(2)} ms`));
      if (idx === 0) detailBox.textContent = JSON.stringify(sp, null, 2);
      wfRows.appendChild(rowBtn);
    });
    pane.appendChild(wfRows);
    pane.appendChild(detailBox);

    const logs = detail.logs || [];
    if (logs.length) {
      pane.appendChild(el("h4", null, `Correlated Logs (${logs.length})`));
      const logsWrap = el("div", { className: "table-wrapper" });
      renderTable(logsWrap, ["Severity", "Service", "Body"], logs.map((l) => [l.severity, l.service, l.body]), null, "Correlated trace logs");
      pane.appendChild(logsWrap);
    }
    const profs = detail.profiles || [];
    if (profs.length) {
      pane.appendChild(el("h4", null, `Correlated Profiles (${profs.length})`));
      profs.forEach((p) => {
        pane.appendChild(el("div", { className: "muted mono" }, `${p.service} · ${p.profile_type} · ${(p.samples || []).length} sample stacks`));
      });
    }
  }

  async function loadApmServiceMap() {
    const data = await api("/v1/apm/service-map");
    const nodes = data.nodes || [];
    const edges = data.edges || [];
    const svgWrap = $("apm-service-map-wrap");
    svgWrap.replaceChildren();
    if (!nodes.length) {
      svgWrap.appendChild(el("div", { className: "empty-card" }, "No service dependency edges detected yet."));
    } else {
      const svgNs = "http://www.w3.org/2000/svg";
      const w = Math.max(680, nodes.length * 165);
      const h = 300;
      const svg = document.createElementNS(svgNs, "svg");
      svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
      svg.setAttribute("role", "img");
      svg.setAttribute("aria-label", "Service dependency topology graph");

      const defs = document.createElementNS(svgNs, "defs");
      const mk = document.createElementNS(svgNs, "marker");
      mk.setAttribute("id", "smap-arrow");
      mk.setAttribute("markerWidth", "8");
      mk.setAttribute("markerHeight", "8");
      mk.setAttribute("refX", "7");
      mk.setAttribute("refY", "3.5");
      mk.setAttribute("orient", "auto");
      const poly = document.createElementNS(svgNs, "polygon");
      poly.setAttribute("points", "0 0, 8 3.5, 0 7");
      poly.setAttribute("fill", "#64748b");
      mk.appendChild(poly);
      defs.appendChild(mk);
      svg.appendChild(defs);

      // Compute topological level for horizontal layout
      const indeg = {};
      nodes.forEach((n) => { indeg[n.id] = 0; });
      edges.forEach((e) => { if (indeg[e.target] !== undefined) indeg[e.target] += 1; });
      const cols = {};
      const pos = {};
      nodes.forEach((n, idx) => {
        const layer = Math.min(3, indeg[n.id] > 0 ? (edges.some((e) => e.source === n.id) ? 1 : 2) : 0);
        cols[layer] = (cols[layer] || 0);
        const slot = cols[layer]++;
        const x = 35 + layer * 205;
        const y = 36 + (slot * 82) + (idx % 2) * 4;
        pos[n.id] = { x, y: Math.min(228, y) };
      });

      edges.forEach((e) => {
        const s = pos[e.source];
        const t = pos[e.target];
        if (!s || !t) return;
        const path = document.createElementNS(svgNs, "path");
        const x1 = s.x + 148;
        const y1 = s.y + 24;
        const x2 = t.x - 4;
        const y2 = t.y + 24;
        const mx = (x1 + x2) / 2;
        path.setAttribute("d", `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`);
        path.setAttribute("class", `smap-edge ${e.errors > 0 ? "smap-edge-err" : ""}`);
        path.setAttribute("marker-end", "url(#smap-arrow)");
        svg.appendChild(path);
      });

      nodes.forEach((n) => {
        const p = pos[n.id];
        const g = document.createElementNS(svgNs, "g");
        const rect = document.createElementNS(svgNs, "rect");
        rect.setAttribute("x", String(p.x));
        rect.setAttribute("y", String(p.y));
        rect.setAttribute("width", "148");
        rect.setAttribute("height", "48");
        rect.setAttribute("rx", "8");
        rect.setAttribute("class", `smap-node-rect ${n.errors > 0 ? "smap-node-err" : ""}`);
        const t1 = document.createElementNS(svgNs, "text");
        t1.setAttribute("x", String(p.x + 10));
        t1.setAttribute("y", String(p.y + 20));
        t1.setAttribute("class", "smap-node-title");
        t1.textContent = String(n.id).slice(0, 19);
        const t2 = document.createElementNS(svgNs, "text");
        t2.setAttribute("x", String(p.x + 10));
        t2.setAttribute("y", String(p.y + 37));
        t2.setAttribute("class", "smap-node-sub");
        t2.textContent = `${n.kind} · ${n.requests} req · ${Number(n.avg_ms || 0).toFixed(1)}ms`;
        g.appendChild(rect);
        g.appendChild(t1);
        g.appendChild(t2);
        svg.appendChild(g);
      });
      svgWrap.appendChild(svg);
    }

    renderTable(
      $("apm-edges-table"),
      ["Source", "Target", "Kind", "Calls", "Errors", "Avg (ms)", "Max (ms)"],
      edges.map((e) => [e.source, e.target, e.kind, e.calls, e.errors, Number(e.avg_ms || 0).toFixed(2), Number(e.max_ms || 0).toFixed(2)]),
      null,
      "Service dependency edges"
    );
  }

  async function loadApmErrors() {
    const res = await api("/v1/apm/errors");
    const errs = res.errors || [];
    const wrap = $("apm-errors-table");
    if (!errs.length) {
      wrap.replaceChildren(el("div", { className: "empty-card" }, "No grouped errors recorded."));
      return;
    }
    const cols = ["Service", "Type", "Message", "Count", "Status"];
    const rows = errs.map((e) => [e.service, e.error_type, e.message, e.occurrences, e.status]);
    renderTable(wrap, cols, rows, (_row, _cn, idx) => {
      const errObj = errs[idx];
      return el("div", { className: "cell-actions" },
        el("button", {
          type: "button",
          className: "ghost-btn compact",
          onClick: async () => {
            const next = errObj.status === "resolved" ? "open" : "resolved";
            await api(`/v1/apm/errors/${encodeURIComponent(errObj.fingerprint)}/status`, { method: "POST", body: { status: next } });
            loadApmErrors();
          }
        }, errObj.status === "resolved" ? "Reopen" : "Resolve"),
        el("button", {
          type: "button",
          className: "ghost-btn compact",
          onClick: async () => {
            await api(`/v1/apm/errors/${encodeURIComponent(errObj.fingerprint)}/status`, { method: "POST", body: { status: "ignored" } });
            loadApmErrors();
          }
        }, "Ignore")
      );
    }, "Grouped exception fingerprints");
  }

  async function loadApmProfiling() {
    const svc = $("apm-profile-svc").value.trim();
    const qs = svc ? `?service=${encodeURIComponent(svc)}` : "";
    const res = await api(`/v1/apm/profiles${qs}`);
    state.apm.flameRoot = res.flamegraph || { name: "all", value: 0, children: [] };
    state.apm.flameStack = [];
    renderFlameNode(state.apm.flameRoot);
  }

  function renderFlameNode(node) {
    const wrap = $("apm-flamegraph-wrap");
    wrap.replaceChildren();
    const total = Number(node?.value || 0);
    $("apm-flame-meta").textContent = `${node?.name || "all"} · ${total} samples`;
    if (!total) {
      wrap.appendChild(el("div", { className: "empty-card" }, "No CPU/memory profile samples ingested yet."));
      return;
    }
    const levels = [];
    function collect(cur, depth, leftPct, widthPct) {
      if (!levels[depth]) levels[depth] = [];
      levels[depth].push({ node: cur, leftPct, widthPct });
      let cursor = leftPct;
      const curVal = Math.max(1, Number(cur.value || 1));
      (cur.children || []).forEach((ch) => {
        const chW = (Number(ch.value || 0) / curVal) * widthPct;
        collect(ch, depth + 1, cursor, chW);
        cursor += chW;
      });
    }
    collect(node, 0, 0, 100);

    levels.forEach((items, depth) => {
      const row = el("div", { className: "flame-level" });
      items.forEach((it, idx) => {
        if (it.widthPct < 0.35) return;
        const btn = el("button", {
          type: "button",
          className: `flame-node flame-c${(depth + idx) % 5}`,
          title: `${it.node.name} (${it.node.value} samples)`,
          onClick: () => {
            state.apm.flameStack.push(node);
            renderFlameNode(it.node);
          }
        }, `${it.node.name} (${it.node.value})`);
        btn.style.left = `${it.leftPct.toFixed(3)}%`;
        btn.style.width = `${it.widthPct.toFixed(3)}%`;
        row.appendChild(btn);
      });
      wrap.appendChild(row);
    });
  }

  async function loadApmRum() {
    const res = await api("/v1/apm/rum");
    const v = res.vitals || {};
    const cards = [
      ["Beacons", String(res.total_beacons || 0), `${res.total_errors || 0} frontend errors`],
      ["LCP (p75)", v.p75_lcp_ms != null ? `${v.p75_lcp_ms.toFixed(0)} ms` : "-", "Good <= 2500 ms"],
      ["INP (p75)", v.p75_inp_ms != null ? `${v.p75_inp_ms.toFixed(0)} ms` : "-", "Good <= 200 ms"],
      ["CLS (p75)", v.p75_cls != null ? v.p75_cls.toFixed(3) : "-", "Good <= 0.100"],
      ["TTFB (p75)", v.p75_ttfb_ms != null ? `${v.p75_ttfb_ms.toFixed(0)} ms` : "-", "Server first byte"]
    ];
    const grid = $("apm-rum-vitals");
    grid.replaceChildren();
    cards.forEach(([l, val, sub]) => {
      grid.appendChild(el("div", { className: "kpi-card" },
        el("div", { className: "kpi-label" }, l),
        el("div", { className: "kpi-val" }, val),
        el("div", { className: "kpi-sub" }, sub)
      ));
    });
    renderTable(
      $("apm-rum-pages"),
      ["Page URL", "Views", "Errors", "p75 LCP (ms)", "p75 INP (ms)", "p75 CLS"],
      (res.pages || []).map((p) => [
        p.page_url, p.views, p.errors,
        p.p75_lcp_ms != null ? p.p75_lcp_ms.toFixed(1) : "-",
        p.p75_inp_ms != null ? p.p75_inp_ms.toFixed(1) : "-",
        p.p75_cls != null ? p.p75_cls.toFixed(3) : "-"
      ]),
      null,
      "RUM page vitals"
    );
    renderTable(
      $("apm-rum-errors"),
      ["Service", "Page", "Message"],
      (res.errors || []).map((e) => [e.service, e.page_url, e.error_message]),
      null,
      "RUM frontend errors"
    );
  }

  async function loadApmSynthetics() {
    const res = await api("/v1/apm/synthetics");
    const mons = res.monitors || [];
    renderTable(
      $("apm-synthetics-monitors"),
      ["ID", "Name", "Kind", "Target", "Uptime", "Avg (ms)", "Last Status"],
      mons.map((m) => [
        m.id,
        m.name,
        m.kind,
        m.target,
        m.uptime_pct != null ? `${m.uptime_pct.toFixed(1)}%` : "-",
        m.avg_latency_ms != null ? m.avg_latency_ms.toFixed(2) : "-",
        m.last_status || "pending"
      ]),
      (row) => el("div", { className: "cell-actions" },
        el("button", {
          type: "button",
          className: "ghost-btn compact",
          onClick: async () => {
            await api("/v1/apm/synthetics/run", { method: "POST", body: { id: Number(row[0]) } });
            await loadApmSynthetics();
          }
        }, "Run"),
        el("button", {
          type: "button",
          className: "danger-btn compact",
          onClick: async () => {
            await api(`/v1/apm/synthetics/${row[0]}`, { method: "DELETE" });
            await loadApmSynthetics();
          }
        }, "Delete")
      ),
      "Synthetic monitors"
    );
    renderTable(
      $("apm-synthetics-runs"),
      ["Monitor ID", "Status", "HTTP", "Latency (ms)", "Error"],
      (res.runs || []).slice(0, 20).map((r) => [r.monitor_id, r.status, r.status_code ?? "-", Number(r.latency_ms || 0).toFixed(2), r.error || "-"]),
      null,
      "Synthetic run history"
    );
  }

  async function refreshAlertsView() {
    $("alerts-error").hidden = true;
    const tab = state.alerts.activeTab;
    ["slos", "rules", "incidents", "channels"].forEach((k) => {
      const p = $(`alerts-panel-${k}`);
      if (p) p.hidden = k !== tab;
    });
    try {
      if (tab === "slos") await loadSlos();
      else if (tab === "rules") await loadAlertRules();
      else if (tab === "incidents") await loadAlertIncidents();
      else if (tab === "channels") await loadAlertChannels();
    } catch (err) {
      $("alerts-error").textContent = err.message;
      $("alerts-error").hidden = false;
    }
  }

  async function loadSlos() {
    const res = await api("/v1/slos");
    const slos = res.slos || [];
    const grid = $("alerts-slos-grid");
    grid.replaceChildren();
    if (!slos.length) {
      grid.appendChild(el("div", { className: "empty-card" }, "No SLOs defined yet. Click + Create SLO."));
      return;
    }
    slos.forEach((s) => {
      const st = s.status || {};
      const rem = Number(st.error_budget_remaining_pct ?? 100);
      const barFill = el("div", { className: `budget-bar-fill ${rem < 20 ? "budget-bar-low" : ""}` });
      barFill.style.width = `${Math.max(0, Math.min(100, rem)).toFixed(1)}%`;
      const burning = Number(st.fast_burn_rate || 0) >= s.fast_burn_threshold || Number(st.slow_burn_rate || 0) >= s.slow_burn_threshold;
      grid.appendChild(
        el("div", { className: "slo-card" },
          el("div", { className: "slo-meta-row" },
            el("strong", null, `${s.name} (${s.service})`),
            statusBadge(burning ? "firing" : "ok", burning ? "Burning" : "Healthy")
          ),
          el("div", { className: "muted mono" }, `Target ${s.objective_pct}% ${s.sli_kind} · Actual ${Number(st.sli_pct ?? 100).toFixed(3)}% (${st.good_events ?? 0}/${st.total_events ?? 0})`),
          el("div", { className: "budget-bar-track" }, barFill),
          el("div", { className: "slo-meta-row" },
            el("span", { className: "muted mono" }, `Budget: ${rem.toFixed(1)}% · Fast burn: ${Number(st.fast_burn_rate || 0).toFixed(2)}x`),
            el("button", {
              type: "button",
              className: "danger-btn compact",
              onClick: async () => {
                await api(`/v1/slos/${s.id}`, { method: "DELETE" });
                loadSlos();
              }
            }, "Delete")
          )
        )
      );
    });
  }

  async function loadAlertRules() {
    const res = await api("/v1/alerts/rules");
    const rules = res.rules || [];
    const wrap = $("alerts-rules-table");
    if (!rules.length) {
      wrap.replaceChildren(el("div", { className: "empty-card" }, "No alert rules configured yet."));
      return;
    }
    renderTable(
      wrap,
      ["ID", "Name", "Kind", "Severity", "State", "Last Value", "Threshold"],
      rules.map((r) => [
        r.id,
        r.name,
        r.rule_kind,
        r.severity,
        r.state,
        r.last_value != null ? Number(r.last_value).toFixed(2) : "-",
        r.rule_kind === "ml_anomaly" ? `|z|>=${r.zscore_threshold ?? 3}` : `${r.comparator} ${r.threshold}`
      ]),
      (row) => el("div", { className: "cell-actions" },
        el("button", {
          type: "button",
          className: "ghost-btn compact",
          onClick: async () => {
            await api(`/v1/alerts/rules/${row[0]}/silence`, { method: "POST", body: { duration_secs: 3600 } });
            showToast(`Silenced rule ${row[1]} for 1h`);
            loadAlertRules();
          }
        }, "Silence 1h"),
        el("button", {
          type: "button",
          className: "danger-btn compact",
          onClick: async () => {
            await api(`/v1/alerts/rules/${row[0]}`, { method: "DELETE" });
            loadAlertRules();
          }
        }, "Delete")
      ),
      "Alert rules"
    );
  }

  async function loadAlertIncidents() {
    const res = await api("/v1/alerts/events");
    renderTable(
      $("alerts-events-table"),
      ["Rule", "Severity", "State", "Value", "Summary", "Deliveries"],
      (res.events || []).map((ev) => [
        ev.rule_name,
        ev.severity,
        ev.state,
        ev.value != null ? Number(ev.value).toFixed(2) : "-",
        ev.summary,
        JSON.stringify(ev.delivery_status || {})
      ]),
      null,
      "Alert state transitions"
    );
  }

  async function loadAlertChannels() {
    const res = await api("/v1/alerts/channels");
    renderTable(
      $("alerts-channels-table"),
      ["ID", "Name", "Kind", "Target URL", "Secret", "Enabled"],
      (res.channels || []).map((c) => [c.id, c.name, c.kind, c.target_url, c.has_secret ? "HMAC set" : (c.has_routing_key ? "Key set" : "-"), String(c.enabled)]),
      (row) => el("div", { className: "cell-actions" },
        el("button", {
          type: "button",
          className: "ghost-btn compact",
          onClick: async () => {
            const r = await api(`/v1/alerts/channels/${row[0]}/test`, { method: "POST" });
            showToast(`Channel test: ${r.delivery}`);
          }
        }, "Send Test"),
        el("button", {
          type: "button",
          className: "danger-btn compact",
          onClick: async () => {
            await api(`/v1/alerts/channels/${row[0]}`, { method: "DELETE" });
            loadAlertChannels();
          }
        }, "Delete")
      ),
      "Notification channels"
    );
  }

  async function loadClusterOps() {
    $("ops-cluster-error").hidden = true;
    try {
      const [topoRes, replRes, raftRes, confRes] = await Promise.allSettled([
        api("/v1/cluster/topology"),
        api("/v1/replication/status"),
        api("/v1/cluster/raft/groups"),
        api("/v1/cluster/ccr/conflicts"),
      ]);
      if (topoRes.status !== "fulfilled") {
        throw topoRes.reason;
      }
      const topo = topoRes.value;
      const repl = replRes.status === "fulfilled" ? replRes.value : null;
      const raftData = raftRes.status === "fulfilled" ? raftRes.value : null;
      const confData = confRes.status === "fulfilled" ? confRes.value : null;

      const raftGroups = raftData?.groups || topo.raft_groups || [];
      const migrations = topo.active_migrations || [];
      const totalConflicts = confData?.total_conflicts_resolved ?? (topo.ccr_subscriptions || []).reduce((acc, c) => acc + (c.conflicts_resolved || 0), 0);
      const fencing = repl?.fencing || {};
      const follower = repl?.follower || null;

      const metaCards = [
        ["Catalog Generation", String(topo.generation ?? 0), `Leader: ${topo.coordinator_leader || topo.local_node_id || "-"}`],
        ["Active Migrations", String(migrations.length), `${(topo.collections || []).length} sharded collections`],
        ["Multi-Raft Groups", String(raftGroups.length), "Per-shard consensus groups"],
        ["CCR Conflicts Resolved", String(totalConflicts), `${(topo.ccr_subscriptions || []).length} CCR subscriptions`],
        ["WAL Replication", String(fencing.role || "standalone"), `Epoch ${fencing.fencing_epoch ?? 0} | Lag ${follower ? follower.lag_lsn : 0} LSN`],
      ];
      const metaGrid = $("ops-cluster-meta");
      if (metaGrid) {
        metaGrid.replaceChildren();
        metaCards.forEach(([label, val, sub]) => {
          metaGrid.appendChild(
            el("div", { className: "kpi-card" },
              el("div", { className: "kpi-label" }, label),
              el("div", { className: "kpi-val" }, val),
              el("div", { className: "kpi-sub" }, sub)
            )
          );
        });
      }

      renderTable(
        $("ops-cluster-nodes-table"),
        ["Node ID", "HTTP URL", "Role", "Status", "Local"],
        (topo.nodes || []).map((n) => [n.node_id, n.http_url, n.role, n.status, n.is_local ? "yes" : "no"]),
        null,
        "Cluster nodes"
      );
      const shardRows = [];
      (topo.collections || []).forEach((col) => {
        (col.shards || []).forEach((s) => {
          const bounds = col.strategy === "range"
            ? `[${s.range_start ?? "-inf"}, ${s.range_end ?? "+inf"})`
            : `${String(s.hash_start).slice(0, 6)}..${String(s.hash_end).slice(0, 6)}`;
          shardRows.push([col.collection, col.shard_key, col.strategy, s.shard_id, s.primary_node, bounds, s.estimated_rows]);
        });
      });
      renderTable(
        $("ops-cluster-shards-table"),
        ["Collection", "Key", "Strategy", "Shard ID", "Primary", "Range/Hash", "Est Rows"],
        shardRows,
        (row) => el("div", { className: "cell-actions" },
          el("button", {
            type: "button",
            className: "ghost-btn compact",
            onClick: () => openStudioFormDialog(
              `Split Shard ${row[3]} (${row[0]})`,
              [
                { name: "split_point", label: "Split Point (required for range)", placeholder: "e.g. 50" },
                { name: "target_node", label: "Target Node (optional)", placeholder: (topo.nodes || []).map((n) => n.node_id).join(", ") }
              ],
              "Split Shard",
              async (vals) => {
                const payload = { collection: row[0], shard_id: Number(row[3]) };
                if (vals.split_point.trim()) payload.split_point = JSON.parse(vals.split_point);
                if (vals.target_node.trim()) payload.target_node = vals.target_node.trim();
                await api("/v1/cluster/shards/split", { method: "POST", body: payload });
                showToast(`Split shard ${row[3]} completed`);
                loadClusterOps();
              }
            )
          }, "Split"),
          el("button", {
            type: "button",
            className: "ghost-btn compact",
            onClick: () => openStudioFormDialog(
              `Rebalance Shard ${row[3]} (${row[0]})`,
              [{ name: "to_node", label: "Target Node ID", value: topo.nodes?.[0]?.node_id || "" }],
              "Move Primary",
              async (vals) => {
                await api("/v1/cluster/shards/rebalance", { method: "POST", body: { collection: row[0], shard_id: Number(row[3]), to_node: vals.to_node.trim() } });
                showToast(`Rebalanced shard ${row[3]} to ${vals.to_node}`);
                loadClusterOps();
              }
            )
          }, "Rebalance")
        ),
        "Sharded collections"
      );

      renderTable(
        $("ops-cluster-raft-table"),
        ["Group ID", "Collection", "Shard ID", "Peers", "Term", "Committed", "Leader"],
        raftGroups.map((g) => [
          String(g.group_id),
          g.collection || "-",
          g.shard_id ?? 0,
          Array.isArray(g.peers) ? g.peers.join(", ") : "-",
          g.term ?? 0,
          g.committed_index ?? g.committed ?? 0,
          g.is_leader ? `${g.leader || "local"} (leader)` : (g.leader ? String(g.leader) : "-"),
        ]),
        null,
        "Multi-Raft shard groups"
      );

      const replRows = repl ? [[
        fencing.role || "standalone",
        fencing.fencing_epoch ?? 0,
        fencing.primary_node_id || "-",
        repl.local_head_lsn ?? 0,
        repl.replica_applied_lsn ?? 0,
        follower ? (follower.stalled ? "stalled" : "following") : "inactive",
        follower ? follower.lag_lsn : 0,
      ]] : [];
      renderTable(
        $("ops-cluster-repl-table"),
        ["Role", "Epoch", "Primary Node", "Local LSN", "Applied LSN", "Follower State", "Lag LSN"],
        replRows,
        null,
        "Streaming WAL replication and fencing"
      );

      const linkAndCcr = [];
      (topo.links || []).forEach((l) => {
        const health = l.seed_health || [];
        const okCount = health.filter((h) => h.healthy).length;
        const total = (l.seed_urls || []).length;
        const healthLabel = health.length ? `${okCount}/${total} healthy` : `${total} seeds`;
        linkAndCcr.push(["Link", l.name, (l.seed_urls || []).join(", "), healthLabel, "-", "-"]);
      });
      (topo.ccr_subscriptions || []).forEach((c) => {
        const policyLabel = `${c.conflict_policy || "lww"}${c.bidirectional ? " (bi)" : ""}`;
        const statsLabel = `${c.docs_replicated ?? 0} / ${c.conflicts_resolved ?? 0}`;
        linkAndCcr.push(["CCR", c.name, `${c.link_name}:${c.remote_collection} -> ${c.local_collection}`, policyLabel, c.cursor, statsLabel]);
      });
      renderTable(
        $("ops-cluster-ccr-table"),
        ["Kind", "Name", "Target / Mapping", "Health / Policy", "Cursor", "Docs / Conflicts"],
        linkAndCcr,
        null,
        "CCS links and CCR subscriptions"
      );
    } catch (e) {
      $("ops-cluster-error").textContent = e.message;
      $("ops-cluster-error").hidden = false;
    }
  }

  /* =========================================================
     WIRE UP EVENTS & BOOT
  ========================================================= */

  function bindTabs(tabButtonsSelector, onSelect) {
    const btns = Array.from(document.querySelectorAll(tabButtonsSelector));
    btns.forEach((btn) => {
      btn.addEventListener("click", () => {
        btns.forEach((b) => b.setAttribute("aria-selected", String(b === btn)));
        onSelect(btn);
      });
    });
  }

  function wireEvents() {
    document.querySelectorAll("dialog.modal-dialog").forEach(setupDialogBehaviors);
    initTheme();
    initPopovers();
    initTopbarScrollShadow();
    initMobileDrawer();
    initSnippets();

    // Auth tabs (Password / Access Token)
    bindTabs("[data-auth-panel]", (btn) => {
      const target = btn.dataset.authPanel;
      $("auth-panel-password").hidden = target !== "password";
      $("auth-panel-token").hidden = target !== "token";
      $("auth-error").hidden = true;
      (target === "password" ? $("auth-username") : $("auth-token")).focus();
    });

    // Password sign-in form
    const userInp = $("auth-username");
    const passInp = $("auth-password");
    [userInp, passInp].forEach((inp) => {
      inp.addEventListener("blur", () => {
        if (!inp.value.trim()) {
          inp.setAttribute("aria-invalid", "true");
        } else {
          inp.removeAttribute("aria-invalid");
        }
      });
      inp.addEventListener("input", () => {
        inp.removeAttribute("aria-invalid");
        $("auth-error").hidden = true;
      });
    });
    $("auth-pass-toggle").addEventListener("click", () => {
      const isHidden = passInp.type === "password";
      passInp.type = isHidden ? "text" : "password";
      const label = $("auth-pass-toggle").querySelector(".vis-label");
      if (label) label.textContent = isHidden ? "Hide" : "Show";
      $("auth-pass-toggle").setAttribute("aria-pressed", String(isHidden));
      $("auth-pass-toggle").setAttribute("aria-label", isHidden ? "Hide password" : "Show password");
    });
    $("auth-password-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!userInp.value.trim()) {
        userInp.setAttribute("aria-invalid", "true");
        $("auth-error").textContent = "Please enter your username.";
        $("auth-error").hidden = false;
        userInp.focus();
        return;
      }
      if (!passInp.value) {
        passInp.setAttribute("aria-invalid", "true");
        $("auth-error").textContent = "Please enter your password.";
        $("auth-error").hidden = false;
        passInp.focus();
        return;
      }
      $("auth-pass-submit").disabled = true;
      try {
        const res = await api("/v1/auth/login", {
          method: "POST",
          allowUnauthorized: true,
          body: {
            username: userInp.value.trim(),
            password: passInp.value
          }
        });
        await authenticateWith(
          res.token,
          $("auth-pw-database").value,
          $("auth-pw-remember").checked
        );
        passInp.value = "";
      } catch (err) {
        $("auth-error").textContent = err.message;
        $("auth-error").hidden = false;
        passInp.setAttribute("aria-invalid", "true");
        passInp.focus();
      } finally {
        $("auth-pass-submit").disabled = false;
      }
    });

    // Token sign-in form
    const tokInput = $("auth-token");
    tokInput.addEventListener("blur", () => {
      if (!tokInput.value.trim()) {
        tokInput.setAttribute("aria-invalid", "true");
      } else {
        tokInput.removeAttribute("aria-invalid");
      }
    });
    tokInput.addEventListener("input", () => {
      tokInput.removeAttribute("aria-invalid");
      $("auth-error").hidden = true;
    });
    $("auth-toggle-vis").addEventListener("click", () => {
      const hidden = tokInput.type === "password";
      tokInput.type = hidden ? "text" : "password";
      $("auth-toggle-vis").textContent = hidden ? "Hide" : "Show";
      $("auth-toggle-vis").setAttribute("aria-pressed", String(hidden));
    });
    $("auth-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!tokInput.value.trim()) {
        tokInput.setAttribute("aria-invalid", "true");
        $("auth-error").textContent = "Please enter an access token.";
        $("auth-error").hidden = false;
        tokInput.focus();
        return;
      }
      $("auth-submit").disabled = true;
      try {
        await authenticateWith(
          tokInput.value,
          $("auth-database").value,
          $("auth-remember").checked
        );
      } catch (err) {
        $("auth-error").textContent = err.message;
        $("auth-error").hidden = false;
        tokInput.setAttribute("aria-invalid", "true");
        tokInput.focus();
      } finally {
        $("auth-submit").disabled = false;
      }
    });

    $("signout-btn").addEventListener("click", () => {
      void signOut("Signed out.");
    });
    $("db-select").addEventListener("change", (e) => {
      state.database = e.target.value;
      state.data.collection = null;
      state.schemaSelected = null;
      refreshAll();
    });

    // Desktop rail navigation
    $("desktop-nav").querySelectorAll(".nav-item").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view));
    });

    // Data Explorer
    $("data-new-table-btn").addEventListener("click", openCreateTableDialog);
    $("data-insert-btn").addEventListener("click", () => {
      if (state.data.collection) openRowDialog(state.data.collection, "insert", null);
    });
    $("data-import-btn").addEventListener("click", () => {
      if (state.data.collection) openDdlDialog("bulk_import", { col: state.data.collection });
    });
    $("data-refresh-btn").addEventListener("click", loadDataRows);
    $("data-export-json-btn").addEventListener("click", () => {
      if (!state.data.collection) return;
      const colNames = state.data.columns.map((c) => c.name);
      const objs = state.data.rows.map((r) => {
        const o = {};
        colNames.forEach((cn, i) => { o[cn] = unwrapValue(r[i]); });
        return o;
      });
      downloadFile(`${state.data.collection.name}.json`, "application/json", JSON.stringify(objs, null, 2));
    });
    $("data-export-csv-btn").addEventListener("click", () => {
      if (!state.data.collection) return;
      const colNames = state.data.columns.map((c) => c.name);
      const lines = [colNames.map(csvEscape).join(",")];
      state.data.rows.forEach((r) => {
        lines.push(colNames.map((_, i) => csvEscape(formatCell(r[i]))).join(","));
      });
      downloadFile(`${state.data.collection.name}.csv`, "text/csv", lines.join("\n"));
    });
    $("data-filter-form").addEventListener("submit", (e) => {
      e.preventDefault();
      state.data.where = $("data-where-input").value;
      state.data.sort = $("data-sort-select").value;
      state.data.dir = $("data-dir-select").value;
      state.data.limit = Number($("data-limit-select").value) || 25;
      state.data.offset = 0;
      loadDataRows();
    });
    $("data-filter-clear").addEventListener("click", () => {
      $("data-where-input").value = "";
      state.data.where = "";
      state.data.offset = 0;
      loadDataRows();
    });
    $("data-prev-btn").addEventListener("click", () => {
      state.data.offset = Math.max(0, state.data.offset - state.data.limit);
      loadDataRows();
    });
    $("data-next-btn").addEventListener("click", () => {
      state.data.offset += state.data.limit;
      loadDataRows();
    });

    // Row Dialog
    $("row-cancel-top").addEventListener("click", () => closeTopLayer($("row-dialog")));
    $("row-cancel-btn").addEventListener("click", () => closeTopLayer($("row-dialog")));
    $("row-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      $("row-dialog-error").hidden = true;
      try {
        const sql = state.rowEditContext.compile();
        if (sql.startsWith("--")) {
          closeTopLayer($("row-dialog"));
          return;
        }
        $("row-submit-btn").disabled = true;
        await runSql(sql);
        closeTopLayer($("row-dialog"));
        showToast(state.rowEditContext.mode === "insert" ? "Row inserted" : "Row updated");
        await loadDataRows();
      } catch (err) {
        $("row-dialog-error").textContent = err.message;
        $("row-dialog-error").hidden = false;
      } finally {
        $("row-submit-btn").disabled = false;
      }
    });

    // Schema Designer
    $("schema-new-schema-btn").addEventListener("click", () => openDdlDialog("new_schema"));
    $("schema-drop-schema-btn").addEventListener("click", () => {
      const s = state.activeSchemaFilter;
      if (!s || s === "all" || s === "public") {
        showToast("Select a custom schema pill first to drop it.");
        return;
      }
      openConfirmDialog(
        "Drop Schema",
        `Drop empty schema "${s}"?`,
        `drop schema if exists ${quoteIdent(s)}`,
        async () => {
          await runSql(`drop schema if exists ${quoteIdent(s)}`);
          state.activeSchemaFilter = "all";
          showToast(`Dropped schema ${s}`);
          await refreshAll();
        }
      );
    });
    $("schema-create-table-btn").addEventListener("click", openCreateTableDialog);
    $("schema-create-view-btn").addEventListener("click", () => openDdlDialog("create_view"));
    $("sc-browse-btn").addEventListener("click", () => {
      const col = findCollection(state.schemaSelected?.schema, state.schemaSelected?.name);
      if (col) {
        selectDataCollection(col);
        switchView("data");
      }
    });
    $("sc-query-btn").addEventListener("click", () => {
      const col = findCollection(state.schemaSelected?.schema, state.schemaSelected?.name);
      if (col) {
        activeQueryTab().sql = `${qualifiedTarget(col.schema, col.name)} | take 50`;
        renderQueryConsole();
        switchView("query");
      }
    });
    $("sc-truncate-btn").addEventListener("click", () => {
      const col = findCollection(state.schemaSelected?.schema, state.schemaSelected?.name);
      if (!col) return;
      const sql = `truncate collection ${qualifiedTarget(col.schema, col.name)}`;
      openConfirmDialog("Truncate Collection", `Remove all rows from "${col.name}"?`, sql, async () => {
        await runSql(sql);
        showToast(`Truncated ${col.name}`);
        await refreshAll();
      });
    });
    $("sc-drop-btn").addEventListener("click", () => {
      const col = findCollection(state.schemaSelected?.schema, state.schemaSelected?.name);
      if (!col) return;
      const sql = `drop collection ${qualifiedTarget(col.schema, col.name)}`;
      openConfirmDialog("Drop Collection", `Permanently drop collection "${col.name}" and its indexes?`, sql, async () => {
        await runSql(sql);
        state.schemaSelected = null;
        if (state.data.collection?.name === col.name) state.data.collection = null;
        showToast(`Dropped ${col.name}`);
        await refreshAll();
      });
    });
    $("sc-add-col-btn").addEventListener("click", () => {
      const col = findCollection(state.schemaSelected?.schema, state.schemaSelected?.name);
      if (col) openDdlDialog("add_column", { col });
    });
    $("sc-add-idx-btn").addEventListener("click", () => {
      const col = findCollection(state.schemaSelected?.schema, state.schemaSelected?.name);
      if (col) openDdlDialog("create_index", { col });
    });
    $("sc-copy-ddl-btn").addEventListener("click", () => {
      navigator.clipboard?.writeText($("sc-ddl-pre").textContent);
      showToast("DDL copied");
    });
    $("sv-query-btn").addEventListener("click", () => {
      const sel = state.schemaSelected;
      if (!sel) return;
      activeQueryTab().sql = `${qualifiedTarget(sel.schema, sel.name)} | take 50`;
      renderQueryConsole();
      switchView("query");
    });
    $("sv-refresh-btn").addEventListener("click", async () => {
      const sel = state.schemaSelected;
      if (!sel) return;
      try {
        await runSql(`refresh materialized view ${qualifiedTarget(sel.schema, sel.name)}`);
        showToast(`Refreshed ${sel.name}`);
      } catch (e) {
        showToast(e.message);
      }
    });
    $("sv-drop-btn").addEventListener("click", () => {
      const sel = state.schemaSelected;
      if (!sel) return;
      const v = (state.catalog?.views || []).find((x) => x.schema === sel.schema && x.name === sel.name);
      if (!v) return;
      const stmt = `drop ${v.materialized ? "materialized " : ""}view ${qualifiedTarget(v.schema, v.name)}`;
      openConfirmDialog("Drop View", `Drop view "${v.name}"?`, stmt, async () => {
        await runSql(stmt);
        state.schemaSelected = null;
        showToast(`Dropped ${v.name}`);
        await refreshAll();
      });
    });

    bindTabs('[data-sc-panel]', (btn) => {
      const target = btn.dataset.scPanel;
      ["cols", "idx", "ddl"].forEach((p) => {
        $(`sc-panel-${p}`).hidden = p !== target;
      });
    });

    // Create Table Dialog
    $("ct-cancel-top").addEventListener("click", () => closeTopLayer($("create-table-dialog")));
    $("ct-cancel-btn").addEventListener("click", () => closeTopLayer($("create-table-dialog")));
    $("ct-add-field-btn").addEventListener("click", () => {
      addFieldRow();
      updateCtPreview();
    });
    ["ct-schema", "ct-name", "ct-idx-name", "ct-idx-fields"].forEach((id) => {
      $(id).addEventListener("input", updateCtPreview);
    });
    ["ct-schemaless", "ct-columnar", "ct-idx-kind"].forEach((id) => {
      $(id).addEventListener("change", updateCtPreview);
    });
    $("ct-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      $("ct-error").hidden = true;
      try {
        const sql = compileCtDdl();
        $("ct-submit-btn").disabled = true;
        await runSql(sql);
        const schema = $("ct-schema").value.trim() || "public";
        const name = $("ct-name").value.trim();
        closeTopLayer($("create-table-dialog"));
        state.schemaSelected = { kind: "collection", schema, name };
        showToast(`Created collection ${name}`);
        await refreshAll();
      } catch (err) {
        $("ct-error").textContent = err.message;
        $("ct-error").hidden = false;
      } finally {
        $("ct-submit-btn").disabled = false;
      }
    });

    // Reusable DDL Dialog
    $("ddl-cancel-top").addEventListener("click", () => closeTopLayer($("ddl-dialog")));
    $("ddl-cancel-btn").addEventListener("click", () => closeTopLayer($("ddl-dialog")));
    $("ddl-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      $("ddl-error").hidden = true;
      try {
        const sql = state.ddlContext.compile();
        $("ddl-submit-btn").disabled = true;
        await runSql(sql);
        closeTopLayer($("ddl-dialog"));
        showToast("Statement applied");
        await refreshAll();
      } catch (err) {
        $("ddl-error").textContent = err.message;
        $("ddl-error").hidden = false;
      } finally {
        $("ddl-submit-btn").disabled = false;
      }
    });

    // Confirm Dialog
    $("confirm-cancel-top").addEventListener("click", () => closeTopLayer($("confirm-dialog")));
    $("confirm-cancel-btn").addEventListener("click", () => closeTopLayer($("confirm-dialog")));
    $("confirm-ok-btn").addEventListener("click", async () => {
      if (!state.confirmAction) return;
      $("confirm-ok-btn").disabled = true;
      $("confirm-error").hidden = true;
      try {
        await state.confirmAction();
        closeTopLayer($("confirm-dialog"));
      } catch (err) {
        $("confirm-error").textContent = err.message;
        $("confirm-error").hidden = false;
      } finally {
        $("confirm-ok-btn").disabled = false;
      }
    });

    // Search Workbench
    const sInp = $("search-input");
    sInp.addEventListener("input", () => {
      if (state.search.timer) clearTimeout(state.search.timer);
      $("search-clear-btn").hidden = !sInp.value;
      sInp.parentElement.classList.toggle("has-clear", Boolean(sInp.value));
      state.search.timer = setTimeout(() => {
        fetchSuggestions();
        executeSearch();
      }, 140);
    });
    sInp.addEventListener("keydown", (e) => {
      if (e.isComposing) return;
      const items = $("suggest-list").querySelectorAll(".suggest-item");
      if (!$("suggest-list").hidden && items.length) {
        if (e.key === "ArrowDown") {
          e.preventDefault();
          state.search.suggestIndex = Math.min(items.length - 1, state.search.suggestIndex + 1);
          items.forEach((li, i) => li.setAttribute("aria-selected", String(i === state.search.suggestIndex)));
          return;
        }
        if (e.key === "ArrowUp") {
          e.preventDefault();
          state.search.suggestIndex = Math.max(-1, state.search.suggestIndex - 1);
          items.forEach((li, i) => li.setAttribute("aria-selected", String(i === state.search.suggestIndex)));
          return;
        }
        if (e.key === "Enter" && state.search.suggestIndex >= 0) {
          e.preventDefault();
          applySuggestion(state.search.suggestIndex);
          return;
        }
        if (e.key === "Escape") {
          $("suggest-list").hidden = true;
          sInp.setAttribute("aria-expanded", "false");
        }
      }
    });
    sInp.addEventListener("blur", () => {
      setTimeout(() => {
        $("suggest-list").hidden = true;
        sInp.setAttribute("aria-expanded", "false");
      }, 150);
    });
    $("search-form").addEventListener("submit", (e) => {
      e.preventDefault();
      $("suggest-list").hidden = true;
      executeSearch();
    });
    $("search-clear-btn").addEventListener("click", () => {
      sInp.value = "";
      state.search.selectedCollections = [];
      executeSearch();
      sInp.focus();
    });
    $("tuning-apply-btn").addEventListener("click", executeSearch);
    document.querySelectorAll(".try-query").forEach((btn) => {
      btn.addEventListener("click", () => {
        sInp.value = btn.dataset.q;
        executeSearch();
      });
    });

    // Global `/` shortcut for search view
    document.addEventListener("keydown", (e) => {
      if (
        state.activeView === "search" &&
        e.key === "/" &&
        !/INPUT|TEXTAREA|SELECT/.test(document.activeElement?.tagName || "") &&
        !document.querySelector("dialog[open]")
      ) {
        e.preventDefault();
        sInp.focus();
      }
    });

    // Doc Inspector Modal
    $("doc-close-btn").addEventListener("click", () => closeTopLayer($("doc-dialog")));
    $("doc-open-data-btn").addEventListener("click", () => {
      const hit = state.search.inspectHit;
      closeTopLayer($("doc-dialog"));
      if (hit) {
        const col = findCollection(null, hit.collection);
        if (col) {
          selectDataCollection(col);
          switchView("data");
        }
      }
    });

    // Query Console
    $("query-new-tab-btn").addEventListener("click", () => {
      state.query.nextTabId += 1;
      const id = state.query.nextTabId;
      state.query.tabs.push({
        id,
        title: `Query ${id}`,
        sql: "",
        params: [],
        result: null,
        error: "",
        running: false,
        runningQueryId: null,
        outTab: "table"
      });
      state.query.activeTabId = id;
      renderQueryConsole();
    });
    $("query-sql").addEventListener("keydown", (e) => {
      if (!e.isComposing && (e.ctrlKey || e.metaKey) && e.key === "Enter") {
        e.preventDefault();
        executeQueryTab("run");
      }
    });
    $("query-form").addEventListener("submit", (e) => {
      e.preventDefault();
      executeQueryTab("run");
    });
    $("query-explain-btn").addEventListener("click", () => executeQueryTab("explain"));
    $("query-analyze-btn").addEventListener("click", () => executeQueryTab("analyze"));
    $("query-cancel-btn").addEventListener("click", async () => {
      const tab = activeQueryTab();
      if (tab.runningQueryId) {
        try {
          await api(`/v1/cancel/${tab.runningQueryId}`, { method: "POST" });
          showToast(`Cancelled query ${tab.runningQueryId}`);
        } catch (err) {
          showToast(err.message);
        }
      }
    });
    $("query-params-toggle").addEventListener("click", () => {
      const d = $("query-params-drawer");
      d.hidden = !d.hidden;
      $("query-params-toggle").setAttribute("aria-expanded", String(!d.hidden));
    });
    $("query-add-param-btn").addEventListener("click", () => {
      const tab = activeQueryTab();
      tab.params.push("0");
      renderQueryParams(tab);
    });
    $("query-export-json-btn").addEventListener("click", () => {
      const res = activeQueryTab().result;
      if (res) downloadFile("spydql-result.json", "application/json", JSON.stringify(res, null, 2));
    });
    $("query-export-csv-btn").addEventListener("click", () => {
      const res = activeQueryTab().result;
      if (!res?.columns?.length) return;
      const lines = [res.columns.map((c) => csvEscape(c.name)).join(",")];
      (res.rows || []).forEach((r) => lines.push(r.map((cell) => csvEscape(formatCell(cell))).join(",")));
      downloadFile("spydql-result.csv", "text/csv", lines.join("\n"));
    });
    bindTabs("[data-qview]", (btn) => {
      const tab = activeQueryTab();
      tab.outTab = btn.dataset.qview;
      renderQueryOutput(tab);
    });

    // Menu popover auto-close on item selection
    ["data-actions-popover", "sc-more-popover"].forEach((id) => {
      const panel = $(id);
      if (panel) {
        panel.addEventListener("click", (e) => {
          if (e.target.closest("button")) hidePopoverSafe(panel);
        });
      }
    });

    // Security View
    $("sec-create-role-btn").addEventListener("click", () => openDdlDialog("create_role"));
    $("sec-create-policy-btn").addEventListener("click", () => openDdlDialog("create_collection_policy"));
    $("sec-create-rule-btn").addEventListener("click", () => openDdlDialog("create_global_rule"));
    $("sec-audit-btn").addEventListener("click", () => openDdlDialog("create_audit"));
    $("sec-stats-btn").addEventListener("click", loadSecurityStats);
    bindTabs("[data-sec-panel]", (btn) => {
      const p = btn.dataset.secPanel;
      ["roles", "policies", "rules", "audit"].forEach((k) => {
        $(`sec-panel-${k}`).hidden = k !== p;
      });
      if (p === "audit") loadSecurityStats();
    });

    // Ops View
    $("ops-refresh-btn").addEventListener("click", refreshOpsView);
    $("ops-refresh-select").addEventListener("change", (e) => {
      if (state.ops.intervalId) clearInterval(state.ops.intervalId);
      const ms = Number(e.target.value);
      state.ops.intervalId = ms > 0 ? setInterval(() => {
        if (state.activeView === "ops") refreshOpsView();
      }, ms) : null;
    });
    $("ops-maintain-btn").addEventListener("click", () => {
      openConfirmDialog(
        "Run Storage Maintenance",
        "Run version garbage collection and compaction across collections now?",
        "maintain",
        async () => {
          await runSql("maintain");
          showToast("Maintenance pass completed");
          await refreshOpsView();
        }
      );
    });
    bindTabs("[data-ops-panel]", (btn) => {
      state.ops.activeTab = btn.dataset.opsPanel;
      refreshOpsView();
    });

    // Studio Form Dialog Cancel/Close
    $("sf-cancel-top").addEventListener("click", () => closeTopLayer($("studio-form-dialog")));
    $("sf-cancel-btn").addEventListener("click", () => closeTopLayer($("studio-form-dialog")));

    // Cluster Ops buttons
    $("ops-cluster-node-btn").addEventListener("click", () => openStudioFormDialog(
      "Register Cluster Node",
      [
        { name: "node_id", label: "Node ID", placeholder: "node-2" },
        { name: "http_url", label: "HTTP URL", placeholder: "http://127.0.0.1:18081" },
        { name: "role", label: "Role", type: "select", value: "hybrid", options: [["hybrid", "hybrid"], ["data", "data"], ["coordinator", "coordinator"]] }
      ],
      "Register",
      async (vals) => {
        await api("/v1/cluster/nodes", { method: "POST", body: { node_id: vals.node_id.trim(), http_url: vals.http_url.trim(), role: vals.role } });
        loadClusterOps();
      }
    ));
    $("ops-cluster-shard-btn").addEventListener("click", () => openStudioFormDialog(
      "Create Sharded Collection",
      [
        { name: "collection", label: "Collection Name", placeholder: "orders" },
        { name: "shard_key", label: "Shard Key Field", placeholder: "tenant_id" },
        { name: "strategy", label: "Strategy", type: "select", value: "hash", options: [["hash", "hash"], ["range", "range"]] },
        { name: "shard_count", label: "Shard Count", type: "number", value: "4" }
      ],
      "Create Shards",
      async (vals) => {
        await api("/v1/cluster/shards", {
          method: "POST",
          body: { collection: vals.collection.trim(), shard_key: vals.shard_key.trim(), strategy: vals.strategy, shard_count: Number(vals.shard_count) || 2 }
        });
        loadClusterOps();
      }
    ));
    $("ops-cluster-raft-btn").addEventListener("click", () => openStudioFormDialog(
      "Create Multi-Raft Shard Group",
      [
        { name: "collection", label: "Collection Name", placeholder: "orders" },
        { name: "shard_id", label: "Shard ID", type: "number", value: "0" },
        { name: "peers", label: "Peer Raft IDs (comma-separated)", value: "1" }
      ],
      "Create Raft Group",
      async (vals) => {
        const peers = vals.peers.split(",").map((x) => Number(x.trim())).filter((n) => Number.isFinite(n) && n > 0);
        await api("/v1/cluster/raft/groups", {
          method: "POST",
          body: { collection: vals.collection.trim(), shard_id: Number(vals.shard_id) || 0, peers, campaign: true }
        });
        showToast(`Multi-Raft group created for ${vals.collection.trim()}`);
        loadClusterOps();
      }
    ));
    $("ops-cluster-ccr-sync-btn").addEventListener("click", async () => {
      try {
        await api("/v1/cluster/ccr/sync", { method: "POST" });
        showToast("CCR sync finished");
        loadClusterOps();
      } catch (e) {
        showToast(e.message);
      }
    });
    $("ops-cluster-dr-drill-btn").addEventListener("click", async () => {
      try {
        const res = await api("/v1/cluster/dr/drill", { method: "POST", body: {} });
        showToast(`DR Drill ok=${res.ok}: WAL lag ${res.wal_lag_lsn} LSN, RPO lag ${res.rpo_lag_events}, ${res.rto_ms}ms`);
        loadClusterOps();
      } catch (e) {
        showToast(e.message);
      }
    });
    $("ops-cluster-promote-btn").addEventListener("click", () => openStudioFormDialog(
      "Promote Standby Node",
      [
        { name: "node_id", label: "Promoted Node ID", placeholder: "node-2" },
        { name: "lease_ttl_ms", label: "Primary Lease TTL (ms)", type: "number", value: "15000" }
      ],
      "Promote Standby",
      async (vals) => {
        const res = await api("/v1/replication/promote", {
          method: "POST",
          body: { node_id: vals.node_id.trim(), lease_ttl_ms: Number(vals.lease_ttl_ms) || 15000 }
        });
        showToast(`Promoted at epoch ${res.state?.fencing_epoch ?? "-"}`);
        loadClusterOps();
      }
    ));
    $("ops-cluster-fence-btn").addEventListener("click", () => openStudioFormDialog(
      "Fence Node Epoch",
      [
        { name: "epoch", label: "Minimum Fencing Epoch", type: "number", value: "2" },
        { name: "fenced_by", label: "Fenced By", value: "studio-admin" }
      ],
      "Fence Node",
      async (vals) => {
        const res = await api("/v1/replication/fence", {
          method: "POST",
          body: { epoch: Number(vals.epoch) || 2, fenced_by: vals.fenced_by.trim() || "studio-admin" }
        });
        showToast(`Node fenced at epoch ${res.state?.fencing_epoch ?? vals.epoch}`);
        loadClusterOps();
      }
    ));

    // APM View Events
    $("apm-refresh-btn").addEventListener("click", refreshApmView);
    bindTabs("[data-apm-panel]", (btn) => {
      state.apm.activeTab = btn.dataset.apmPanel;
      refreshApmView();
    });
    $("apm-trace-filter-btn").addEventListener("click", () => loadApmTraces());
    $("apm-profile-load-btn").addEventListener("click", () => loadApmProfiling());
    $("apm-flame-reset-btn").addEventListener("click", () => {
      if (state.apm.flameRoot) {
        state.apm.flameStack = [];
        renderFlameNode(state.apm.flameRoot);
      }
    });
    $("apm-syn-create-btn").addEventListener("click", () => openStudioFormDialog(
      "New Synthetic Monitor",
      [
        { name: "name", label: "Monitor Name", placeholder: "health-check" },
        { name: "kind", label: "Kind", type: "select", value: "http", options: [["http", "HTTP / HTTPS"], ["tcp", "TCP Connect"]] },
        { name: "target", label: "Target URL or host:port", placeholder: "http://127.0.0.1:18080/v1/health" },
        { name: "expected_status", label: "Expected HTTP Status (HTTP only)", type: "number", value: "200" }
      ],
      "Create Monitor",
      async (vals) => {
        await api("/v1/apm/synthetics", {
          method: "POST",
          body: {
            name: vals.name.trim(),
            kind: vals.kind,
            target: vals.target.trim(),
            expected_status: vals.kind === "http" ? Number(vals.expected_status || 200) : null
          }
        });
        loadApmSynthetics();
      }
    ));
    $("apm-syn-run-btn").addEventListener("click", async () => {
      await api("/v1/apm/synthetics/run", { method: "POST", body: {} });
      showToast("Synthetic checks executed");
      loadApmSynthetics();
    });

    // Alerts & SLOs View Events
    $("alerts-refresh-btn").addEventListener("click", refreshAlertsView);
    $("alerts-eval-btn").addEventListener("click", async () => {
      const r = await api("/v1/alerts/evaluate", { method: "POST" });
      showToast(`Evaluated ${(r.evaluated || []).length} rules`);
      refreshAlertsView();
    });
    bindTabs("[data-alerts-panel]", (btn) => {
      state.alerts.activeTab = btn.dataset.alertsPanel;
      refreshAlertsView();
    });
    $("alerts-create-slo-btn").addEventListener("click", () => openStudioFormDialog(
      "Create SLO",
      [
        { name: "name", label: "SLO Name", placeholder: "checkout-availability" },
        { name: "service", label: "Service Name", placeholder: "checkout-svc" },
        { name: "sli_kind", label: "SLI Kind", type: "select", value: "availability", options: [["availability", "Availability (%)"], ["latency", "Latency (ms)"]] },
        { name: "objective_pct", label: "Objective % (e.g. 99.9)", type: "number", value: "99.9" },
        { name: "window_secs", label: "Window (seconds)", type: "number", value: "3600" }
      ],
      "Create SLO",
      async (vals) => {
        await api("/v1/slos", {
          method: "POST",
          body: {
            name: vals.name.trim(),
            service: vals.service.trim(),
            sli_kind: vals.sli_kind,
            objective_pct: Number(vals.objective_pct),
            window_secs: Number(vals.window_secs)
          }
        });
        loadSlos();
      }
    ));
    $("alerts-create-rule-btn").addEventListener("click", () => openStudioFormDialog(
      "Create Alert Rule",
      [
        { name: "name", label: "Rule Name", placeholder: "high-error-rate" },
        { name: "rule_kind", label: "Rule Kind", type: "select", value: "spydql_threshold", options: [["spydql_threshold", "SpydQL Threshold"], ["ml_anomaly", "ML Anomaly (MAD/z-score)"], ["slo_burn_rate", "SLO Burn Rate"]] },
        { name: "query", label: "SpydQL Query", type: "textarea", value: "otel_traces | where status == \"ERROR\" | count" },
        { name: "comparator", label: "Comparator", type: "select", value: "gt", options: [["gt", "> (gt)"], ["gte", ">= (gte)"], ["lt", "< (lt)"], ["lte", "<= (lte)"]] },
        { name: "threshold", label: "Threshold / z-score", type: "number", value: "0" },
        { name: "severity", label: "Severity", type: "select", value: "critical", options: [["critical", "critical"], ["warning", "warning"], ["info", "info"]] }
      ],
      "Create Rule",
      async (vals) => {
        const body = {
          name: vals.name.trim(),
          rule_kind: vals.rule_kind,
          query: vals.query.trim(),
          comparator: vals.comparator,
          threshold: Number(vals.threshold || 0),
          zscore_threshold: vals.rule_kind === "ml_anomaly" ? Number(vals.threshold || 3) : null,
          severity: vals.severity,
          for_secs: 0
        };
        await api("/v1/alerts/rules", { method: "POST", body });
        loadAlertRules();
      }
    ));
    $("alerts-create-ch-btn").addEventListener("click", () => openStudioFormDialog(
      "Add Notification Channel",
      [
        { name: "name", label: "Channel Name", placeholder: "ops-webhook" },
        { name: "kind", label: "Connector Type", type: "select", value: "webhook", options: [["webhook", "Webhook (HMAC-SHA256)"], ["slack", "Slack Block Kit"], ["pagerduty", "PagerDuty Events v2"]] },
        { name: "target_url", label: "Target URL", placeholder: "https://hooks.example.com/..." },
        { name: "secret", label: "Signing Secret or PD Routing Key (optional)", placeholder: "optional secret" }
      ],
      "Save Channel",
      async (vals) => {
        const body = {
          name: vals.name.trim(),
          kind: vals.kind,
          target_url: vals.target_url.trim()
        };
        if (vals.secret.trim()) {
          if (vals.kind === "pagerduty") body.routing_key = vals.secret.trim();
          else body.secret = vals.secret.trim();
        }
        await api("/v1/alerts/channels", { method: "POST", body });
        loadAlertChannels();
      }
    ));
  }

  async function boot() {
    wireEvents();
    initScrollFadeFallbacks();
    checkHealth();
    loadAuthProviders();

    const savedTok = sessionStorage.getItem("spyd_token") || localStorage.getItem("spyd_token") || "";
    const savedDb = sessionStorage.getItem("spyd_database") || localStorage.getItem("spyd_database") || "";
    const remember = Boolean(localStorage.getItem("spyd_token"));
    if (savedTok) {
      $("auth-remember").checked = remember;
      try {
        await authenticateWith(savedTok, savedDb, remember);
        return;
      } catch {
        sessionStorage.removeItem("spyd_token");
        localStorage.removeItem("spyd_token");
      }
    }
    renderQueryConsole();
  }

  boot();
})();
