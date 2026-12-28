"use strict";

(() => {
  const VIEW_META = {
    overview: { title: "Overview", subtitle: "Typed, idempotent ELT pipeline over local DuckDB" },
    ingest: { title: "Ingest & Idempotency", subtitle: "SHA-256 content gating, TRY_CAST typing, and reject tables" },
    models: { title: "Model DAG", subtitle: "SQL models in dependency order; --select rebuilds downstream models" },
    quarantine: { title: "Quarantine", subtitle: "Rows breaking quality rules are isolated with reasons, never dropped" },
    checks: { title: "Data Checks", subtitle: "SQL assertions that must return zero offending rows" },
    analytics: { title: "Analytics & Marts", subtitle: "Aggregated borough/hour mart and searchable fact table" },
    runs: { title: "Runs & Retries", subtitle: "Explicit retry budget, exponential backoff, and meta.runs log" },
    sql: { title: "SQL Console", subtitle: "Read-only DuckDB query workbench over main, raw, and meta schemas" },
  };

  const SQL_PRESETS = [
    {
      label: "Reconciliation",
      sql: `SELECT\n  (SELECT count(*) FROM main.stg_trips) AS staged,\n  (SELECT count(*) FROM main.fct_trips) AS clean,\n  (SELECT count(*) FROM main.trips_quarantine) AS quarantined,\n  (SELECT count(*) FROM main.fct_trips) + (SELECT count(*) FROM main.trips_quarantine) AS accounted`,
    },
    {
      label: "Borough Revenue",
      sql: `SELECT\n  pickup_borough,\n  count(*) AS trips,\n  round(sum(total_amount), 2) AS revenue,\n  round(avg(total_amount), 2) AS avg_total,\n  round(avg(duration_minutes), 1) AS avg_min\nFROM main.fct_trips\nGROUP BY 1\nORDER BY revenue DESC`,
    },
    {
      label: "Quarantine Rows",
      sql: `SELECT trip_id, reason, duration_minutes, total_amount, pickup_at\nFROM main.trips_quarantine\nORDER BY reason, trip_id`,
    },
    {
      label: "Top Tipped Trips",
      sql: `SELECT trip_id, pickup_zone, dropoff_zone, fare_amount, tip_amount, total_amount\nFROM main.fct_trips\nORDER BY tip_amount DESC\nLIMIT 15`,
    },
    {
      label: "Load Manifest",
      sql: `SELECT * FROM meta.loads ORDER BY source`,
    },
    {
      label: "Run History",
      sql: `SELECT run_id, task, status, attempts, started_at, ended_at, detail\nFROM meta.runs\nORDER BY ended_at DESC\nLIMIT 25`,
    },
    {
      label: "Tables & Schemas",
      sql: `SELECT table_schema, table_name, table_type\nFROM information_schema.tables\nWHERE table_schema IN ('main', 'raw', 'meta')\nORDER BY 1, 2`,
    },
  ];

  const DEFAULT_TRIP_ROW = {
    VendorID: "1",
    tpep_pickup_datetime: "2020-07-01 00:25:32",
    tpep_dropoff_datetime: "2020-07-01 00:33:39",
    passenger_count: "1",
    trip_distance: "1.5",
    RatecodeID: "1",
    store_and_fwd_flag: "N",
    PULocationID: "238",
    DOLocationID: "75",
    payment_type: "2",
    fare_amount: "8.0",
    extra: "0.5",
    mta_tax: "0.5",
    tip_amount: "0",
    tolls_amount: "0",
    improvement_surcharge: "0.3",
    total_amount: "9.3",
    congestion_surcharge: "0",
  };

  const DEFAULT_ZONE_ROW = {
    locationid: "238",
    borough: "Manhattan",
    zone: "Upper West Side North",
    service_zone: "Yellow Zone",
  };

  const state = {
    view: "overview",
    overview: null,
    sources: null,
    models: null,
    checks: null,
    quarantine: null,
    analytics: null,
    runs: null,
    selectedModel: "fct_trips",
    modelPreview: null,
    lastRebuilt: new Set(),
    activeSource: "trips",
    sourceTab: "clean",
    sourcePreview: null,
    ingestSimSource: "trips",
    ingestSimRow: { ...DEFAULT_TRIP_ROW },
    ingestSimResult: null,
    quarantineFilter: "ALL",
    expandedChecks: new Set(),
    checkSimResult: null,
    tripFilter: { borough: "ALL", hour: "ALL", search: "", sort: "trip_id", dir: "asc", offset: 0, limit: 25 },
    hourlyBorough: "ALL",
    retrySim: { fail_times: 2, retries: 3, backoff_ms: 40, result: null },
    sqlQuery: SQL_PRESETS[1].sql,
    sqlResult: null,
    sqlError: null,
    busy: false,
  };

  // ---------- Utilities ----------
  function esc(val) {
    if (val === null || val === undefined) return "";
    return String(val)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function fmtNum(n) {
    if (n === null || n === undefined || Number.isNaN(Number(n))) return "–";
    return Number(n).toLocaleString("en-US");
  }

  function fmtMoney(n) {
    if (n === null || n === undefined || Number.isNaN(Number(n))) return "–";
    return "$" + Number(n).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  function fmtBytes(bytes) {
    if (!bytes) return "0 B";
    if (bytes < 1024) return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
  }

  function shortSha(sha) {
    if (!sha) return "not loaded";
    return `${sha.slice(0, 12)}…${sha.slice(-6)}`;
  }

  function highlightSql(sql) {
    // Tokenize the raw SQL first so HTML entities from esc() are never matched as numbers/keywords.
    const raw = String(sql || "");
    const tokenRe = /(--[^\n]*)|('(?:''|[^'])*')|\b(SELECT|FROM|WHERE|AS|AND|OR|NOT|IN|ON|LEFT|RIGHT|INNER|OUTER|JOIN|GROUP|BY|ORDER|DESC|ASC|LIMIT|OFFSET|HAVING|CASE|WHEN|THEN|ELSE|END|OVER|CAST|TRY_CAST|CREATE|REPLACE|TABLE|VIEW|UNION|ALL|WITH|DISTINCT|IS|NULL|TRUE|FALSE|ROUND|SUM|AVG|COUNT|MIN|MAX|COALESCE|LOWER|UPPER|DATE_PART|DATE_DIFF|ROW_NUMBER|DESCRIBE|SHOW|SUMMARIZE|EXPLAIN|PRAGMA)\b|\b(\d+(?:\.\d+)?)\b/gi;
    let out = "";
    let last = 0;
    for (const match of raw.matchAll(tokenRe)) {
      const idx = match.index ?? 0;
      if (idx > last) out += esc(raw.slice(last, idx));
      const [full, cmt, str, kw, num] = match;
      if (cmt) out += `<span class="sql-cmt">${esc(cmt)}</span>`;
      else if (str) out += `<span class="sql-str">${esc(str)}</span>`;
      else if (kw) {
        const up = kw.toUpperCase();
        const isFn = ["ROUND", "SUM", "AVG", "COUNT", "MIN", "MAX", "COALESCE", "LOWER", "UPPER", "DATE_PART", "DATE_DIFF", "ROW_NUMBER", "CAST", "TRY_CAST"].includes(up);
        out += `<span class="${isFn ? "sql-fn" : "sql-kw"}">${esc(kw)}</span>`;
      } else if (num) out += `<span class="sql-num">${esc(num)}</span>`;
      else out += esc(full);
      last = idx + full.length;
    }
    if (last < raw.length) out += esc(raw.slice(last));
    return out;
  }

  function toast(msg, kind = "ok") {
    const stack = document.getElementById("toast-stack");
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    el.textContent = msg;
    stack.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.25s";
      setTimeout(() => el.remove(), 260);
    }, 3600);
  }

  async function apiGet(url) {
    const res = await fetch(url, { cache: "no-store" });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
  }

  async function apiPost(url, body = {}) {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
  }

  function renderDataTable(columns, rows, opts = {}) {
    if (!columns || !columns.length) {
      return `<div class="empty-note">No columns returned.</div>`;
    }
    if (!rows || !rows.length) {
      return `<div class="empty-note">${esc(opts.emptyText || "No rows.")}</div>`;
    }
    const isArrayRows = Array.isArray(rows[0]);
    const numericCols = opts.numericCols || new Set(
      columns.filter((col, idx) => {
        for (const r of rows) {
          const v = isArrayRows ? r[idx] : r[col];
          if (v !== null && v !== undefined) return typeof v === "number";
        }
        return false;
      })
    );
    const head = columns
      .map((col) => {
        const cls = numericCols.has(col) ? "num" : "";
        const sortable = opts.onSort ? "sortable" : "";
        let arrow = "";
        if (opts.sortCol === col) arrow = opts.sortDir === "desc" ? " ↓" : " ↑";
        return `<th class="${cls} ${sortable}" ${opts.onSort ? `data-sort="${esc(col)}"` : ""}>${esc(col)}${arrow}</th>`;
      })
      .join("");

    const body = rows
      .map((row) => {
        const cells = columns
          .map((col, idx) => {
            const val = isArrayRows ? row[idx] : row[col];
            const classes = [];
            if (numericCols.has(col)) classes.push("num");
            if (val === null || val === undefined) {
              classes.push("null-val");
              return `<td class="${classes.join(" ")}">NULL</td>`;
            }
            if (opts.cellClass) {
              const extra = opts.cellClass(col, val, row);
              if (extra) classes.push(extra);
            }
            let display = opts.cellFormat ? opts.cellFormat(col, val, row) : esc(val);
            return `<td class="${classes.join(" ")}">${display}</td>`;
          })
          .join("");
        return `<tr>${cells}</tr>`;
      })
      .join("");

    return `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
  }

  // ---------- Theme ----------
  function initTheme() {
    const saved = localStorage.getItem("weft-theme") || "dark";
    document.documentElement.setAttribute("data-theme", saved);
    updateThemeIcon(saved);
  }

  function toggleTheme() {
    const cur = document.documentElement.getAttribute("data-theme") || "dark";
    const next = cur === "dark" ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    localStorage.setItem("weft-theme", next);
    updateThemeIcon(next);
  }

  function updateThemeIcon(theme) {
    const icon = document.getElementById("theme-icon");
    if (theme === "light") {
      icon.innerHTML = `<circle cx="10" cy="10" r="3.8"/><path d="M10 2.3v1.6M10 16.1v1.6M2.3 10h1.6M16.1 10h1.6M4.6 4.6l1.1 1.1M14.3 14.3l1.1 1.1M15.4 4.6l-1.1 1.1M5.7 14.3l-1.1 1.1"/>`;
    } else {
      icon.innerHTML = `<path d="M16.5 11.7A6.8 6.8 0 0 1 8.3 3.5a6.8 6.8 0 1 0 8.2 8.2z"/>`;
    }
  }

  // ---------- Data Loaders ----------
  function updateSidebarBadges() {
    const ov = state.overview;
    if (!ov) return;
    document.getElementById("sidebar-warehouse").textContent = ov.warehouse.split(/[\\/]/).pop() || ov.warehouse;
    document.getElementById("sidebar-warehouse").parentElement.parentElement.title = ov.warehouse;

    const upToDate = (ov.sources || []).filter((s) => s.is_up_to_date).length;
    const badgeIngest = document.getElementById("badge-ingest");
    badgeIngest.textContent = `${upToDate}/${(ov.sources || []).length}`;
    badgeIngest.className = `nav-badge ${upToDate === (ov.sources || []).length ? "ok" : "warn"}`;

    const badgeModels = document.getElementById("badge-models");
    badgeModels.textContent = String((ov.models || []).length);

    const badgeQ = document.getElementById("badge-quarantine");
    const qCount = ov.kpis ? ov.kpis.quarantined_trips : 0;
    badgeQ.textContent = String(qCount);
    badgeQ.className = `nav-badge ${qCount > 0 ? "warn" : "ok"}`;

    const badgeC = document.getElementById("badge-checks");
    const cs = ov.checks_summary || { ok: 0, total: 0, failed: 0 };
    badgeC.textContent = cs.total ? `${cs.ok}/${cs.total}` : "–";
    badgeC.className = `nav-badge ${cs.failed > 0 ? "bad" : cs.total > 0 ? "ok" : ""}`;
  }

  async function refreshAll(silent = false) {
    try {
      state.overview = await apiGet("/api/overview");
      updateSidebarBadges();
      await loadViewData(state.view);
      render();
    } catch (err) {
      if (!silent) toast(`Failed to refresh: ${err.message}`, "bad");
    }
  }

  async function loadViewData(view) {
    if (view === "overview") {
      if (!state.overview) state.overview = await apiGet("/api/overview");
    } else if (view === "ingest") {
      state.sources = await apiGet("/api/sources");
      await loadSourcePreview();
    } else if (view === "models") {
      state.models = await apiGet("/api/models");
      if (!state.models.models.find((m) => m.name === state.selectedModel) && state.models.models.length) {
        state.selectedModel = state.models.models[0].name;
      }
      await loadModelPreview();
    } else if (view === "quarantine") {
      state.quarantine = await apiGet("/api/quarantine");
    } else if (view === "checks") {
      state.checks = await apiGet("/api/checks");
    } else if (view === "analytics") {
      await loadAnalytics();
    } else if (view === "runs") {
      state.runs = await apiGet("/api/runs");
    } else if (view === "sql") {
      if (!state.overview) state.overview = await apiGet("/api/overview");
    }
  }

  async function loadSourcePreview() {
    const tableName = state.sourceTab === "rejected" ? `${state.activeSource}__rejected` : state.activeSource;
    try {
      state.sourcePreview = await apiGet(`/api/table?schema=raw&name=${encodeURIComponent(tableName)}&limit=50`);
    } catch {
      state.sourcePreview = null;
    }
  }

  async function loadModelPreview() {
    const model = (state.models?.models || []).find((m) => m.name === state.selectedModel);
    if (!model || !model.exists) {
      state.modelPreview = null;
      return;
    }
    try {
      state.modelPreview = await apiGet(`/api/table?schema=main&name=${encodeURIComponent(model.name)}&limit=30`);
    } catch {
      state.modelPreview = null;
    }
  }

  async function loadAnalytics() {
    const tf = state.tripFilter;
    const qs = new URLSearchParams({
      borough: tf.borough,
      hour: tf.hour,
      search: tf.search,
      sort: tf.sort,
      dir: tf.dir,
      offset: String(tf.offset),
      limit: String(tf.limit),
    });
    state.analytics = await apiGet(`/api/analytics?${qs.toString()}`);
  }

  function showBanner(kind, html) {
    const el = document.getElementById("run-banner");
    el.className = `run-banner ${kind}`;
    el.innerHTML = `${html}<button class="btn btn-secondary btn-sm" id="banner-dismiss">Dismiss</button>`;
    document.getElementById("banner-dismiss").onclick = () => el.classList.add("hidden");
  }

  async function switchView(view) {
    state.view = view;
    document.querySelectorAll(".nav-item").forEach((b) => {
      b.classList.toggle("active", b.dataset.view === view);
    });
    const meta = VIEW_META[view];
    document.getElementById("page-title").textContent = meta.title;
    document.getElementById("page-subtitle").textContent = meta.subtitle;
    document.getElementById("main-content").innerHTML = `<div class="loading-state">Loading ${esc(meta.title)}…</div>`;
    try {
      await loadViewData(view);
      render();
    } catch (err) {
      document.getElementById("main-content").innerHTML = `<div class="card"><div class="pill bad">Error</div><p>${esc(err.message)}</p></div>`;
    }
  }

  // ---------- Pipeline Actions ----------
  function setBusy(busy) {
    state.busy = busy;
    document.getElementById("btn-run-all").disabled = busy;
    document.getElementById("btn-refresh").disabled = busy;
  }

  async function runPipeline(extraBody = {}) {
    if (state.busy) return;
    setBusy(true);
    const force = document.getElementById("opt-force").checked;
    const retries = Number(document.getElementById("opt-retries").value || 2);
    const btn = document.getElementById("btn-run-all");
    const orig = btn.innerHTML;
    btn.innerHTML = `<span>Running…</span>`;
    try {
      const res = await apiPost("/api/run", { force, retries, ...extraBody });
      if (res.ok) {
        const summary = res.tasks.map((t) => `<span class="pill ok mono">${esc(t.name)} ${t.seconds.toFixed(2)}s (attempts=${t.attempts})</span>`).join(" ");
        const refreshNote = res.raw_reload_full_build ? " · Raw inputs reloaded; all models rebuilt" : "";
        const loadNote = (res.loads || [])
          .map((l) => `${esc(l.source)}: ${l.skipped ? "skipped" : `loaded ${l.loaded}`}`)
          .join(", ");
        showBanner("ok", `<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap"><strong>Pipeline succeeded</strong>${summary}<span class="muted small">${loadNote}${refreshNote}</span></div>`);
        toast("Pipeline completed cleanly", "ok");
      } else {
        showBanner("bad", `<div><strong>Pipeline failed:</strong> <span class="mono small">${esc(res.error)}</span></div>`);
        toast("Pipeline failed — see banner for details", "bad");
      }
      state.lastRebuilt = new Set(res.built || []);
      await refreshAll(true);
    } catch (err) {
      showBanner("bad", `<strong>Error:</strong> ${esc(err.message)}`);
      toast(err.message, "bad");
    } finally {
      btn.innerHTML = orig;
      setBusy(false);
    }
  }

  // ---------- SVG Charts ----------
  function svgHorizontalBars(items, valueKey, labelKey, opts = {}) {
    if (!items || !items.length) return `<div class="empty-note">No data.</div>`;
    const width = 480;
    const rowH = 30;
    const padL = 112;
    const padR = 78;
    const padT = 8;
    const height = padT + items.length * rowH + 8;
    const maxVal = Math.max(...items.map((d) => Number(d[valueKey]) || 0), 1);
    const barW = width - padL - padR;
    const fill = opts.color || "var(--accent)";

    const rows = items
      .map((d, i) => {
        const v = Number(d[valueKey]) || 0;
        const y = padT + i * rowH;
        const w = Math.max(2, (v / maxVal) * barW);
        const label = String(d[labelKey] || "");
        const trunc = label.length > 16 ? label.slice(0, 15) + "…" : label;
        const textVal = opts.format ? opts.format(v) : fmtNum(v);
        return `
          <text x="${padL - 8}" y="${y + 16}" text-anchor="end" font-size="11.5" fill="var(--text-muted)">${esc(trunc)}</text>
          <rect x="${padL}" y="${y + 4}" width="${barW}" height="17" rx="4" fill="var(--bg-input)" />
          <rect x="${padL}" y="${y + 4}" width="${w.toFixed(1)}" height="17" rx="4" fill="${fill}" opacity="0.88">
            <title>${esc(label)}: ${esc(textVal)}</title>
          </rect>
          <text x="${padL + barW + 8}" y="${y + 16}" font-size="11.5" fill="var(--text)" class="mono">${esc(textVal)}</text>
        `;
      })
      .join("");

    return `<svg class="chart-svg" viewBox="0 0 ${width} ${height}" role="img">${rows}</svg>`;
  }

  function svgVerticalBars(items, valueKey, labelKey, opts = {}) {
    if (!items || !items.length) return `<div class="empty-note">No data.</div>`;
    const width = 480;
    const height = 195;
    const padL = 38;
    const padR = 14;
    const padT = 18;
    const padB = 34;
    const plotW = width - padL - padR;
    const plotH = height - padT - padB;
    const maxVal = Math.max(...items.map((d) => Number(d[valueKey]) || 0), 1);
    const step = plotW / items.length;
    const barW = Math.min(48, step * 0.62);
    const fill = opts.color || "var(--accent-blue)";

    const grid = [0, 0.5, 1]
      .map((frac) => {
        const y = padT + plotH - frac * plotH;
        const lv = Math.round(maxVal * frac);
        return `
          <line x1="${padL}" y1="${y.toFixed(1)}" x2="${width - padR}" y2="${y.toFixed(1)}" stroke="var(--border)" stroke-dasharray="${frac === 0 ? "" : "3 3"}" />
          <text x="${padL - 6}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10" fill="var(--text-dim)" class="mono">${esc(opts.axisFormat ? opts.axisFormat(lv) : lv)}</text>
        `;
      })
      .join("");

    const bars = items
      .map((d, i) => {
        const v = Number(d[valueKey]) || 0;
        const bh = Math.max(v > 0 ? 3 : 0, (v / maxVal) * plotH);
        const cx = padL + i * step + step / 2;
        const x = cx - barW / 2;
        const y = padT + plotH - bh;
        const label = opts.labelFormat ? opts.labelFormat(d[labelKey]) : String(d[labelKey]);
        const valText = opts.format ? opts.format(v) : fmtNum(v);
        return `
          <rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${barW.toFixed(1)}" height="${bh.toFixed(1)}" rx="4" fill="${fill}" opacity="0.9">
            <title>${esc(label)}: ${esc(valText)}</title>
          </rect>
          ${v > 0 ? `<text x="${cx.toFixed(1)}" y="${(y - 4).toFixed(1)}" text-anchor="middle" font-size="9.5" fill="var(--text-muted)" class="mono">${esc(opts.topFormat ? opts.topFormat(v) : v)}</text>` : ""}
          <text x="${cx.toFixed(1)}" y="${height - 14}" text-anchor="middle" font-size="10.5" fill="var(--text-dim)">${esc(label)}</text>
        `;
      })
      .join("");

    return `<svg class="chart-svg" viewBox="0 0 ${width} ${height}" role="img">${grid}${bars}</svg>`;
  }

  // ---------- DAG SVG ----------
  function computeLineage(models, targetName) {
    const byName = new Map(models.map((m) => [m.name, m]));
    const upstream = new Set();
    const downstream = new Set();
    if (!byName.has(targetName)) return { upstream, downstream };

    const upStack = [...byName.get(targetName).depends];
    while (upStack.length) {
      const n = upStack.pop();
      if (upstream.has(n) || !byName.has(n)) continue;
      upstream.add(n);
      upStack.push(...byName.get(n).depends);
    }

    const downStack = [...byName.get(targetName).dependents];
    while (downStack.length) {
      const n = downStack.pop();
      if (downstream.has(n) || !byName.has(n)) continue;
      downstream.add(n);
      downStack.push(...byName.get(n).dependents);
    }
    return { upstream, downstream };
  }

  function renderDagSvg(models) {
    if (!models || !models.length) return `<div class="empty-note">No models discovered.</div>`;
    const layers = new Map();
    for (const m of models) {
      if (!layers.has(m.layer)) layers.set(m.layer, []);
      layers.get(m.layer).push(m);
    }
    const maxLayer = Math.max(...layers.keys(), 0);
    const maxRows = Math.max(...Array.from(layers.values(), (arr) => arr.length), 1);

    const nodeW = 148;
    const nodeH = 58;
    const colGap = 40;
    const rowGap = 24;
    const padX = 16;
    const padY = 22;

    const svgW = padX * 2 + (maxLayer + 1) * nodeW + maxLayer * colGap;
    const svgH = padY * 2 + maxRows * nodeH + Math.max(0, maxRows - 1) * rowGap;

    const pos = new Map();
    for (let l = 0; l <= maxLayer; l++) {
      const group = (layers.get(l) || []).slice().sort((a, b) => a.name.localeCompare(b.name));
      const groupH = group.length * nodeH + Math.max(0, group.length - 1) * rowGap;
      const startY = (svgH - groupH) / 2;
      group.forEach((m, idx) => {
        pos.set(m.name, { x: padX + l * (nodeW + colGap), y: startY + idx * (nodeH + rowGap) });
      });
    }

    const { upstream, downstream } = computeLineage(models, state.selectedModel);
    const activeSet = new Set([state.selectedModel, ...upstream, ...downstream]);

    const edges = [];
    for (const m of models) {
      const to = pos.get(m.name);
      if (!to) continue;
      for (const dep of m.depends) {
        const from = pos.get(dep);
        if (!from) continue;
        const x1 = from.x + nodeW;
        const y1 = from.y + nodeH / 2;
        const x2 = to.x;
        const y2 = to.y + nodeH / 2;
        const cx = (x1 + x2) / 2;
        let cls = "dag-edge";
        let marker = "arrow-neutral";
        if (m.name === state.selectedModel || (upstream.has(m.name) && upstream.has(dep))) {
          cls += " upstream";
          marker = "arrow-up";
        } else if (dep === state.selectedModel || (downstream.has(m.name) && downstream.has(dep))) {
          cls += " downstream";
          marker = "arrow-down";
        } else if (state.selectedModel) {
          cls += " dimmed";
        }
        edges.push(`<path class="${cls}" d="M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2 - 2} ${y2}" marker-end="url(#${marker})" />`);
      }
    }

    const nodes = models
      .map((m) => {
        const p = pos.get(m.name);
        if (!p) return "";
        const classes = ["dag-node"];
        if (m.name === state.selectedModel) classes.push("selected");
        else if (upstream.has(m.name)) classes.push("upstream");
        else if (downstream.has(m.name)) classes.push("downstream");
        else if (state.selectedModel) classes.push("dimmed");
        if (state.lastRebuilt.has(m.name)) classes.push("rebuilt");

        let tag = "";
        if (m.name === state.selectedModel) tag = "SELECTED";
        else if (upstream.has(m.name)) tag = "DEPENDS ON";
        else if (downstream.has(m.name)) tag = "DOWNSTREAM";
        else tag = `LAYER ${m.layer}`;

        return `
          <g class="${classes.join(" ")}" data-model="${esc(m.name)}" transform="translate(${p.x}, ${p.y})">
            <rect class="node-box" width="${nodeW}" height="${nodeH}" rx="9" />
            <text x="10" y="17" font-size="8.6" letter-spacing="0.06em" fill="var(--text-dim)" font-weight="600">${esc(tag)}</text>
            <text x="10" y="34" font-size="11.2" fill="var(--text)" font-weight="650" class="mono">${esc(m.name)}</text>
            <text x="10" y="49" font-size="10" fill="var(--text-muted)" class="mono">${m.exists ? `${fmtNum(m.row_count)} rows` : "not built"}</text>
          </g>
        `;
      })
      .join("");

    return `
      <svg class="chart-svg" viewBox="0 0 ${svgW} ${svgH}" style="max-width:100%">
        <defs>
          <marker id="arrow-neutral" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--border-strong)" />
          </marker>
          <marker id="arrow-up" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--accent-blue)" />
          </marker>
          <marker id="arrow-down" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--warn)" />
          </marker>
        </defs>
        ${edges.join("")}
        ${nodes}
      </svg>
    `;
  }

  // ---------- View Renderers ----------
  function renderOverview() {
    const ov = state.overview;
    if (!ov) return `<div class="loading-state">Loading…</div>`;
    const k = ov.kpis;
    const rec = ov.reconciliation;
    const cs = ov.checks_summary;
    const upToDate = ov.sources.filter((s) => s.is_up_to_date).length;
    const cleanPct = rec.staged ? (rec.clean / rec.staged) * 100 : 0;
    const qPct = rec.staged ? (rec.quarantined / rec.staged) * 100 : 0;

    return `
      <!-- Interactive Pipeline Architecture Flow -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">How weft works — live pipeline flow</h2>
            <div class="card-sub">Click any stage to inspect its files, SQL, hashes, or rows</div>
          </div>
          <span class="pill ${rec.has_data ? "ok" : "warn"} mono">${esc(ov.warehouse.split(/[\\/]/).pop())} · ${fmtBytes(ov.warehouse_size_bytes)}</span>
        </div>
        <div class="flow-strip">
          <button class="flow-node" data-jump="ingest">
            <span class="flow-step">1 · Sources</span>
            <span class="flow-name">CSV Files</span>
            <span class="flow-meta mono">${ov.sources.length} sources · ${upToDate}/${ov.sources.length} SHA-256 matched</span>
          </button>
          <div class="flow-arrow" aria-hidden="true">→</div>
          <button class="flow-node" data-jump="ingest">
            <span class="flow-step">2 · Raw Load</span>
            <span class="flow-name">TRY_CAST + Reject</span>
            <span class="flow-meta mono">${fmtNum(k.staged_trips)} trips · ${fmtNum(k.rejected_rows)} rejected</span>
          </button>
          <div class="flow-arrow" aria-hidden="true">→</div>
          <button class="flow-node" data-jump="models">
            <span class="flow-step">3 · Model DAG</span>
            <span class="flow-name">SQL Transforms</span>
            <span class="flow-meta mono">${ov.models.length} models · topo-ordered</span>
          </button>
          <div class="flow-arrow" aria-hidden="true">→</div>
          <button class="flow-node" data-jump="quarantine">
            <span class="flow-step">4 · Quarantine</span>
            <span class="flow-name">Rule Isolation</span>
            <span class="flow-meta mono">${fmtNum(rec.clean)} clean · ${fmtNum(rec.quarantined)} flagged</span>
          </button>
          <div class="flow-arrow" aria-hidden="true">→</div>
          <button class="flow-node" data-jump="checks">
            <span class="flow-step">5 · Data Checks</span>
            <span class="flow-name">Zero-Row SQL</span>
            <span class="flow-meta mono">${cs.ok}/${cs.total} passing</span>
          </button>
        </div>
      </section>

      <!-- KPI Strip -->
      <section class="grid grid-kpis">
        <div class="kpi ok">
          <span class="kpi-label">Clean Trips (fct_trips)</span>
          <span class="kpi-value">${fmtNum(k.clean_trips)}</span>
          <span class="kpi-foot">of ${fmtNum(k.staged_trips)} staged</span>
        </div>
        <div class="kpi accent">
          <span class="kpi-label">Sample Revenue</span>
          <span class="kpi-value">${fmtMoney(k.total_revenue)}</span>
          <span class="kpi-foot">avg ${fmtMoney(k.avg_total)} / trip</span>
        </div>
        <div class="kpi warn">
          <span class="kpi-label">Quarantined Rows</span>
          <span class="kpi-value">${fmtNum(k.quarantined_trips)}</span>
          <span class="kpi-foot">${ov.quarantine_reasons.map((r) => `${r.count} ${r.reason}`).join(" · ") || "none"}</span>
        </div>
        <div class="kpi ${k.rejected_rows > 0 ? "bad" : ""}">
          <span class="kpi-label">Load Rejects</span>
          <span class="kpi-value">${fmtNum(k.rejected_rows)}</span>
          <span class="kpi-foot">raw.*__rejected tables</span>
        </div>
        <div class="kpi">
          <span class="kpi-label">Known Zones</span>
          <span class="kpi-value">${fmtNum(k.zones)}</span>
          <span class="kpi-foot">dim_zones lookup</span>
        </div>
        <div class="kpi ${cs.failed > 0 ? "bad" : "ok"}">
          <span class="kpi-label">Checks Passing</span>
          <span class="kpi-value">${cs.ok}/${cs.total}</span>
          <span class="kpi-foot">${cs.failed ? `${cs.failed} check(s) failing` : "all assertions hold"}</span>
        </div>
      </section>

      <!-- Reconciliation Guarantee -->
      <section class="card">
        <div class="reconcile-eq">
          <div class="eq-group">
            <span class="card-title">Row Reconciliation Guarantee</span>
            <span class="pill ${rec.reconciled ? "ok" : "bad"}">${rec.reconciled ? "Reconciled — zero rows lost" : "Mismatch detected"}</span>
          </div>
          <div class="eq-group mono small">
            <span class="eq-term"><strong>${fmtNum(rec.staged)}</strong> staged</span>
            <span class="dim">=</span>
            <span class="eq-term"><span class="eq-swatch" style="background:var(--ok)"></span><strong>${fmtNum(rec.clean)}</strong> clean</span>
            <span class="dim">+</span>
            <span class="eq-term"><span class="eq-swatch" style="background:var(--warn)"></span><strong>${fmtNum(rec.quarantined)}</strong> quarantined</span>
          </div>
        </div>
        <div class="reconcile-bar" title="Clean ${cleanPct.toFixed(1)}% · Quarantined ${qPct.toFixed(1)}%">
          <div class="reconcile-clean" style="width:${cleanPct.toFixed(2)}%"></div>
          <div class="reconcile-quarantine" style="width:${qPct.toFixed(2)}%"></div>
        </div>
      </section>

      <!-- Two-column summary -->
      <section class="grid grid-2">
        <div class="card">
          <div class="card-header">
            <div>
              <h2 class="card-title">Revenue by Pickup Borough</h2>
              <div class="card-sub">From main.fct_trips (${fmtNum(k.clean_trips)} clean trips)</div>
            </div>
            <button class="btn btn-secondary btn-sm" data-jump="analytics">Open Analytics →</button>
          </div>
          ${svgHorizontalBars(ov.boroughs, "revenue", "borough", { color: "var(--accent)", format: fmtMoney })}
        </div>

        <div class="card">
          <div class="card-header">
            <div>
              <h2 class="card-title">Recent Task Runs</h2>
              <div class="card-sub">Logged in meta.runs with attempt counts</div>
            </div>
            <button class="btn btn-secondary btn-sm" data-jump="runs">View All Runs →</button>
          </div>
          ${renderDataTable(
            ["task", "status", "attempts", "ended_at"],
            ov.recent_runs.slice(0, 6),
            {
              emptyText: "No runs recorded yet. Click Run Pipeline above.",
              cellFormat: (col, val) => {
                if (col === "status") return `<span class="pill ${val === "ok" ? "ok" : "bad"}">${esc(val)}</span>`;
                if (col === "task") return `<span class="mono">${esc(val)}</span>`;
                if (col === "ended_at") return `<span class="mono dim small">${esc(String(val).slice(0, 19))}</span>`;
                return esc(val);
              },
            }
          )}
        </div>
      </section>

      <!-- Checks Quick Status -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">Warehouse Tables &amp; Checks</h2>
            <div class="card-sub">All materialized tables across main, raw, and meta schemas</div>
          </div>
          <button class="btn btn-secondary btn-sm" data-jump="sql">Open SQL Console →</button>
        </div>
        <div class="grid grid-2">
          <div>
            ${renderDataTable(
              ["schema", "name", "rows"],
              ov.tables,
              {
                numericCols: new Set(["rows"]),
                cellFormat: (col, val) => {
                  if (col === "schema") return `<span class="pill neutral mono">${esc(val)}</span>`;
                  if (col === "name") return `<span class="mono">${esc(val)}</span>`;
                  return fmtNum(val);
                },
              }
            )}
          </div>
          <div style="display:flex;flex-direction:column;gap:8px">
            ${(ov.checks || [])
              .map(
                (c) => `
              <div class="row-between" style="padding:7px 10px;border:1px solid var(--border);border-radius:7px;background:var(--bg-input)">
                <div>
                  <div class="mono small"><strong>${esc(c.name)}</strong></div>
                  <div class="dim small">${esc(c.description)}</div>
                </div>
                <span class="pill ${c.ok ? "ok" : "bad"}">${c.ok ? "ok (0 rows)" : `FAILED (${c.failures})`}</span>
              </div>`
              )
              .join("")}
          </div>
        </div>
      </section>
    `;
  }

  function renderIngest() {
    const data = state.sources;
    if (!data) return `<div class="loading-state">Loading sources…</div>`;
    const sources = data.sources || [];
    const active = sources.find((s) => s.table === state.activeSource) || sources[0];

    const sourceCards = sources
      .map(
        (s) => `
      <div class="card" style="${s.table === active.table ? "border-color:var(--accent);" : ""}">
        <div class="card-header">
          <div>
            <h2 class="card-title mono">raw.${esc(s.table)}</h2>
            <div class="card-sub mono small">${esc(s.path)} · ${fmtBytes(s.size_bytes)}</div>
          </div>
          <span class="pill ${s.is_up_to_date ? "ok" : "warn"}">
            ${s.is_up_to_date ? "SHA-256 matched (will skip)" : s.loaded_sha256 ? "Changed (will reload)" : "Not loaded"}
          </span>
        </div>

        <div class="grid grid-2" style="gap:8px">
          <div>
            <div class="dim small">Disk SHA-256</div>
            <div class="sha-box" title="${esc(s.current_sha256 || "")}">${esc(shortSha(s.current_sha256))}</div>
          </div>
          <div>
            <div class="dim small">meta.loads SHA-256</div>
            <div class="sha-box" title="${esc(s.loaded_sha256 || "")}">${esc(shortSha(s.loaded_sha256))}</div>
          </div>
        </div>

        <div class="row-between">
          <div class="small muted mono">
            loaded=<strong>${fmtNum(s.rows_loaded)}</strong> · rejected=<strong>${fmtNum(s.rows_rejected)}</strong>
            ${s.loaded_at ? ` · at ${esc(String(s.loaded_at).slice(0, 19))}` : ""}
          </div>
          <div style="display:flex;gap:6px">
            <button class="btn btn-secondary btn-sm" data-select-source="${esc(s.table)}">Inspect</button>
            <button class="btn btn-secondary btn-sm" data-ingest="${esc(s.table)}" data-force="0">Ingest</button>
            <button class="btn btn-warn btn-sm" data-ingest="${esc(s.table)}" data-force="1">Force Reload</button>
          </div>
        </div>
      </div>`
      )
      .join("");

    const simSourceObj = sources.find((s) => s.table === state.ingestSimSource) || sources[0];
    const simResult = state.ingestSimResult;

    return `
      <div class="row-between">
        <div class="muted small">
          Loading is idempotent by <strong>file SHA-256</strong>, not filename. Clicking <strong>Ingest</strong> on an unchanged file is a no-op; <strong>Force Reload</strong> bypasses the manifest.
        </div>
        <button class="btn btn-primary btn-sm" data-ingest="" data-force="0">Ingest All Sources</button>
      </div>

      <section class="grid grid-2">${sourceCards}</section>

      <!-- Schema + Raw/Rejected Preview -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title mono">Inspecting: raw.${esc(active.table)}${state.sourceTab === "rejected" ? "__rejected" : ""}</h2>
            <div class="card-sub">Every CSV is read as text (all_varchar=true), cast via TRY_CAST, and split into clean vs rejected</div>
          </div>
          <div class="tabs">
            <button class="tab-btn ${state.sourceTab === "clean" ? "active" : ""}" data-source-tab="clean">Clean (${fmtNum(active.raw_count)})</button>
            <button class="tab-btn ${state.sourceTab === "rejected" ? "active" : ""}" data-source-tab="rejected">Rejected (${fmtNum(active.rejected_count)})</button>
            <button class="tab-btn ${state.sourceTab === "schema" ? "active" : ""}" data-source-tab="schema">Schema Rules (${active.columns.length})</button>
          </div>
        </div>
        ${
          state.sourceTab === "schema"
            ? renderDataTable(
                ["name", "type", "required"],
                active.columns,
                {
                  cellFormat: (col, val) => {
                    if (col === "name") return `<span class="mono">${esc(val)}</span>`;
                    if (col === "type") return `<span class="pill blue mono">${esc(val)}</span>`;
                    if (col === "required") return val ? `<span class="pill warn">required</span>` : `<span class="dim small">optional</span>`;
                    return esc(val);
                  },
                }
              )
            : state.sourcePreview
            ? renderDataTable(state.sourcePreview.columns, state.sourcePreview.rows, {
                emptyText:
                  state.sourceTab === "rejected"
                    ? "Zero rejected rows! Every row in the CSV cast cleanly."
                    : "No rows loaded yet.",
                cellClass: (col) => (col === "reject_reason" ? "bad-val" : ""),
              })
            : `<div class="empty-note">Table not created yet. Click Ingest to load it.</div>`
        }
      </section>

      <!-- Live In-Memory Row Cast & Reject Tester -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">TRY_CAST &amp; Rejection Sandbox (in-memory)</h2>
            <div class="card-sub">Test how weft classifies a single CSV row without modifying your warehouse</div>
          </div>
          <div style="display:flex;gap:6px;flex-wrap:wrap">
            <select id="sim-source-select">
              <option value="trips" ${state.ingestSimSource === "trips" ? "selected" : ""}>trips</option>
              <option value="zones" ${state.ingestSimSource === "zones" ? "selected" : ""}>zones</option>
            </select>
            <button class="btn btn-secondary btn-sm" id="sim-preset-bad">Break Timestamp</button>
            <button class="btn btn-secondary btn-sm" id="sim-preset-bad-fare">Break Fare</button>
            <button class="btn btn-secondary btn-sm" id="sim-preset-good">Reset Valid Row</button>
            <button class="btn btn-primary btn-sm" id="sim-run-cast">Test Row</button>
          </div>
        </div>
        <div class="form-grid">
          ${simSourceObj.columns
            .map(
              (c) => `
            <div class="field">
              <label class="mono">${esc(c.name)} ${c.required ? '<span class="req-star" title="required">*</span>' : ""} <span class="dim">(${esc(c.type)})</span></label>
              <input class="input mono" data-sim-col="${esc(c.name)}" value="${esc(state.ingestSimRow[c.name] ?? "")}" />
            </div>`
            )
            .join("")}
        </div>
        ${
          simResult
            ? `
          <div style="margin-top:6px;display:flex;flex-direction:column;gap:8px">
            <div class="row-between" style="padding:10px 12px;border-radius:8px;border:1px solid ${simResult.accepted ? "rgba(52,211,153,0.4)" : "rgba(251,113,133,0.45)"};background:${simResult.accepted ? "var(--ok-soft)" : "var(--bad-soft)"}">
              <div>
                <strong>${simResult.accepted ? "Accepted" : "Rejected"}</strong> →
                <span class="mono">${esc(simResult.destination)}</span>
              </div>
              ${simResult.reject_reason ? `<span class="pill bad mono">reject_reason = ${esc(simResult.reject_reason)}</span>` : `<span class="pill ok">all required columns cast cleanly</span>`}
            </div>
            ${renderDataTable(
              ["column", "type", "required", "raw", "cast"],
              simResult.fields,
              {
                cellClass: (col, val, row) => (col === "cast" && row.cast_failed ? "bad-val" : ""),
                cellFormat: (col, val) => {
                  if (col === "column") return `<span class="mono">${esc(val)}</span>`;
                  if (col === "type") return `<span class="mono small muted">${esc(val)}</span>`;
                  if (col === "required") return val ? `<span class="pill warn">yes</span>` : `<span class="dim">no</span>`;
                  if (val === null || val === undefined || val === "") return `<span class="dim">NULL</span>`;
                  return `<span class="mono">${esc(val)}</span>`;
                },
              }
            )}
          </div>`
            : ""
        }
      </section>
    `;
  }

  function renderModels() {
    const data = state.models;
    if (!data) return `<div class="loading-state">Loading models…</div>`;
    const models = data.models || [];
    const selected = models.find((m) => m.name === state.selectedModel) || models[0];
    const { downstream } = computeLineage(models, selected ? selected.name : "");

    return `
      ${data.error ? `<div class="run-banner bad"><strong>Model graph error:</strong> ${esc(data.error)}</div>` : ""}

      <section class="grid grid-models">
        <div class="card">
          <div class="card-header">
            <div>
              <h2 class="card-title">Dependency Graph (dynamic from models/*.sql)</h2>
              <div class="card-sub">Execution order: <span class="mono">${data.order.map(esc).join(" → ")}</span></div>
            </div>
            <button class="btn btn-secondary btn-sm" id="btn-build-all">Rebuild All</button>
          </div>
          <div class="dag-canvas">${renderDagSvg(models)}</div>
          <div class="legend">
            <span class="legend-item"><span class="legend-dot" style="background:var(--accent)"></span>Selected</span>
            <span class="legend-item"><span class="legend-dot" style="background:var(--accent-blue)"></span>Upstream (existing tables reused)</span>
            <span class="legend-item"><span class="legend-dot" style="background:var(--warn)"></span>Downstream (rebuilt by --select)</span>
            <span class="legend-item"><span class="legend-dot" style="background:var(--ok)"></span>Rebuilt in last run</span>
          </div>
        </div>

        <div class="card">
          ${
            selected
              ? `
            <div class="card-header">
              <div>
                <h2 class="card-title mono">main.${esc(selected.name)}</h2>
                <div class="card-sub">${esc(selected.description || selected.file)}</div>
              </div>
              <button class="btn btn-primary btn-sm" data-build-select="${esc(selected.name)}">
                Build --select ${esc(selected.name)}
              </button>
            </div>
            <div style="display:flex;gap:6px;flex-wrap:wrap">
              <span class="pill ok mono">${fmtNum(selected.row_count)} rows</span>
              <span class="pill neutral mono">layer ${selected.layer}</span>
              <span class="pill blue mono">${downstream.size + 1} model(s) in selection + downstream</span>
            </div>
            <div class="small dim">Missing prerequisites and their dependents are also rebuilt.</div>
            <div class="small">
              <span class="dim">Depends on:</span>
              ${selected.depends.length ? selected.depends.map((d) => `<button class="chip mono" data-pick-model="${esc(d)}">${esc(d)}</button>`).join(" ") : '<span class="muted">raw schema only</span>'}
            </div>
            <div class="small">
              <span class="dim">Feeds into:</span>
              ${selected.dependents.length ? selected.dependents.map((d) => `<button class="chip mono" data-pick-model="${esc(d)}">${esc(d)}</button>`).join(" ") : '<span class="muted">terminal mart</span>'}
            </div>
            <div>
              <div class="dim small" style="margin-bottom:4px">SQL (${esc(selected.file)})</div>
              <pre class="sql-box">${highlightSql(selected.sql)}</pre>
            </div>`
              : `<div class="empty-note">Select a model node to inspect it.</div>`
          }
        </div>
      </section>

      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title mono">Data Preview: main.${esc(selected ? selected.name : "")}</h2>
            <div class="card-sub">${state.modelPreview ? `Showing ${state.modelPreview.rows.length} of ${fmtNum(state.modelPreview.total)} rows` : "Not materialized yet"}</div>
          </div>
          ${selected ? `<button class="btn btn-secondary btn-sm" id="btn-open-model-sql">Query in SQL Console →</button>` : ""}
        </div>
        ${
          state.modelPreview
            ? renderDataTable(state.modelPreview.columns, state.modelPreview.rows)
            : `<div class="empty-note">Table not built yet.</div>`
        }
      </section>
    `;
  }

  function renderQuarantine() {
    const q = state.quarantine;
    if (!q) return `<div class="loading-state">Loading quarantine…</div>`;
    const rec = q.reconciliation;
    const filtered = state.quarantineFilter === "ALL" ? q.rows : q.rows.filter((r) => r.reason === state.quarantineFilter);

    return `
      <section class="card">
        <div class="reconcile-eq">
          <div>
            <h2 class="card-title">Quarantine Instead of Dropping</h2>
            <div class="card-sub">Every trip breaking a rule lands in <span class="mono">main.trips_quarantine</span> with the rule name — never silently removed.</div>
          </div>
          <span class="pill ${rec.reconciled ? "ok" : "bad"} mono">
            staged (${rec.staged}) = clean (${rec.clean}) + quarantined (${rec.quarantined})
          </span>
        </div>
      </section>

      <section class="grid grid-kpis">
        <div class="kpi warn">
          <span class="kpi-label">Total Quarantined</span>
          <span class="kpi-value">${fmtNum(rec.quarantined)}</span>
          <span class="kpi-foot">${rec.staged ? ((rec.quarantined / rec.staged) * 100).toFixed(2) : "0"}% of staged trips</span>
        </div>
        ${q.reasons
          .map(
            (r) => `
          <div class="kpi">
            <span class="kpi-label mono">${esc(r.reason)}</span>
            <span class="kpi-value">${fmtNum(r.count)}</span>
            <span class="kpi-foot">${r.reason === "negative_total" ? "total_amount &lt; 0" : r.reason === "duration_over_six_hours" ? "duration_minutes &gt; 360" : r.reason === "non_positive_duration" ? "duration_minutes &lt;= 0" : "quality rule"}</span>
          </div>`
          )
          .join("")}
      </section>

      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">Quarantined Trips (${fmtNum(filtered.length)})</h2>
            <div class="card-sub">Offending metric cells are highlighted</div>
          </div>
          <div class="filter-row">
            <button class="chip ${state.quarantineFilter === "ALL" ? "active" : ""}" style="${state.quarantineFilter === "ALL" ? "border-color:var(--accent);color:var(--accent);" : ""}" data-q-filter="ALL">All (${q.rows.length})</button>
            ${q.reasons
              .map(
                (r) =>
                  `<button class="chip mono" style="${state.quarantineFilter === r.reason ? "border-color:var(--accent);color:var(--accent);" : ""}" data-q-filter="${esc(r.reason)}">${esc(r.reason)} (${r.count})</button>`
              )
              .join("")}
          </div>
        </div>
        ${renderDataTable(q.columns, filtered, {
          emptyText: "No quarantined rows match this filter.",
          numericCols: new Set(["trip_id", "duration_minutes", "total_amount", "pickup_location_id", "dropoff_location_id"]),
          cellClass: (col, val, row) => {
            if (col === "total_amount" && Number(val) < 0) return "bad-val";
            if (col === "duration_minutes" && (Number(val) > 360 || Number(val) <= 0)) return "warn-val";
            return "";
          },
          cellFormat: (col, val) => {
            if (col === "reason") return `<span class="pill ${val === "negative_total" ? "bad" : "warn"} mono">${esc(val)}</span>`;
            if (col === "total_amount") return fmtMoney(val);
            if (col === "duration_minutes") return `${val}m`;
            return esc(val);
          },
        })}
      </section>

      <section class="card">
        <div class="card-header">
          <h2 class="card-title mono">models/trips_quarantine.sql</h2>
          <span class="card-sub">Exact rule SQL powering this view</span>
        </div>
        <pre class="sql-box">${highlightSql(q.sql)}</pre>
      </section>
    `;
  }

  function renderChecks() {
    const data = state.checks;
    if (!data) return `<div class="loading-state">Running checks…</div>`;
    const list = data.checks || [];
    const passed = list.filter((c) => c.ok).length;
    const sim = state.checkSimResult;

    return `
      <div class="row-between">
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
          <span class="pill ${passed === list.length ? "ok" : "bad"}">${passed}/${list.length} checks passing</span>
          <span class="muted small">Each file in <span class="mono">checks/</span> returns offending rows; zero rows means pass.</span>
        </div>
        <button class="btn btn-primary btn-sm" id="btn-run-checks">Re-run All Checks</button>
      </div>

      <!-- Safe Rollback Sandbox -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">Break-a-Check Sandbox (safe transaction rollback)</h2>
            <div class="card-sub">Temporarily injects a bad row into <span class="mono">main.fct_trips</span>, runs all checks, captures offending rows, then rolls back cleanly</div>
          </div>
          <div style="display:flex;gap:6px;flex-wrap:wrap">
            <button class="btn btn-danger btn-sm" data-sim-check="negative_total">Simulate Negative Total</button>
            <button class="btn btn-warn btn-sm" data-sim-check="unknown_zone">Simulate Unknown Zone</button>
            <button class="btn btn-warn btn-sm" data-sim-check="over_duration">Simulate &gt;6h Duration</button>
          </div>
        </div>
        ${
          sim
            ? `
          <div style="padding:12px;border-radius:8px;border:1px solid rgba(251,113,133,0.45);background:var(--bad-soft);display:flex;flex-direction:column;gap:10px">
            <div class="row-between">
              <div>
                <strong>${esc(sim.label)}</strong> caught by <strong>${sim.failed_count}</strong> check(s)
                <div class="small muted">${esc(sim.summary)}</div>
              </div>
              <span class="pill ok">ROLLED BACK — warehouse untouched</span>
            </div>
            ${sim.failed_checks
              .map(
                (fc) => `
              <div style="background:var(--bg-card);border:1px solid var(--border);border-radius:8px;padding:10px">
                <div class="row-between" style="margin-bottom:6px">
                  <span class="mono"><strong>${esc(fc.name)}</strong> — <span class="muted">${esc(fc.description)}</span></span>
                  <span class="pill bad">${fc.failures} offending row(s)</span>
                </div>
                ${renderDataTable(fc.columns, fc.sample_rows)}
              </div>`
              )
              .join("")}
          </div>`
            : `<div class="muted small">Click a scenario above to see how weft catches broken data and surfaces the exact offending rows.</div>`
        }
      </section>

      <section style="display:flex;flex-direction:column;gap:10px">
        ${list
          .map((c) => {
            const expanded = state.expandedChecks.has(c.name) || !c.ok;
            return `
            <div class="check-card ${c.ok ? "" : "failed"}">
              <button class="check-head" data-toggle-check="${esc(c.name)}">
                <div style="display:flex;flex-direction:column;gap:2px">
                  <span class="mono"><strong>${esc(c.name)}</strong></span>
                  <span class="dim small">${esc(c.description)}</span>
                </div>
                <div style="display:flex;gap:8px;align-items:center">
                  <span class="pill ${c.ok ? "ok" : "bad"}">${c.ok ? "PASS · 0 rows" : c.error ? "ERROR" : `FAILED · ${c.failures} rows`}</span>
                  <span class="dim small">${expanded ? "▾" : "▸"}</span>
                </div>
              </button>
              ${
                expanded
                  ? `
                <div class="check-body">
                  <pre class="sql-box">${highlightSql(c.sql)}</pre>
                  ${c.error ? `<div class="pill bad">${esc(c.error)}</div>` : ""}
                  ${!c.ok && c.sample_rows.length ? `<div><div class="small muted" style="margin-bottom:4px">Offending rows:</div>${renderDataTable(c.columns, c.sample_rows)}</div>` : ""}
                </div>`
                  : ""
              }
            </div>`;
          })
          .join("")}
      </section>
    `;
  }

  function renderAnalytics() {
    const a = state.analytics;
    if (!a || !a.exists) {
      return `<div class="card"><div class="empty-note">Run the pipeline first to build main.fct_trips and main.agg_borough_hourly.</div></div>`;
    }

    const hourlySource =
      state.hourlyBorough === "ALL"
        ? a.hourly
        : a.agg_borough_hourly
            .filter((r) => r.pickup_borough === state.hourlyBorough)
            .map((r) => ({ hour: r.pickup_hour, trips: r.trips, revenue: r.revenue }));

    const tf = state.tripFilter;
    const totalPages = Math.max(1, Math.ceil(a.trips.total / tf.limit));
    const curPage = Math.floor(tf.offset / tf.limit) + 1;

    return `
      <section class="grid grid-2">
        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Trips by Pickup Borough</h2>
            <span class="card-sub">main.fct_trips</span>
          </div>
          ${svgHorizontalBars(a.boroughs, "trips", "borough", { color: "var(--accent-blue)" })}
        </div>

        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Revenue by Pickup Borough</h2>
            <span class="card-sub">main.fct_trips</span>
          </div>
          ${svgHorizontalBars(a.boroughs, "revenue", "borough", { color: "var(--accent)", format: fmtMoney })}
        </div>
      </section>

      <section class="grid grid-3">
        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Hourly Demand</h2>
            <select id="hourly-borough-filter" style="padding:3px 7px;font-size:11.5px">
              <option value="ALL" ${state.hourlyBorough === "ALL" ? "selected" : ""}>All boroughs</option>
              ${a.boroughs.map((b) => `<option value="${esc(b.borough)}" ${state.hourlyBorough === b.borough ? "selected" : ""}>${esc(b.borough)}</option>`).join("")}
            </select>
          </div>
          ${svgVerticalBars(hourlySource, "trips", "hour", { color: "var(--accent)", labelFormat: (h) => `${h}h` })}
        </div>

        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Trip Duration</h2>
            <span class="card-sub">minutes</span>
          </div>
          ${svgVerticalBars(a.duration_hist, "trips", "bucket_label", { color: "var(--accent-blue)" })}
        </div>

        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Total Amount</h2>
            <span class="card-sub">USD</span>
          </div>
          ${svgVerticalBars(a.fare_hist, "trips", "bucket_label", { color: "var(--ok)" })}
        </div>
      </section>

      <section class="grid grid-2">
        <div class="card">
          <div class="card-header">
            <div>
              <h2 class="card-title mono">main.agg_borough_hourly</h2>
              <div class="card-sub">Final mart (${a.agg_borough_hourly.length} rows)</div>
            </div>
          </div>
          ${renderDataTable(
            ["pickup_borough", "pickup_hour", "trips", "revenue", "avg_total", "avg_distance", "avg_minutes"],
            a.agg_borough_hourly,
            {
              numericCols: new Set(["pickup_hour", "trips", "revenue", "avg_total", "avg_distance", "avg_minutes"]),
              cellFormat: (col, val) => {
                if (col === "revenue" || col === "avg_total") return fmtMoney(val);
                if (col === "pickup_hour") return `${val}:00`;
                if (col === "avg_minutes") return `${val}m`;
                if (col === "avg_distance") return `${val} mi`;
                return esc(val);
              },
            }
          )}
        </div>

        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Top 10 Pickup Zones</h2>
            <span class="card-sub">By trip volume</span>
          </div>
          ${svgHorizontalBars(a.top_zones, "trips", "zone", { color: "var(--warn)" })}
        </div>
      </section>

      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title mono">main.fct_trips Explorer</h2>
            <div class="card-sub">${fmtNum(a.trips.total)} matching trips · page ${curPage} of ${totalPages}</div>
          </div>
          <div class="filter-row">
            <input class="input" id="trip-search" placeholder="Search zone or borough…" value="${esc(tf.search)}" style="width:190px" />
            <select id="trip-borough">
              <option value="ALL" ${tf.borough === "ALL" ? "selected" : ""}>All boroughs</option>
              ${a.boroughs.map((b) => `<option value="${esc(b.borough)}" ${tf.borough === b.borough ? "selected" : ""}>${esc(b.borough)}</option>`).join("")}
            </select>
            <select id="trip-hour">
              <option value="ALL" ${tf.hour === "ALL" ? "selected" : ""}>All hours</option>
              ${a.hourly.map((h) => `<option value="${h.hour}" ${String(tf.hour) === String(h.hour) ? "selected" : ""}>${h.hour}:00</option>`).join("")}
            </select>
          </div>
        </div>
        ${renderDataTable(
          ["trip_id", "pickup_at", "pickup_borough", "pickup_zone", "dropoff_zone", "passenger_count", "trip_distance", "duration_minutes", "tip_amount", "total_amount"],
          a.trips.rows,
          {
            numericCols: new Set(["trip_id", "passenger_count", "trip_distance", "duration_minutes", "tip_amount", "total_amount"]),
            sortCol: tf.sort,
            sortDir: tf.dir,
            onSort: true,
            cellFormat: (col, val) => {
              if (col === "tip_amount" || col === "total_amount") return fmtMoney(val);
              if (col === "duration_minutes") return `${val}m`;
              if (col === "trip_distance") return `${val} mi`;
              return esc(val);
            },
          }
        )}
        <div class="row-between">
          <span class="dim small">Click column headers to sort</span>
          <div style="display:flex;gap:6px">
            <button class="btn btn-secondary btn-sm" id="trip-prev" ${tf.offset <= 0 ? "disabled" : ""}>← Prev</button>
            <button class="btn btn-secondary btn-sm" id="trip-next" ${tf.offset + tf.limit >= a.trips.total ? "disabled" : ""}>Next →</button>
          </div>
        </div>
      </section>
    `;
  }

  function renderRuns() {
    const data = state.runs;
    if (!data) return `<div class="loading-state">Loading run history…</div>`;
    const rsim = state.retrySim;

    return `
      <!-- Retry Simulator -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">Retry &amp; Exponential Backoff Simulator (in-memory)</h2>
            <div class="card-sub">Demonstrates <span class="mono">orchestrator.run_tasks()</span> retry policy on a flaky task without touching <span class="mono">weft.duckdb</span></div>
          </div>
          <div class="filter-row">
            <label class="retries-inline"><span>fail</span><input id="rsim-fail" type="number" min="0" max="5" value="${rsim.fail_times}" /></label>
            <label class="retries-inline"><span>retries</span><input id="rsim-retries" type="number" min="0" max="5" value="${rsim.retries}" /></label>
            <label class="retries-inline"><span>backoff ms</span><input id="rsim-backoff" type="number" min="0" max="250" step="10" value="${rsim.backoff_ms}" style="width:48px" /></label>
            <button class="btn btn-primary btn-sm" id="btn-run-rsim">Simulate Flaky Task</button>
          </div>
        </div>
        ${
          rsim.result
            ? `
          <div class="row-between">
            <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
              <span class="pill ${rsim.result.ok ? "ok" : "bad"}">${esc(rsim.result.status)} after ${rsim.result.attempts} attempt(s)</span>
              <span class="mono small muted">${(rsim.result.seconds * 1000).toFixed(0)} ms elapsed</span>
              ${rsim.result.error ? `<span class="small" style="color:var(--bad)">${esc(rsim.result.error)}</span>` : ""}
            </div>
            <span class="pill neutral">isolated :memory: meta.runs</span>
          </div>
          <div class="retry-timeline">
            ${rsim.result.events
              .map(
                (ev) => `
              <div class="retry-event mono">
                <strong>Attempt ${ev.attempt}</strong>
                <span class="pill ${ev.outcome === "ok" ? "ok" : "bad"}">${ev.outcome}</span>
                <span class="dim">+${ev.elapsed_ms}ms</span>
                <span>${esc(ev.message)}${ev.next_backoff_ms > 0 ? ` <span style="color:var(--warn)">→ backoff ${ev.next_backoff_ms}ms</span>` : ""}</span>
              </div>`
              )
              .join("")}
          </div>`
            : `<div class="muted small">Try fail=2, retries=3 to watch recovery, or fail=3, retries=2 to watch a task exhaust its budget and log <span class="mono">status='failed'</span>.</div>`
        }
      </section>

      <!-- Real meta.runs grouped by run_id -->
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">Pipeline Run History (meta.runs)</h2>
            <div class="card-sub">${data.runs.length} recorded run(s) · ${data.rows.length} task entries</div>
          </div>
        </div>
        ${
          data.runs.length
            ? `<div style="display:flex;flex-direction:column;gap:10px">
              ${data.runs
                .map(
                  (g) => `
                <div class="run-group">
                  <div class="run-group-head">
                    <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
                      <span class="pill ${g.status === "ok" ? "ok" : "bad"}">${esc(g.status)}</span>
                      <span class="mono"><strong>${esc(g.run_id)}</strong></span>
                      <span class="dim small mono">${esc(String(g.started_at || "").slice(0, 19))}</span>
                    </div>
                    <span class="mono small muted">${g.total_ms.toFixed(1)} ms total</span>
                  </div>
                  ${renderDataTable(
                    ["task", "status", "attempts", "duration_ms", "detail"],
                    g.tasks,
                    {
                      numericCols: new Set(["attempts", "duration_ms"]),
                      cellFormat: (col, val) => {
                        if (col === "task") return `<span class="mono">${esc(val)}</span>`;
                        if (col === "status") return `<span class="pill ${val === "ok" ? "ok" : "bad"}">${esc(val)}</span>`;
                        if (col === "attempts") return Number(val) > 1 ? `<span class="pill warn">${val}</span>` : esc(val);
                        if (col === "duration_ms") return `${val} ms`;
                        return val ? `<span style="color:var(--bad)" class="small">${esc(val)}</span>` : `<span class="dim">—</span>`;
                      },
                    }
                  )}
                </div>`
                )
                .join("")}
            </div>`
            : `<div class="empty-note">No runs logged yet. Click Run Pipeline to create the first entry.</div>`
        }
      </section>
    `;
  }

  function renderSql() {
    const tables = (state.overview && state.overview.tables) || [];
    const grouped = { main: [], raw: [], meta: [] };
    for (const t of tables) {
      if (!grouped[t.schema]) grouped[t.schema] = [];
      grouped[t.schema].push(t);
    }

    return `
      <section class="grid grid-sql">
        <div class="card" style="align-self:start">
          <h2 class="card-title">Warehouse Browser</h2>
          <div class="schema-list">
            ${Object.entries(grouped)
              .map(
                ([schema, items]) => `
              <div>
                <div class="schema-group-title">${esc(schema)}</div>
                ${items
                  .map(
                    (t) => `
                  <button class="schema-item mono" data-sql-table="${esc(t.schema)}.${esc(t.name)}">
                    <span style="overflow:hidden;text-overflow:ellipsis">${esc(t.name)}</span>
                    <span class="dim small">${fmtNum(t.rows)}</span>
                  </button>`
                  )
                  .join("")}
              </div>`
              )
              .join("")}
          </div>
        </div>

        <div style="display:flex;flex-direction:column;gap:14px;min-width:0">
          <div class="card">
            <div class="card-header">
              <div>
                <h2 class="card-title">Read-Only Query Editor</h2>
                <div class="card-sub">Executes inside a rolled-back transaction (SELECT / WITH / DESCRIBE / SHOW / SUMMARIZE)</div>
              </div>
              <button class="btn btn-primary btn-sm" id="btn-run-sql">Run Query (Ctrl+Enter)</button>
            </div>
            <div class="preset-chips">
              ${SQL_PRESETS.map((p, idx) => `<button class="chip" data-sql-preset="${idx}">${esc(p.label)}</button>`).join("")}
            </div>
            <textarea class="sql-editor" id="sql-editor" spellcheck="false">${esc(state.sqlQuery)}</textarea>
            ${state.sqlError ? `<div class="pill bad" style="align-self:flex-start">${esc(state.sqlError)}</div>` : ""}
          </div>

          <div class="card">
            <div class="card-header">
              <h2 class="card-title">Results</h2>
              ${
                state.sqlResult
                  ? `<span class="mono small muted">${fmtNum(state.sqlResult.row_count)} row(s)${state.sqlResult.truncated ? " (capped at 500)" : ""} · ${state.sqlResult.duration_ms} ms</span>`
                  : `<span class="dim small">No query executed yet</span>`
              }
            </div>
            ${
              state.sqlResult
                ? renderDataTable(state.sqlResult.columns, state.sqlResult.rows, {
                    emptyText: "Query returned 0 rows.",
                  })
                : `<div class="empty-note">Pick a preset or write SQL above, then click Run Query.</div>`
            }
          </div>
        </div>
      </section>
    `;
  }

  // ---------- Main Render + Event Binding ----------
  function render() {
    const main = document.getElementById("main-content");
    if (state.view === "overview") main.innerHTML = renderOverview();
    else if (state.view === "ingest") main.innerHTML = renderIngest();
    else if (state.view === "models") main.innerHTML = renderModels();
    else if (state.view === "quarantine") main.innerHTML = renderQuarantine();
    else if (state.view === "checks") main.innerHTML = renderChecks();
    else if (state.view === "analytics") main.innerHTML = renderAnalytics();
    else if (state.view === "runs") main.innerHTML = renderRuns();
    else if (state.view === "sql") main.innerHTML = renderSql();
    bindViewEvents();
  }

  function bindViewEvents() {
    // Jump buttons
    document.querySelectorAll("[data-jump]").forEach((el) => {
      el.onclick = () => switchView(el.dataset.jump);
    });

    // Ingest view events
    document.querySelectorAll("[data-select-source]").forEach((el) => {
      el.onclick = async () => {
        state.activeSource = el.dataset.selectSource;
        await loadSourcePreview();
        render();
      };
    });
    document.querySelectorAll("[data-source-tab]").forEach((el) => {
      el.onclick = async () => {
        state.sourceTab = el.dataset.sourceTab;
        if (state.sourceTab !== "schema") await loadSourcePreview();
        render();
      };
    });
    document.querySelectorAll("[data-ingest]").forEach((el) => {
      el.onclick = async () => {
        const source = el.dataset.ingest || undefined;
        const force = el.dataset.force === "1";
        try {
          el.disabled = true;
          const res = await apiPost("/api/ingest", { source, force });
          const msg = res.loads
            .map((l) => `${l.source}: ${l.skipped ? "skipped (SHA-256 unchanged)" : `loaded ${l.loaded}, rejected ${l.rejected}`}`)
            .join(" · ");
          toast(msg, res.loads.every((l) => l.skipped) ? "warn" : "ok");
          await refreshAll(true);
        } catch (err) {
          toast(err.message, "bad");
        } finally {
          el.disabled = false;
        }
      };
    });
    const simSrcSel = document.getElementById("sim-source-select");
    if (simSrcSel) {
      simSrcSel.onchange = () => {
        state.ingestSimSource = simSrcSel.value;
        state.ingestSimRow = simSrcSel.value === "trips" ? { ...DEFAULT_TRIP_ROW } : { ...DEFAULT_ZONE_ROW };
        state.ingestSimResult = null;
        render();
      };
    }
    const syncSimInputs = () => {
      document.querySelectorAll("[data-sim-col]").forEach((inp) => {
        state.ingestSimRow[inp.dataset.simCol] = inp.value;
      });
    };
    document.querySelectorAll("[data-sim-col]").forEach((inp) => {
      inp.oninput = () => {
        state.ingestSimRow[inp.dataset.simCol] = inp.value;
      };
    });
    const btnPresetBad = document.getElementById("sim-preset-bad");
    if (btnPresetBad) {
      btnPresetBad.onclick = async () => {
        if (state.ingestSimSource === "trips") {
          state.ingestSimRow = { ...DEFAULT_TRIP_ROW, tpep_pickup_datetime: "not-a-timestamp" };
        } else {
          state.ingestSimRow = { ...DEFAULT_ZONE_ROW, locationid: "abc" };
        }
        state.ingestSimResult = await apiPost("/api/simulate/ingest-row", {
          source: state.ingestSimSource,
          row: state.ingestSimRow,
        });
        render();
      };
    }
    const btnPresetBadFare = document.getElementById("sim-preset-bad-fare");
    if (btnPresetBadFare) {
      btnPresetBadFare.onclick = async () => {
        if (state.ingestSimSource === "trips") {
          state.ingestSimRow = { ...DEFAULT_TRIP_ROW, fare_amount: "free" };
        } else {
          state.ingestSimRow = { ...DEFAULT_ZONE_ROW, borough: "" };
        }
        state.ingestSimResult = await apiPost("/api/simulate/ingest-row", {
          source: state.ingestSimSource,
          row: state.ingestSimRow,
        });
        render();
      };
    }
    const btnPresetGood = document.getElementById("sim-preset-good");
    if (btnPresetGood) {
      btnPresetGood.onclick = async () => {
        state.ingestSimRow = state.ingestSimSource === "trips" ? { ...DEFAULT_TRIP_ROW } : { ...DEFAULT_ZONE_ROW };
        state.ingestSimResult = await apiPost("/api/simulate/ingest-row", {
          source: state.ingestSimSource,
          row: state.ingestSimRow,
        });
        render();
      };
    }
    const btnRunCast = document.getElementById("sim-run-cast");
    if (btnRunCast) {
      btnRunCast.onclick = async () => {
        syncSimInputs();
        try {
          state.ingestSimResult = await apiPost("/api/simulate/ingest-row", {
            source: state.ingestSimSource,
            row: state.ingestSimRow,
          });
          render();
        } catch (err) {
          toast(err.message, "bad");
        }
      };
    }

    // Models view events
    document.querySelectorAll("[data-model]").forEach((el) => {
      el.onclick = async () => {
        state.selectedModel = el.dataset.model;
        await loadModelPreview();
        render();
      };
    });
    document.querySelectorAll("[data-pick-model]").forEach((el) => {
      el.onclick = async () => {
        state.selectedModel = el.dataset.pickModel;
        await loadModelPreview();
        render();
      };
    });
    document.querySelectorAll("[data-build-select]").forEach((el) => {
      el.onclick = async () => {
        const name = el.dataset.buildSelect;
        try {
          el.disabled = true;
          const res = await apiPost("/api/build", { select: [name] });
          state.lastRebuilt = new Set(res.ran.map((r) => r.name));
          toast(`Built ${res.ran.map((r) => r.name).join(" → ")} (${res.seconds}s)`, "ok");
          await refreshAll(true);
        } catch (err) {
          toast(err.message, "bad");
        } finally {
          el.disabled = false;
        }
      };
    });
    const btnBuildAll = document.getElementById("btn-build-all");
    if (btnBuildAll) {
      btnBuildAll.onclick = async () => {
        try {
          btnBuildAll.disabled = true;
          const res = await apiPost("/api/build", {});
          state.lastRebuilt = new Set(res.ran.map((r) => r.name));
          toast(`Rebuilt all ${res.ran.length} models (${res.seconds}s)`, "ok");
          await refreshAll(true);
        } catch (err) {
          toast(err.message, "bad");
        } finally {
          btnBuildAll.disabled = false;
        }
      };
    }
    const btnOpenModelSql = document.getElementById("btn-open-model-sql");
    if (btnOpenModelSql) {
      btnOpenModelSql.onclick = () => {
        state.sqlQuery = `SELECT * FROM main.${state.selectedModel} LIMIT 50`;
        switchView("sql");
      };
    }

    // Quarantine filters
    document.querySelectorAll("[data-q-filter]").forEach((el) => {
      el.onclick = () => {
        state.quarantineFilter = el.dataset.qFilter;
        render();
      };
    });

    // Checks view
    document.querySelectorAll("[data-toggle-check]").forEach((el) => {
      el.onclick = () => {
        const name = el.dataset.toggleCheck;
        if (state.expandedChecks.has(name)) state.expandedChecks.delete(name);
        else state.expandedChecks.add(name);
        render();
      };
    });
    const btnRunChecks = document.getElementById("btn-run-checks");
    if (btnRunChecks) {
      btnRunChecks.onclick = async () => {
        try {
          btnRunChecks.disabled = true;
          const res = await apiPost("/api/check");
          state.checks = { checks: res.checks };
          toast(
            res.ok ? `All ${res.checks.length} checks passed (${res.seconds}s)` : "Some checks failed",
            res.ok ? "ok" : "bad"
          );
          await refreshAll(true);
        } catch (err) {
          toast(err.message, "bad");
        } finally {
          btnRunChecks.disabled = false;
        }
      };
    }
    document.querySelectorAll("[data-sim-check]").forEach((el) => {
      el.onclick = async () => {
        try {
          el.disabled = true;
          state.checkSimResult = await apiPost("/api/simulate/check-break", {
            scenario: el.dataset.simCheck,
          });
          toast(`Simulation caught ${state.checkSimResult.failed_count} check(s) & rolled back`, "warn");
          render();
        } catch (err) {
          toast(err.message, "bad");
        } finally {
          el.disabled = false;
        }
      };
    });

    // Analytics view
    const hbFilter = document.getElementById("hourly-borough-filter");
    if (hbFilter) {
      hbFilter.onchange = () => {
        state.hourlyBorough = hbFilter.value;
        render();
      };
    }
    const tripSearch = document.getElementById("trip-search");
    if (tripSearch) {
      let timer = null;
      tripSearch.oninput = () => {
        clearTimeout(timer);
        timer = setTimeout(async () => {
          state.tripFilter.search = tripSearch.value;
          state.tripFilter.offset = 0;
          await loadAnalytics();
          render();
          const newInput = document.getElementById("trip-search");
          if (newInput) {
            newInput.focus();
            newInput.setSelectionRange(newInput.value.length, newInput.value.length);
          }
        }, 220);
      };
    }
    const tripBorough = document.getElementById("trip-borough");
    if (tripBorough) {
      tripBorough.onchange = async () => {
        state.tripFilter.borough = tripBorough.value;
        state.tripFilter.offset = 0;
        await loadAnalytics();
        render();
      };
    }
    const tripHour = document.getElementById("trip-hour");
    if (tripHour) {
      tripHour.onchange = async () => {
        state.tripFilter.hour = tripHour.value;
        state.tripFilter.offset = 0;
        await loadAnalytics();
        render();
      };
    }
    document.querySelectorAll("th.sortable[data-sort]").forEach((th) => {
      th.onclick = async () => {
        const col = th.dataset.sort;
        if (state.tripFilter.sort === col) {
          state.tripFilter.dir = state.tripFilter.dir === "asc" ? "desc" : "asc";
        } else {
          state.tripFilter.sort = col;
          state.tripFilter.dir = "asc";
        }
        await loadAnalytics();
        render();
      };
    });
    const tripPrev = document.getElementById("trip-prev");
    if (tripPrev) {
      tripPrev.onclick = async () => {
        state.tripFilter.offset = Math.max(0, state.tripFilter.offset - state.tripFilter.limit);
        await loadAnalytics();
        render();
      };
    }
    const tripNext = document.getElementById("trip-next");
    if (tripNext) {
      tripNext.onclick = async () => {
        state.tripFilter.offset += state.tripFilter.limit;
        await loadAnalytics();
        render();
      };
    }

    // Runs & Retries view
    const btnRsim = document.getElementById("btn-run-rsim");
    if (btnRsim) {
      btnRsim.onclick = async () => {
        state.retrySim.fail_times = Number(document.getElementById("rsim-fail").value || 0);
        state.retrySim.retries = Number(document.getElementById("rsim-retries").value || 0);
        state.retrySim.backoff_ms = Number(document.getElementById("rsim-backoff").value || 0);
        try {
          btnRsim.disabled = true;
          state.retrySim.result = await apiPost("/api/simulate/retry", {
            fail_times: state.retrySim.fail_times,
            retries: state.retrySim.retries,
            backoff_ms: state.retrySim.backoff_ms,
          });
          render();
        } catch (err) {
          toast(err.message, "bad");
        } finally {
          btnRsim.disabled = false;
        }
      };
    }

    // SQL view
    const sqlEditor = document.getElementById("sql-editor");
    const runSqlQuery = async () => {
      if (sqlEditor) state.sqlQuery = sqlEditor.value;
      state.sqlError = null;
      try {
        state.sqlResult = await apiPost("/api/query", { sql: state.sqlQuery });
      } catch (err) {
        state.sqlResult = null;
        state.sqlError = err.message;
      }
      render();
    };
    if (sqlEditor) {
      sqlEditor.oninput = () => {
        state.sqlQuery = sqlEditor.value;
      };
      sqlEditor.onkeydown = (e) => {
        if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
          e.preventDefault();
          runSqlQuery();
        }
      };
    }
    const btnRunSql = document.getElementById("btn-run-sql");
    if (btnRunSql) btnRunSql.onclick = runSqlQuery;

    document.querySelectorAll("[data-sql-preset]").forEach((el) => {
      el.onclick = () => {
        state.sqlQuery = SQL_PRESETS[Number(el.dataset.sqlPreset)].sql;
        runSqlQuery();
      };
    });
    document.querySelectorAll("[data-sql-table]").forEach((el) => {
      el.onclick = () => {
        state.sqlQuery = `SELECT * FROM ${el.dataset.sqlTable} LIMIT 50`;
        runSqlQuery();
      };
    });
  }

  // ---------- Bootstrap ----------
  function init() {
    initTheme();
    document.getElementById("theme-toggle").onclick = toggleTheme;
    document.querySelectorAll(".nav-item").forEach((b) => {
      b.onclick = () => switchView(b.dataset.view);
    });
    document.getElementById("btn-refresh").onclick = () => {
      refreshAll();
      toast("Refreshed warehouse state", "ok");
    };
    document.getElementById("btn-run-all").onclick = () => runPipeline();
    refreshAll();
  }

  init();
})();
