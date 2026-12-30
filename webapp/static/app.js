const state = {
  view: "dashboard",
  alertsPage: 1,
  selectedAlertId: null,
  charts: {},
  cy: null,
};

const VIEW_TITLES = {
  dashboard: "Dashboard Exécutif",
  alerts: "Centre d'Investigation",
  graph: "Explorateur de Réseau Neo4j",
  simulator: "Simulateur Redpanda & DLQ",
  supervision: "Supervision NoSQL & Benchmarks",
};

function esc(v) {
  return String(v ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function showToast(msg, ok = true) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.className = `fixed bottom-5 right-5 z-50 px-3.5 py-2 rounded-lg border text-xs bg-zinc-900/95 backdrop-blur ${
    ok ? "border-emerald-500/40 text-emerald-300" : "border-rose-500/40 text-rose-300"
  }`;
  el.classList.remove("hidden");
  setTimeout(() => el.classList.add("hidden"), 3500);
}

function statusPill(status) {
  const map = {
    OPEN: "pill-warn",
    INVESTIGATING: "pill-info",
    CONFIRMED_FRAUD: "pill-down",
    FALSE_POSITIVE: "pill-up",
  };
  return `<span class="pill ${map[status] || "pill-muted"}">${esc(status)}</span>`;
}

function scoreBadge(score) {
  const cls = score >= 85 ? "text-rose-400" : score >= 65 ? "text-amber-300" : "text-sky-300";
  return `<span class="font-mono ${cls}">${Number(score).toFixed(0)}</span>`;
}

async function apiGet(url) {
  try {
    const res = await fetch(url);
    const data = await res.json();
    if (!res.ok && data && data.ok === undefined) {
      return { ok: false, error: data.detail || `HTTP ${res.status}` };
    }
    return data;
  } catch (err) {
    return { ok: false, error: String(err) };
  }
}

async function apiPost(url, body) {
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    if (!res.ok && data && data.ok === undefined) {
      return { ok: false, error: data.detail || `HTTP ${res.status}` };
    }
    return data;
  } catch (err) {
    return { ok: false, error: String(err) };
  }
}

function renderHeaderPills(engines) {
  if (!engines) return;
  const labels = [
    ["redpanda", "RP"],
    ["mongodb", "MG"],
    ["cassandra", "CS"],
    ["redis", "RD"],
    ["neo4j", "N4"],
    ["postgres", "PG"],
  ];
  document.getElementById("header-engine-pills").innerHTML = labels
    .map(([k, lbl]) => {
      const info = engines[k] || {};
      const ok = info.ok;
      return `<span class="pill ${ok ? "pill-up" : "pill-down"}" title="${esc(k)}: ${ok ? info.latency_ms + " ms" : "DOWN"}">${lbl}</span>`;
    })
    .join("");
}

function switchView(view) {
  state.view = view;
  setSidebarOpen(false);
  document.getElementById("view-title").textContent = VIEW_TITLES[view] || view;
  document.querySelectorAll(".view-section").forEach((s) => s.classList.add("hidden"));
  document.getElementById(`view-${view}`).classList.remove("hidden");
  document.querySelectorAll("#sidebar-nav .nav-btn").forEach((b) => {
    b.classList.toggle("active", b.dataset.view === view);
  });
  loadActiveView();
}

function setSidebarOpen(open) {
  const sidebar = document.getElementById("app-sidebar");
  const overlay = document.getElementById("sidebar-overlay");
  const toggle = document.getElementById("btn-sidebar");
  sidebar.classList.toggle("open", open);
  overlay.classList.toggle("hidden", !open);
  toggle.setAttribute("aria-expanded", String(open));
}

function loadActiveView() {
  if (state.view === "dashboard") loadDashboard();
  else if (state.view === "alerts") loadAlerts();
  else if (state.view === "graph") loadGraphSamples();
  else if (state.view === "simulator") loadDlq();
  else if (state.view === "supervision") {
    loadSupervision();
    loadBenchmarks();
  }
}

// ---------------------------------------------------------------------------
// VUE 1 : DASHBOARD
// ---------------------------------------------------------------------------
async function loadDashboard() {
  const data = await apiGet("/api/dashboard");
  const k = data.kpis || {};
  renderHeaderPills(data.engines);
  document.getElementById("sidebar-cluster-pill").textContent = `${k.cluster_up ?? 0}/${k.cluster_total ?? 5} UP`;

  const kpis = [
    {
      label: "Transactions (Cassandra)",
      value: k.cassandra_ok ? (k.cassandra_tx_count ?? 0).toLocaleString("fr-FR") : "DOWN",
      sub: k.cassandra_ok ? "TWCS · TTL 90j" : "Moteur indisponible",
      ok: k.cassandra_ok,
    },
    {
      label: "Alertes actives (OPEN)",
      value: k.mongodb_ok ? k.open_alerts : "DOWN",
      sub: k.mongodb_ok ? `sur ${k.total_alerts} alertes MongoDB` : "Replica Set indisponible",
      ok: k.mongodb_ok,
    },
    {
      label: "Score F1 (Benchmark)",
      value: k.f1_score != null ? `${(k.f1_score * 100).toFixed(1)}%` : "n/a",
      sub: k.recall != null ? `Rappel ${(k.recall * 100).toFixed(1)}% · Préc. ${(k.precision * 100).toFixed(1)}%` : "Non mesuré",
      ok: true,
    },
    {
      label: "Latence Redis",
      value: k.redis_ok ? `${k.redis_latency_ms} ms` : "DOWN",
      sub: "Lua atomique + volatile-lru",
      ok: k.redis_ok,
    },
    {
      label: "État du Cluster",
      value: `${k.cluster_up} / ${k.cluster_total}`,
      sub: k.cluster_up === k.cluster_total ? "Tous les moteurs sains" : "Dégradation partielle",
      ok: k.cluster_up === k.cluster_total,
    },
  ];

  document.getElementById("dash-kpis").innerHTML = kpis
    .map(
      (c) => `
      <div class="card p-4">
        <div class="text-[11px] text-zinc-400">${esc(c.label)}</div>
        <div class="mt-1.5 text-xl font-medium tracking-tight ${c.ok ? "text-zinc-100" : "text-rose-400"}">${esc(c.value)}</div>
        <div class="mt-1 text-[11px] text-zinc-500">${esc(c.sub)}</div>
      </div>`
    )
    .join("");

  renderDashCharts(data.charts || {});

  const rows = data.recent_alerts || [];
  document.getElementById("dash-recent-alerts").innerHTML =
    rows.length === 0
      ? `<tr><td colspan="6" class="px-4 py-6 text-center text-zinc-500">Aucune alerte disponible.</td></tr>`
      : rows
          .map((a) => {
            const rules = (a.triggered_rules || []).map((r) => r.rule_code).join(", ");
            const amt = a.transaction_snapshot?.amount ?? 0;
            return `
            <tr class="hover:bg-white/[0.02] cursor-pointer" onclick="openAlertFromDash('${esc(a.alert_id)}')">
              <td class="px-4 py-2.5 font-mono text-sky-300">${esc(a.alert_id)}</td>
              <td class="px-4 py-2.5 font-mono text-zinc-300">${esc(a.account_id)}</td>
              <td class="px-4 py-2.5 text-zinc-400 truncate max-w-[260px]">${esc(rules)}</td>
              <td class="px-4 py-2.5 text-right font-mono">${Number(amt).toFixed(2)} €</td>
              <td class="px-4 py-2.5 text-right">${scoreBadge(a.risk_score)}</td>
              <td class="px-4 py-2.5">${statusPill(a.status)}</td>
            </tr>`;
          })
          .join("");
}

function renderDashCharts(charts) {
  const baseOpts = {
    responsive: true,
    maintainAspectRatio: false,
    plugins: { legend: { display: false } },
    scales: {
      x: { grid: { display: false }, ticks: { color: "#a1a1aa", font: { size: 10 } } },
      y: { grid: { color: "rgba(255,255,255,0.05)" }, ticks: { color: "#a1a1aa", font: { size: 10 } } },
    },
  };

  const makeChart = (id, type, labels, values, colors, extra = {}) => {
    if (state.charts[id]) state.charts[id].destroy();
    const ctx = document.getElementById(id).getContext("2d");
    state.charts[id] = new Chart(ctx, {
      type,
      data: {
        labels,
        datasets: [{ data: values, backgroundColor: colors, borderWidth: 0, borderRadius: type === "bar" ? 4 : 0 }],
      },
      options: { ...baseOpts, ...extra },
    });
  };

  const byRule = charts.by_rule || {};
  makeChart(
    "chart-rules",
    "bar",
    Object.keys(byRule).map((s) => s.replace("_", " ")),
    Object.values(byRule),
    "rgba(56, 189, 248, 0.7)",
    { indexAxis: "y" }
  );

  const byScore = charts.score_distribution || {};
  makeChart(
    "chart-scores",
    "bar",
    Object.keys(byScore),
    Object.values(byScore),
    ["#38bdf8", "#60a5fa", "#fbbf24", "#f97316", "#f43f5e"]
  );

  const byStatus = charts.by_status || {};
  makeChart(
    "chart-status",
    "doughnut",
    Object.keys(byStatus),
    Object.values(byStatus),
    ["#fbbf24", "#38bdf8", "#f43f5e", "#10b981"],
    {
      scales: {},
      cutout: "66%",
      plugins: { legend: { display: true, position: "bottom", labels: { color: "#a1a1aa", boxWidth: 10, font: { size: 11 } } } },
    }
  );
}

function openAlertFromDash(alertId) {
  state.selectedAlertId = alertId;
  switchView("alerts");
}

// ---------------------------------------------------------------------------
// VUE 2 : INVESTIGATION MONGODB
// ---------------------------------------------------------------------------
async function loadAlerts() {
  const status = document.getElementById("f-status").value;
  const rule = document.getElementById("f-rule").value;
  const minScore = document.getElementById("f-min-score").value;
  const search = document.getElementById("f-search").value;

  const qs = new URLSearchParams({ page: String(state.alertsPage), page_size: "12" });
  if (status) qs.set("status", status);
  if (rule) qs.set("rule", rule);
  if (minScore) qs.set("min_score", minScore);
  if (search) qs.set("search", search);

  const res = await apiGet(`/api/alerts?${qs.toString()}`);
  const tbody = document.getElementById("alerts-tbody");
  if (!res.ok) {
    tbody.innerHTML = `<tr><td colspan="5" class="px-4 py-6 text-center text-rose-400">MongoDB indisponible : ${esc(res.error)}</td></tr>`;
    return;
  }

  document.getElementById("alerts-pagination-info").textContent = `Page ${res.page} · ${res.total} résultat(s)`;
  tbody.innerHTML =
    res.items.length === 0
      ? `<tr><td colspan="5" class="px-4 py-6 text-center text-zinc-500">Aucune alerte correspondante.</td></tr>`
      : res.items
          .map((a) => {
            const firstRule = a.triggered_rules?.[0]?.rule_code || "—";
            const active = state.selectedAlertId === a.alert_id ? "bg-sky-500/10" : "";
            return `
            <tr class="hover:bg-white/[0.03] cursor-pointer ${active}" onclick="selectAlert('${esc(a.alert_id)}')">
              <td class="px-3.5 py-2.5 font-mono text-sky-300">${esc(a.alert_id)}</td>
              <td class="px-3.5 py-2.5 font-mono text-zinc-300">${esc(a.account_id)}</td>
              <td class="px-3.5 py-2.5 text-zinc-400">${esc(firstRule)}</td>
              <td class="px-3.5 py-2.5 text-right">${scoreBadge(a.risk_score)}</td>
              <td class="px-3.5 py-2.5">${statusPill(a.status)}</td>
            </tr>`;
          })
          .join("");

  if (state.selectedAlertId) {
    selectAlert(state.selectedAlertId);
  } else if (res.items.length > 0) {
    selectAlert(res.items[0].alert_id);
  }
}

async function selectAlert(alertId) {
  state.selectedAlertId = alertId;
  const pane = document.getElementById("alert-detail-pane");
  const res = await apiGet(`/api/alerts/${encodeURIComponent(alertId)}`);
  if (!res.ok) {
    pane.innerHTML = `<div class="text-xs text-rose-400">${esc(res.error)}</div>`;
    return;
  }
  const a = res.alert;
  const c = res.customer;
  const snap = a.transaction_snapshot || {};
  const redisEv = a.evidence?.redis || {};
  const neoEv = a.evidence?.neo4j || {};

  pane.innerHTML = `
    <div class="space-y-4 text-xs">
      <div class="flex items-start justify-between gap-2 border-b border-zinc-800/80 pb-3">
        <div>
          <div class="font-mono text-sky-300">${esc(a.alert_id)}</div>
          <div class="text-[11px] text-zinc-500 mt-0.5">tx: ${esc(a.tx_id)}</div>
        </div>
        <div class="flex items-center gap-2">
          ${scoreBadge(a.risk_score)}
          ${statusPill(a.status)}
        </div>
      </div>

      <div class="grid grid-cols-2 gap-2.5 bg-[#090b10] p-3 rounded-lg border border-zinc-800/70">
        <div><span class="text-zinc-500">Montant :</span> <span class="font-mono">${Number(snap.amount || 0).toFixed(2)} ${esc(snap.currency || "EUR")}</span></div>
        <div><span class="text-zinc-500">Canal :</span> <span class="font-mono">${esc(snap.channel)}</span></div>
        <div><span class="text-zinc-500">Lieu :</span> ${esc(snap.city)}, ${esc(snap.country)}</div>
        <div><span class="text-zinc-500">Lag :</span> <span class="font-mono">${a.evidence?.pipeline_lag_ms ?? 0} ms</span></div>
      </div>

      <div>
        <div class="text-[11px] text-zinc-400 mb-1.5">Règles déclenchées</div>
        <div class="space-y-1.5">
          ${(a.triggered_rules || [])
            .map(
              (r) => `
              <div class="p-2 rounded bg-zinc-900/60 border border-zinc-800/70 flex justify-between gap-2">
                <div>
                  <div class="font-mono text-zinc-200">${esc(r.rule_code)}</div>
                  <div class="text-[11px] text-zinc-400">${esc(r.description)}</div>
                </div>
                <span class="font-mono text-amber-300 shrink-0">+${r.weight}</span>
              </div>`
            )
            .join("")}
        </div>
      </div>

      ${
        c
          ? `<div class="border-t border-zinc-800/70 pt-3">
              <div class="text-[11px] text-zinc-400 mb-1">Profil KYC embarqué (MongoDB customers)</div>
              <div class="text-zinc-300">${esc(c.full_name)} · <span class="text-zinc-400">${esc(c.email)}</span></div>
              <div class="text-[11px] text-zinc-500 mt-0.5">KYC: ${esc(c.kyc?.status)} (${esc(c.kyc?.id_document_type)}) · Risque: ${esc(c.risk_tier)}</div>
            </div>`
          : ""
      }

      <div class="border-t border-zinc-800/70 pt-3 grid grid-cols-2 gap-2 text-[11px]">
        <div class="p-2.5 rounded bg-[#090b10] border border-zinc-800/70">
          <div class="text-zinc-400 mb-1">Preuves Redis</div>
          <div class="font-mono text-zinc-300">vel_count=${redisEv.vel_count ?? 0} · vel_sum=${redisEv.vel_sum ?? 0}</div>
          <div class="font-mono text-zinc-400">speed=${redisEv.speed_kmh ?? 0} km/h</div>
        </div>
        <div class="p-2.5 rounded bg-[#090b10] border border-zinc-800/70">
          <div class="text-zinc-400 mb-1">Preuves Neo4j</div>
          <div class="font-mono text-zinc-300">ring=${neoEv.circular_ring ? "OUI" : "non"} · prox=${neoEv.blacklist_proximity ? neoEv.blacklist_proximity.hops + " saut(s)" : "non"}</div>
          <button onclick="openAccountInGraph('${esc(a.account_id)}')" class="mt-1 text-sky-400 hover:text-sky-300">Ouvrir dans Neo4j →</button>
        </div>
      </div>

      <div class="border-t border-zinc-800/70 pt-3 space-y-2.5">
        <div class="text-[11px] text-zinc-400">Décision analyste (persistée dans MongoDB)</div>
        <input id="act-comment" type="text" placeholder="Note d'investigation..." class="input-clean w-full" />
        <div class="flex flex-wrap items-center gap-4 text-[11px] text-zinc-400">
          <label class="flex items-center gap-1.5 cursor-pointer"><input id="act-bl-acc" type="checkbox" class="accent-rose-500" />Blacklister compte (Redis + Neo4j)</label>
          <label class="flex items-center gap-1.5 cursor-pointer"><input id="act-bl-dev" type="checkbox" class="accent-rose-500" />Blacklister device</label>
        </div>
        <div class="flex flex-wrap gap-2">
          <button onclick="submitAlertAction('${esc(a.alert_id)}', 'INVESTIGATING')" class="px-2.5 py-1.5 rounded bg-sky-500/15 text-sky-300 border border-sky-500/30 hover:bg-sky-500/25">En cours</button>
          <button onclick="submitAlertAction('${esc(a.alert_id)}', 'CONFIRMED_FRAUD')" class="px-2.5 py-1.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/30 hover:bg-rose-500/25">Confirmer fraude</button>
          <button onclick="submitAlertAction('${esc(a.alert_id)}', 'FALSE_POSITIVE')" class="px-2.5 py-1.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 hover:bg-emerald-500/25">Faux positif</button>
        </div>
      </div>

      <div class="border-t border-zinc-800/70 pt-3">
        <div class="text-[11px] text-zinc-400 mb-1.5">Historique récent (${(a.status_history || []).length})</div>
        <div class="space-y-1 max-h-28 overflow-y-auto text-[11px]">
          ${(a.status_history || [])
            .slice()
            .reverse()
            .map(
              (h) => `<div class="text-zinc-400"><span class="font-mono text-zinc-300">${esc(h.status)}</span> par ${esc(h.changed_by)} — ${esc(h.note)}</div>`
            )
            .join("")}
        </div>
      </div>
    </div>
  `;
}

async function submitAlertAction(alertId, status) {
  const comment = document.getElementById("act-comment")?.value || "";
  const blAcc = document.getElementById("act-bl-acc")?.checked || false;
  const blDev = document.getElementById("act-bl-dev")?.checked || false;

  const res = await apiPost(`/api/alerts/${encodeURIComponent(alertId)}/action`, {
    status,
    analyst: "analyst-web",
    comment,
    blacklist_account: blAcc,
    blacklist_device: blDev,
  });
  if (!res.ok) {
    showToast(`Erreur: ${res.error}`, false);
    return;
  }
  showToast(`Statut mis à jour → ${status} (audit enregistré)`);
  loadAlerts();
}

async function loadAuditLogs() {
  const res = await apiGet("/api/audit-logs?limit=40");
  const tbody = document.getElementById("audit-tbody");
  if (!res.ok) {
    tbody.innerHTML = `<tr><td colspan="5" class="px-4 py-6 text-center text-rose-400">${esc(res.error)}</td></tr>`;
    return;
  }
  tbody.innerHTML = (res.items || [])
    .map(
      (l) => `
      <tr>
        <td class="px-4 py-2 font-mono text-zinc-400">${esc((l.created_at || "").slice(0, 19).replace("T", " "))}</td>
        <td class="px-4 py-2 font-mono text-sky-300">${esc(l.alert_id)}</td>
        <td class="px-4 py-2 font-mono">${esc(l.action)}</td>
        <td class="px-4 py-2 text-zinc-300">${esc(l.actor)}</td>
        <td class="px-4 py-2 text-zinc-400 font-mono truncate max-w-xs">${esc(JSON.stringify(l.details || {}))}</td>
      </tr>`
    )
    .join("");
}

// ---------------------------------------------------------------------------
// VUE 3 : GRAPHE NEO4J
// ---------------------------------------------------------------------------
function openAccountInGraph(accountId) {
  document.getElementById("g-account-input").value = accountId;
  switchView("graph");
  exploreGraph(accountId);
}

async function loadGraphSamples() {
  const res = await apiGet("/api/graph/samples");
  const samples = res.samples || [];
  document.getElementById("graph-samples").innerHTML = samples
    .map(
      (s) => `
      <button onclick="openAccountInGraph('${esc(s.account_id)}')" class="px-2 py-1 rounded border border-zinc-800 bg-zinc-900/60 hover:border-sky-500/40 text-zinc-300">
        <span class="font-mono text-sky-300">${esc(s.account_id)}</span> <span class="text-zinc-500">· ${esc(s.tag)}</span>
      </button>`
    )
    .join("");

  if (!document.getElementById("g-account-input").value && samples.length > 0) {
    document.getElementById("g-account-input").value = samples[0].account_id;
    exploreGraph(samples[0].account_id);
  }
}

async function exploreGraph(accountId) {
  if (!accountId) return;
  const depth = document.getElementById("g-depth").value || 2;
  const res = await apiGet(`/api/graph/${encodeURIComponent(accountId)}?depth=${depth}`);

  document.getElementById("graph-cypher").textContent = res.cypher || "—";
  document.getElementById("graph-timing").textContent = res.ok ? `${res.elapsed_ms} ms` : "ERREUR";

  if (!res.ok) {
    showToast(`Neo4j indisponible : ${res.error}`, false);
    return;
  }

  const colorMap = {
    Account: "#38bdf8",
    Blacklisted: "#f43f5e",
    Device: "#34d399",
    IP: "#fbbf24",
    ProxyIP: "#f97316",
    Merchant: "#a78bfa",
  };

  const elements = [
    ...(res.nodes || []).map((n) => ({
      data: {
        id: n.id,
        label: n.label,
        color: colorMap[n.type] || "#94a3b8",
        border: n.is_root ? "#ffffff" : "#090b10",
        size: n.is_root ? 38 : 28,
        raw: n,
      },
    })),
    ...(res.edges || []).map((e) => ({
      data: {
        id: e.id,
        source: e.source,
        target: e.target,
        label: e.label,
        raw: e,
      },
    })),
  ];

  if (state.cy) state.cy.destroy();
  state.cy = cytoscape({
    container: document.getElementById("cy-container"),
    elements,
    style: [
      {
        selector: "node",
        style: {
          "background-color": "data(color)",
          "border-width": 2,
          "border-color": "data(border)",
          label: "data(label)",
          color: "#e4e4e7",
          "font-size": 10,
          "font-family": "JetBrains Mono, monospace",
          "text-valign": "bottom",
          "text-margin-y": 6,
          width: "data(size)",
          height: "data(size)",
        },
      },
      {
        selector: "edge",
        style: {
          width: 1.5,
          "line-color": "rgba(148, 163, 184, 0.35)",
          "target-arrow-color": "rgba(148, 163, 184, 0.55)",
          "target-arrow-shape": "triangle",
          "curve-style": "bezier",
          label: "data(label)",
          "font-size": 8,
          color: "#94a3b8",
          "text-rotation": "autorotate",
        },
      },
    ],
    layout: { name: "cose", animate: false, nodeRepulsion: 9000, idealEdgeLength: 90 },
  });

  state.cy.on("tap", "node, edge", (evt) => {
    document.getElementById("graph-inspector").textContent = JSON.stringify(evt.target.data("raw"), null, 2);
  });
}

// ---------------------------------------------------------------------------
// VUE 4 : SIMULATEUR REDPANDA
// ---------------------------------------------------------------------------
async function triggerSim(scenario) {
  const payload = {
    scenario,
    account_id: document.getElementById("sim-account").value.trim() || null,
    amount: Number(document.getElementById("sim-amount").value || 120),
    channel: document.getElementById("sim-channel").value,
    city: document.getElementById("sim-city").value,
    auto_process: document.getElementById("sim-auto-process").checked,
  };
  document.getElementById("sim-output").textContent = "Publication dans Redpanda en cours...";
  const res = await apiPost("/api/simulate", payload);
  document.getElementById("sim-output").textContent = JSON.stringify(res, null, 2);
  if (res.ok) {
    showToast(`Publié (${res.published_count} msg) dans ${res.topic}`);
    loadDlq();
  } else {
    showToast(`Erreur: ${res.error}`, false);
  }
}

async function drainPipeline() {
  document.getElementById("sim-output").textContent = "Traitement des messages en attente...";
  const res = await apiPost("/api/pipeline/process", {});
  document.getElementById("sim-output").textContent = JSON.stringify(res, null, 2);
  if (res.ok) {
    showToast("Cycle pipeline terminé");
    loadDlq();
  } else {
    showToast(`Erreur: ${res.error}`, false);
  }
}

async function loadDlq() {
  const res = await apiGet("/api/dlq?limit=10");
  const container = document.getElementById("dlq-list");
  if (!res.ok) {
    container.innerHTML = `<div class="text-rose-400">${esc(res.error)}</div>`;
    return;
  }
  const items = res.items || [];
  container.innerHTML =
    items.length === 0
      ? `<div class="text-zinc-500">Aucun message en DLQ.</div>`
      : items
          .map(
            (m) => `
            <div class="p-2.5 rounded bg-[#090b10] border border-zinc-800/80">
              <div class="text-rose-300">${esc(m.error_type || "ERR")} · ${esc(m.consumer_group || "")} (p${m.source_partition ?? "?"}@${m.source_offset ?? "?"})</div>
              <div class="text-zinc-400 truncate mt-0.5">${esc(m.raw_payload || m.error_message || "")}</div>
            </div>`
          )
          .join("");
}

// ---------------------------------------------------------------------------
// VUE 5 : SUPERVISION & BENCHMARKS
// ---------------------------------------------------------------------------
async function loadSupervision() {
  const sup = await apiGet("/api/supervision");
  const cards = document.getElementById("supervision-cards");

  const rp = sup.redpanda || {};
  const mg = sup.mongodb || {};
  const cs = sup.cassandra || {};
  const rd = sup.redis || {};
  const nj = sup.neo4j || {};
  const pg = sup.postgres || {};

  const rsMembers = (mg.replica_set?.members || [])
    .map((m) => {
      const st = m.stateStr || "?";
      const cls = st === "PRIMARY" ? "pill-up" : st === "SECONDARY" ? "pill-info" : "pill-down";
      return `<div class="flex justify-between items-center py-0.5"><span>${esc(m.name)}</span><span class="pill ${cls}">${esc(st)}</span></div>`;
    })
    .join("");

  const renderCard = (title, ok, lat, bodyHtml) => `
    <div class="card p-4 space-y-2.5">
      <div class="flex items-center justify-between">
        <span class="text-xs font-medium text-zinc-200">${esc(title)}</span>
        <span class="pill ${ok ? "pill-up" : "pill-down"}">${ok ? `UP · ${lat ?? "?"} ms` : "DOWN"}</span>
      </div>
      <div class="text-[11px] text-zinc-400 space-y-1 font-mono">${bodyHtml}</div>
    </div>`;

  cards.innerHTML = [
    renderCard(
      "MongoDB Replica Set (rs0)",
      mg.ok,
      mg.latency_ms,
      mg.ok
        ? `${rsMembers}<div class="pt-1 text-zinc-500">customers=${mg.customers} alerts=${mg.alerts} audit=${mg.audit_logs}</div>`
        : `<div class="text-rose-300">${esc(mg.error || "Injoignable")}</div>`
    ),
    renderCard(
      "Apache Cassandra 5.0",
      cs.ok,
      cs.latency_ms,
      cs.ok
        ? `<div>nœuds=${(cs.nodes || []).length} · v=${esc(cs.version)} · tx=${cs.tx_count ?? 0}</div>` +
          (cs.tables || []).map((t) => `<div class="text-zinc-500">${esc(t.name)} (${esc(t.compaction)}, TTL=${Math.round((t.ttl_seconds || 0) / 86400)}j)</div>`).join("")
        : `<div class="text-rose-300">${esc(cs.error || "Injoignable")}</div>`
    ),
    renderCard(
      "Redis 8 (In-Memory)",
      rd.ok,
      rd.latency_ms,
      rd.ok
        ? `<div>mem=${esc(rd.used_memory_human)} / ${esc(rd.maxmemory_human)}</div>
           <div>policy=${esc(rd.policy)} · evicted=${rd.evicted_keys}</div>
           <div class="text-zinc-500">blacklists: acc=${rd.blacklists?.accounts ?? 0} dev=${rd.blacklists?.devices ?? 0} ip=${rd.blacklists?.ips ?? 0}</div>`
        : `<div class="text-rose-300">${esc(rd.error || "Injoignable")}</div>`
    ),
    renderCard(
      "Neo4j 5.26 (Graphe)",
      nj.ok,
      nj.latency_ms,
      nj.ok
        ? `<div>nœuds=${nj.nodes} · relations=${nj.relationships}</div><div class="text-zinc-500">index-free adjacency actif</div>`
        : `<div class="text-rose-300">${esc(nj.error || "Injoignable")}</div>`
    ),
    renderCard(
      "Redpanda (Event Bus)",
      rp.ok,
      rp.latency_ms,
      rp.ok
        ? `<div>brokers=${rp.brokers}</div><div class="text-zinc-500">topics: ${esc((rp.topics || []).join(", "))}</div>`
        : `<div class="text-rose-300">${esc(rp.error || "Injoignable")}</div>`
    ),
    renderCard(
      "PostgreSQL 17 (Témoin Bench)",
      pg.ok,
      pg.latency_ms,
      pg.ok
        ? `<div>tx=${pg.tx_count}</div><div class="text-zinc-500">Schéma 3NF (benchmarks uniquement)</div>`
        : `<div class="text-zinc-500">Profil benchmark non démarré / DOWN</div>`
    ),
  ].join("");

  document.getElementById("sup-lag-tbody").innerHTML = (rp.consumer_lags || [])
    .map(
      (l) => `
      <tr>
        <td class="py-2 text-zinc-300">${esc(l.group)}</td>
        <td class="py-2 text-zinc-500">${esc(l.topic)}</td>
        <td class="py-2 text-right ${l.lag === 0 ? "text-emerald-400" : "text-amber-300"}">${l.lag ?? "n/a"}</td>
      </tr>`
    )
    .join("");
}

async function loadBenchmarks() {
  const res = await apiGet("/api/benchmarks");
  const s = res.summary || {};
  const tablesDiv = document.getElementById("benchmarks-tables");
  const plotsDiv = document.getElementById("benchmarks-plots");

  if (!res.ok) {
    tablesDiv.innerHTML = `<div class="card p-4 text-xs text-zinc-500">Aucun résultat de benchmark trouvé dans benchmarks/results/.</div>`;
    return;
  }

  const b1 = s.b1_graph_vs_sql?.depths || {};
  const b2 = s.b2_write_throughput || {};
  const b3 = s.b3_velocity_window || {};
  const b4 = s.b4_mongo_indexing || {};

  tablesDiv.innerHTML = `
    <div class="card p-4 text-xs">
      <div class="text-zinc-300 mb-2">Multi-sauts : Neo4j vs PostgreSQL CTE</div>
      <table class="w-full font-mono text-[11px]">
        <thead class="text-zinc-500 border-b border-zinc-800"><tr><th class="text-left py-1">Sauts</th><th class="text-right">Neo4j p95</th><th class="text-right">PG p95</th><th class="text-right">Speedup</th></tr></thead>
        <tbody class="divide-y divide-zinc-800/50">
          ${Object.entries(b1)
            .map(([h, d]) => `<tr><td class="py-1.5">${h} sauts</td><td class="text-right text-sky-300">${d.neo4j.p95_ms} ms</td><td class="text-right">${d.postgres.p95_ms} ms</td><td class="text-right text-emerald-400">${d.speedup_p95}×</td></tr>`)
            .join("")}
        </tbody>
      </table>
    </div>

    <div class="card p-4 text-xs">
      <div class="text-zinc-300 mb-2">Écriture (${b2.tx_count ?? 0} tx) & Vélocité en mémoire</div>
      <table class="w-full font-mono text-[11px]">
        <thead class="text-zinc-500 border-b border-zinc-800"><tr><th class="text-left py-1">Métrique</th><th class="text-right">NoSQL</th><th class="text-right">PostgreSQL</th></tr></thead>
        <tbody class="divide-y divide-zinc-800/50">
          <tr><td class="py-1.5">Débit écriture</td><td class="text-right text-emerald-400">${b2.cassandra?.tx_per_s ?? "—"} tx/s (Cass.)</td><td class="text-right">${b2.postgres?.tx_per_s ?? "—"} tx/s</td></tr>
          <tr><td class="py-1.5">Disque (5k tx)</td><td class="text-right">${b2.cassandra?.disk_mb ?? "—"} Mo</td><td class="text-right">${b2.postgres?.disk_mb ?? "—"} Mo</td></tr>
          <tr><td class="py-1.5">Vélocité p95</td><td class="text-right text-sky-300">${b3.redis_lua?.p95_ms ?? "—"} ms (Redis)</td><td class="text-right">${b3.postgres_btree?.p95_ms ?? "—"} ms</td></tr>
          <tr><td class="py-1.5">Mongo explain</td><td class="text-right text-emerald-400">${b4.partial_index?.total_docs_examined ?? "—"} docs (${b4.partial_index?.index_size_kb ?? "—"} Ko partiel)</td><td class="text-right">${b4.no_index?.total_docs_examined ?? "—"} COLLSCAN</td></tr>
        </tbody>
      </table>
    </div>
  `;

  plotsDiv.innerHTML = (res.plots || [])
    .map(
      (url) => `
      <div class="card p-3">
        <img src="${esc(url)}" alt="${esc(url)}" class="w-full rounded bg-white" loading="lazy" />
      </div>`
    )
    .join("");
}

// ---------------------------------------------------------------------------
// INITIALISATION & ÉVÉNEMENTS
// ---------------------------------------------------------------------------
document.querySelectorAll("#sidebar-nav .nav-btn").forEach((btn) => {
  btn.addEventListener("click", () => switchView(btn.dataset.view));
});
document.getElementById("btn-sidebar").addEventListener("click", () => {
  const isOpen = document.getElementById("btn-sidebar").getAttribute("aria-expanded") === "true";
  setSidebarOpen(!isOpen);
});
document.getElementById("sidebar-overlay").addEventListener("click", () => setSidebarOpen(false));
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") setSidebarOpen(false);
});
document.getElementById("btn-refresh").addEventListener("click", loadActiveView);
document.getElementById("btn-apply-filters").addEventListener("click", () => {
  state.alertsPage = 1;
  state.selectedAlertId = null;
  loadAlerts();
});
document.getElementById("btn-prev-page").addEventListener("click", () => {
  if (state.alertsPage > 1) {
    state.alertsPage--;
    loadAlerts();
  }
});
document.getElementById("btn-next-page").addEventListener("click", () => {
  state.alertsPage++;
  loadAlerts();
});
document.getElementById("tab-alerts-list").addEventListener("click", () => {
  document.getElementById("panel-alerts-grid").classList.remove("hidden");
  document.getElementById("alerts-filters").classList.remove("hidden");
  document.getElementById("panel-audit-logs").classList.add("hidden");
  document.getElementById("tab-alerts-list").className = "px-3 py-1.5 rounded-md bg-zinc-800 text-zinc-100";
  document.getElementById("tab-audit-logs").className = "px-3 py-1.5 rounded-md text-zinc-400 hover:text-zinc-200";
});
document.getElementById("tab-audit-logs").addEventListener("click", () => {
  document.getElementById("panel-alerts-grid").classList.add("hidden");
  document.getElementById("alerts-filters").classList.add("hidden");
  document.getElementById("panel-audit-logs").classList.remove("hidden");
  document.getElementById("tab-audit-logs").className = "px-3 py-1.5 rounded-md bg-zinc-800 text-zinc-100";
  document.getElementById("tab-alerts-list").className = "px-3 py-1.5 rounded-md text-zinc-400 hover:text-zinc-200";
  loadAuditLogs();
});
document.getElementById("btn-graph-load").addEventListener("click", () => {
  exploreGraph(document.getElementById("g-account-input").value.trim());
});
document.getElementById("btn-graph-fit").addEventListener("click", () => {
  if (state.cy) state.cy.fit(undefined, 30);
});
document.getElementById("btn-drain-pipeline").addEventListener("click", drainPipeline);
document.getElementById("btn-reload-dlq").addEventListener("click", loadDlq);

// Chargement initial (supporte ?view=dashboard|alerts|graph|simulator|supervision)
const initView = new URLSearchParams(window.location.search).get("view");
switchView(VIEW_TITLES[initView] ? initView : "dashboard");
