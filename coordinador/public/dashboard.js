/* ================================================================
   dashboard.js — coordinator-alex-55222530
   Sincronizado con index.html
   ================================================================ */

let ws             = null;
let reconnectTimer = null;
let isConnected    = false;
let localTasks     = [];  // cache local de tareas

let state = {
  coordinatorId:  "",
  coordinatorUrl: "",
  isLeader:       false,
  leader:         {},
  peers:          [],
  workers:        [],
  tasks:          [],
  totalTimeouts:  0,
  priority:       0,
};

/* ================================================================
   CONEXIÓN WEBSOCKET
   ================================================================ */
function getWsUrl() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  return `${proto}://${location.host}`;
}

function connect() {
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;

  ws = new WebSocket(getWsUrl());

  ws.onopen = () => {
    isConnected = true;
    clearTimeout(reconnectTimer);
    setDot("online", "CONECTADO");
    ws.send(JSON.stringify({ type: "dashboard_connect" }));
    addLog("info", "Dashboard conectado al coordinator");
  };

  ws.onmessage = (event) => {
    let data;
    try { data = JSON.parse(event.data); }
    catch { addLog("err", "JSON invalido recibido"); return; }
    handleMessage(data);
  };

  ws.onclose = () => {
    isConnected = false;
    setDot("offline", "DESCONECTADO");
    addLog("warn", "WS desconectado — reconectando en 3s...");
    reconnectTimer = setTimeout(connect, 3000);
  };

  ws.onerror = () => ws.close();
}

function sendWs(obj) {
  if (!isConnected || !ws || ws.readyState !== WebSocket.OPEN) {
    showToast("Sin conexion con el coordinator", "error");
    return false;
  }
  ws.send(JSON.stringify(obj));
  return true;
}

/* ================================================================
   MANEJADOR DE MENSAJES DEL SERVIDOR
   ================================================================ */
function handleMessage(data) {
  switch (data.type) {

    case "dashboard_update":
      // Merge de tareas con cache local para no perder historial
      if (Array.isArray(data.tasks)) {
        data.tasks.forEach(t => {
          const idx = localTasks.findIndex(lt => lt.taskId === t.taskId);
          if (idx === -1) localTasks.push(t);
          else localTasks[idx] = t;
        });
      }
      state = { ...state, ...data, tasks: localTasks };
      renderAll();
      break;

    case "task_assigned":
      if (data.data?.error) {
        showToast("Tarea rechazada: " + data.data.error, "error");
        addLog("err", "Tarea rechazada: " + data.data.error);
        showTaskFeedback(data.data.error, false);
      } else {
        const msg = `Tarea asignada a ${data.data?.workerId}`;
        showToast(msg, "success");
        addLog("ok", msg + " [" + data.data?.taskId + "]");
        showTaskFeedback(msg, true);
      }
      break;

    case "peer_connecting":
      addLog("info", "Conectando a peer: " + (data.data?.url || "?"));
      break;

    case "error":
      const errMsg = data.data?.message || data.message || "Error desconocido";
      showToast(errMsg, "error");
      addLog("err", errMsg);
      break;

    default:
      break;
  }
}

/* ================================================================
   RENDER COMPLETO
   ================================================================ */
function renderAll() {
  renderLeaderBanner();
  renderMetrics();
  renderPeers();
  renderWorkers();
  renderTasks();
}

/* ── LEADER BANNER ── */
function renderLeaderBanner() {
  const { leader, isLeader, priority } = state;

  setEl("leaderIdText",    leader?.id  || "Sin lider");
  setEl("leaderUrlText",   leader?.url || "—");
  setEl("leaderPriority",  leader?.priority || "—");
  setEl("metricMyPriority", priority || "—");

  const badge = document.getElementById("modeBadge");
  if (badge) {
    if (isLeader) {
      badge.textContent = "LIDER";
      badge.className   = "mode-badge is-leader";
    } else {
      badge.textContent = "BACKUP";
      badge.className   = "mode-badge is-backup";
    }
  }
}

/* ── METRICAS ── */
function renderMetrics() {
  const { peers, workers, tasks, totalTimeouts } = state;

  const activeWorkers = (workers || []).filter(w => w.alive).length;

  setEl("metricPeers",     (peers   || []).length);
  setEl("metricWorkers",   activeWorkers);
  setEl("metricTasks",     (tasks   || []).length);
  setEl("metricTimeouts",  totalTimeouts || 0);
  setEl("metricTimestamp", new Date().toLocaleTimeString());

  const peerBadge   = document.getElementById("peerCount");
  const workerBadge = document.getElementById("workerCount");
  if (peerBadge)   peerBadge.textContent   = `${(peers   || []).length} peers`;
  if (workerBadge) workerBadge.textContent = `${(workers || []).length} workers`;
}

/* ── PEERS ── */
function renderPeers() {
  const tbody = document.getElementById("peersTable");
  if (!tbody) return;

  const { peers, leader } = state;

  if (!peers || peers.length === 0) {
    tbody.innerHTML = `<tr class="empty-row"><td colspan="3">// Sin peers conectados</td></tr>`;
    return;
  }

  tbody.innerHTML = peers.map(p => {
    const isThisLeader = leader?.id === p.id;
    const leaderBadge  = isThisLeader
      ? `&nbsp;<span class="badge badge-yellow">LIDER</span>` : "";
    const statusHtml   = p.alive
      ? `<span class="pdot alive"></span><span class="badge badge-green">VIVO</span>`
      : `<span class="pdot dead"></span><span class="badge badge-red">CAIDO</span>`;

    return `
      <tr>
        <td><span class="td-mono">${p.id}</span>${leaderBadge}</td>
        <td><a href="${p.url}" target="_blank"
               style="color:var(--accent-warm);font-family:var(--font-mono);font-size:0.75rem;text-decoration:none;">
             ${p.url || "—"}</a></td>
        <td>${statusHtml}</td>
      </tr>`;
  }).join("");
}

/* ── WORKERS ── */
function renderWorkers() {
  const tbody = document.getElementById("workersTable");
  if (!tbody) return;

  const { workers } = state;

  if (!workers || workers.length === 0) {
    tbody.innerHTML = `<tr class="empty-row"><td colspan="6">// Esperando workers...</td></tr>`;
    return;
  }

  tbody.innerHTML = workers.map(w => {
    const load   = Math.round((w.load || 0) * 100);
    const isHigh = load > 70;

    const loadColor = isHigh
      ? "background:linear-gradient(90deg,var(--accent-warm),#ef4444)"
      : "background:linear-gradient(90deg,var(--accent-hot),var(--accent-warm))";

    const statusHtml = w.alive
      ? `<span class="pdot alive"></span><span class="badge badge-green">ACTIVO</span>`
      : `<span class="pdot dead"></span><span class="badge badge-red">TIMEOUT</span>`;

    const capsHtml = (w.capabilities || []).length > 0
      ? w.capabilities.map(c => `<span class="cap-tag">${c}</span>`).join(" ")
      : `<span style="color:var(--text-muted)">—</span>`;

    const loadHtml = `
      <div class="load-bar-wrap">
        <div class="load-bar"><div class="load-fill" style="width:${load}%;${loadColor}"></div></div>
        <span class="load-val">${load}%</span>
      </div>`;

    return `
      <tr>
        <td><span class="td-mono">${w.id}</span></td>
        <td><a href="${w.url || "#"}" target="_blank"
               style="color:var(--accent-warm);font-family:var(--font-mono);font-size:0.72rem;text-decoration:none;">
             ${w.url || "—"}</a></td>
        <td><div class="caps-wrap">${capsHtml}</div></td>
        <td>${loadHtml}</td>
        <td><span class="td-mono">${w.pulseCount || 0}</span></td>
        <td>${statusHtml}</td>
      </tr>`;
  }).join("");
}

/* ── TAREAS ── */
function renderTasks() {
  const tbody = document.getElementById("tasksTable");
  if (!tbody) return;

  const tasks = state.tasks || [];

  if (tasks.length === 0) {
    tbody.innerHTML = `<tr class="empty-row"><td colspan="4">// Sin tareas</td></tr>`;
    return;
  }

  tbody.innerHTML = [...tasks].reverse().slice(0, 30).map(t => {
    const statusBadge =
      t.status === "ok"    ? `<span class="badge badge-green">OK</span>` :
      t.status === "error" ? `<span class="badge badge-red">ERROR</span>` :
                             `<span class="badge badge-yellow">PENDIENTE</span>`;
    return `
      <tr>
        <td><span class="td-mono" style="font-size:0.72rem;color:var(--text-muted);">${(t.taskId||"").slice(5,25)}</span></td>
        <td><span class="badge badge-orange">${t.type || "—"}</span></td>
        <td><span class="td-mono" style="font-size:0.75rem;">${(t.workerId||"—").slice(0,22)}</span></td>
        <td>${statusBadge}</td>
      </tr>`;
  }).join("");
}

/* ================================================================
   ACCIONES DEL USUARIO
   ================================================================ */
function connectPeer() {
  const input = document.getElementById("peerUrl");
  const url   = input?.value?.trim();
  if (!url) { showToast("Ingresa la URL del coordinador peer", "error"); return; }
  sendWs({ type: "dashboard_connect_peer", data: { url } });
  addLog("info", "Enviando hello a: " + url);
  input.value = "";
}

function announceLeader() {
  if (!sendWs({ type: "dashboard_announce_leader" })) return;
  showToast("Anunciando liderazgo a la red...", "info");
  addLog("info", "Me postulo como lider");
}

function sendTask() {
  const taskType   = document.getElementById("taskType")?.value;
  const rawPayload = document.getElementById("taskPayload")?.value?.trim();
  if (!taskType) return;

  let payload;
  try {
    payload = rawPayload ? JSON.parse(rawPayload) : getDefaultPayload(taskType);
  } catch {
    showToast("Payload JSON invalido", "error");
    showTaskFeedback("Payload JSON invalido — revisa el formato", false);
    return;
  }

  sendWs({ type: "dashboard_assign_task", data: { taskType, payload } });
  addLog("info", "Tarea enviada: " + taskType);
}

function getDefaultPayload(type) {
  const defaults = {
    math_compute:    { operation: "add", a: 10, b: 5 },
    http_fetch:      { url: "https://httpbin.org/get" },
    search_text:     { text: "hola mundo hola", query: "hola" },
    stats_compute:   { numbers: [1, 2, 3, 4, 5] },
    vector_distance: { a: [0, 0], b: [3, 4] },
    http_latency:    { url: "https://httpbin.org/get" },
  };
  return defaults[type] || {};
}

function updatePayloadExample() {
  const taskType = document.getElementById("taskType")?.value;
  const textarea = document.getElementById("taskPayload");
  if (!textarea || !taskType) return;
  textarea.value = JSON.stringify(getDefaultPayload(taskType), null, 2);
}

function clearTasks() {
  localTasks  = [];
  state.tasks = [];
  renderTasks();
}

function clearLog() {
  const panel = document.getElementById("logPanel");
  if (panel) panel.innerHTML = "";
}

function showTaskFeedback(msg, ok) {
  const el = document.getElementById("taskFeedback");
  if (!el) return;
  el.textContent   = msg;
  el.className     = ok ? "ok" : "err";
  el.style.display = "block";
  setTimeout(() => { el.style.display = "none"; }, 5000);
}

/* ================================================================
   LOG DEL SISTEMA
   ================================================================ */
function addLog(type, msg) {
  const panel = document.getElementById("logPanel");
  if (!panel) return;

  const icons = { ok: "✅", warn: "⚠", err: "❌", info: "ℹ" };
  const ts    = new Date().toLocaleTimeString();

  const entry       = document.createElement("div");
  entry.className   = `log-entry log-${type}`;
  entry.innerHTML   = `<span class="ts">${ts}</span><span class="icon">${icons[type] || "·"}</span>${msg}`;
  panel.appendChild(entry);
  panel.scrollTop   = panel.scrollHeight;

  // Maximo 100 entradas
  while (panel.children.length > 100) panel.removeChild(panel.firstChild);
}

/* ================================================================
   HELPERS UI
   ================================================================ */
function setEl(id, value) {
  const el = document.getElementById(id);
  if (el) el.textContent = value;
}

function setDot(dotState, label) {
  const dot = document.getElementById("connectionDot");
  if (dot) dot.className = `dot ${dotState}`;
  const lbl = document.getElementById("connectionLabel");
  if (lbl) lbl.textContent = label;
}

function showToast(msg, type = "info") {
  let container = document.getElementById("toastContainer");
  if (!container) {
    container = document.createElement("div");
    container.id = "toastContainer";
    container.style.cssText =
      "position:fixed;top:20px;right:20px;z-index:9999;display:flex;flex-direction:column;gap:8px;";
    document.body.appendChild(container);
  }

  const colors = {
    info:    { b: "rgba(232,155,107,0.4)", c: "var(--accent-warm)" },
    success: { b: "rgba(74,222,128,0.4)",  c: "#4ade80" },
    error:   { b: "rgba(239,68,68,0.4)",   c: "#ef4444" },
  };
  const col = colors[type] || colors.info;

  const toast = document.createElement("div");
  toast.style.cssText = `padding:12px 20px;border-radius:8px;font-family:var(--font-mono);
    font-size:0.78rem;letter-spacing:1px;background:var(--bg-raised);
    border:1px solid ${col.b};color:${col.c};box-shadow:var(--shadow-panel);
    animation:fadeSlideIn 0.3s ease both;max-width:340px;`;
  toast.textContent = msg;
  container.appendChild(toast);

  setTimeout(() => {
    toast.style.opacity    = "0";
    toast.style.transition = "opacity 0.3s ease";
    setTimeout(() => toast.remove(), 300);
  }, 3500);
}

/* ================================================================
   INICIO
   ================================================================ */
document.addEventListener("DOMContentLoaded", () => {
  updatePayloadExample();
  connect();
});