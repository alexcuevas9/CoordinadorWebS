// dashboard.js — WebSocket client for Coordinator Dashboard
const TIMEOUT = 20000;
let previousServers = {};
let ws = null;
let reconnectTimer = null;
let isConnected = false;

/* ─── WebSocket URL ─── */
function getWsUrl() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  return `${proto}://${location.host}`;
}

/* ─── Conexión WS ─── */
function connect() {
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;

  ws = new WebSocket(getWsUrl());

  ws.onopen = () => {
    console.log("✅ WS conectado al coordinator");
    isConnected = true;
    clearTimeout(reconnectTimer);
    setStatusDot("online");

    // Identificarse como dashboard
    ws.send(JSON.stringify({ type: "dashboard_connect" }));
  };

  ws.onmessage = (event) => {
    let data;
    try {
      data = JSON.parse(event.data);
    } catch {
      console.error("JSON inválido del server:", event.data);
      return;
    }

    switch (data.type) {
      case "dashboard_update":
        renderDashboard(data);
        break;
      case "backup_registered":
        renderBackupList(data.backups || []);
        showToast("✅ Backup registrado correctamente");
        break;
      case "sync_done":
        showToast("🔄 Sincronización completada");
        break;
      case "error":
        showToast("❌ " + (data.message || "Error desconocido"), "error");
        break;
    }
  };

  ws.onclose = () => {
    console.warn("⚠ WS desconectado, reconectando en 3s...");
    isConnected = false;
    setStatusDot("offline");
    setModeText("SIN CONEXIÓN", "red");
    reconnectTimer = setTimeout(connect, 3000);
  };

  ws.onerror = (err) => {
    console.error("❌ Error WS:", err);
    ws.close();
  };
}

/* ─── Render principal ─── */
function renderDashboard(data) {
  const { servers = [], metrics = {}, backups = [], mode = "-" } = data;
  const now = Date.now();
  let activeCount = 0;

  const tbody = document.getElementById("serversTable");
  if (!tbody) return;

  tbody.innerHTML = "";

  for (const s of servers) {
    const diff = now - s.lastPulse;
    let statusText = "Activo";
    let statusClass = "status-active";

    if (diff > TIMEOUT) {
      statusText = "Timeout";
      statusClass = "status-dead";
    } else if (diff > TIMEOUT * 0.6) {
      statusText = "Inestable";
      statusClass = "status-warning";
      activeCount++;
    } else {
      activeCount++;
    }

    const originBadge =
      s.origin === "replicated"
        ? `<span class="badge primary">🌐 Replicado</span>`
        : `<span class="badge success">🏠 Local</span>`;

    const row = `
      <tr class="${s.origin === "replicated" ? "replicated-row" : ""}">
        <td><span class="data-value">${s.id}</span></td>
        <td><a href="${s.url}" target="_blank" class="url-link">${s.url}</a></td>
        <td><span class="data-value">${diff} ms</span></td>
        <td><span class="data-value">${s.pulseCount || 0}</span></td>
        <td class="${statusClass}">
          <span class="pulse-dot" id="dot-${s.id}"></span>
          ${statusText}<br>${originBadge}
        </td>
      </tr>`;

    tbody.innerHTML += row;

    // Animación de pulso
    if (
      previousServers[s.id] &&
      (s.pulseCount || 0) > (previousServers[s.id]?.pulseCount || 0)
    ) {
      setTimeout(() => {
        const dot = document.getElementById(`dot-${s.id}`);
        if (dot) {
          dot.classList.add("pulse-animate");
          setTimeout(() => dot.classList.remove("pulse-animate"), 400);
        }
      }, 50);
    }
  }

  // Guardar estado previo
  previousServers = {};
  servers.forEach((s) => (previousServers[s.id] = { ...s }));

  // Actualizar métricas
  setEl("totalServers", metrics.totalServers ?? 0);
  setEl("activeServers", activeCount);
  setEl("totalTimeouts", metrics.totalTimeouts ?? 0);
  setEl("totalBackups", backups.length);
  setEl("timestamp", new Date().toLocaleTimeString());

  setModeText(
    mode,
    mode === "PRIMARY" ? "#00cc88" : mode === "BACKUP" ? "#4da6ff" : "red"
  );

  renderBackupList(backups);
}

function renderBackupList(backups) {
  setEl("totalBackups", backups.length);
  const backupList = document.getElementById("backupList");
  if (!backupList) return;
  backupList.innerHTML = "";
  backups.forEach((b) => {
    backupList.innerHTML += `<li>🔗 ${b}</li>`;
  });
}

/* ─── Acciones del usuario ─── */
function registerBackup() {
  const input = document.getElementById("backupUrl");
  const url = input?.value?.trim();

  if (!url) {
    showToast("⚠ Debes ingresar una URL de backup", "error");
    return;
  }

  if (!isConnected) {
    showToast("❌ Sin conexión con el coordinator", "error");
    return;
  }

  ws.send(JSON.stringify({ type: "register_backup", url }));
  input.value = "";
}

function forceSync() {
  if (!isConnected) {
    showToast("❌ Sin conexión con el coordinator", "error");
    return;
  }
  ws.send(JSON.stringify({ type: "force_sync" }));
}

/* ─── Helpers UI ─── */
function setEl(id, value) {
  const el = document.getElementById(id);
  if (el) el.textContent = value;
}

function setModeText(text, color) {
  const el = document.getElementById("mode");
  if (!el) return;
  el.textContent = text;
  el.style.color = color || "";
}

function setStatusDot(state) {
  const dot = document.getElementById("connectionDot");
  if (!dot) return;
  dot.className = `dot ${state}`;

  const label = document.getElementById("connectionLabel");
  if (label) {
    label.textContent = {
      online: "CONECTADO",
      offline: "DESCONECTADO",
      warning: "RECONECTANDO",
    }[state] || state.toUpperCase();
  }
}

/* ─── Toast de notificaciones ─── */
function showToast(msg, type = "info") {
  let container = document.getElementById("toastContainer");
  if (!container) {
    container = document.createElement("div");
    container.id = "toastContainer";
    container.style.cssText =
      "position:fixed;top:20px;right:20px;z-index:9999;display:flex;flex-direction:column;gap:8px;";
    document.body.appendChild(container);
  }

  const toast = document.createElement("div");
  toast.style.cssText = `
    padding: 12px 20px;
    border-radius: 8px;
    font-family: var(--font-mono);
    font-size: 0.8rem;
    letter-spacing: 1px;
    background: var(--bg-raised);
    border: 1px solid ${type === "error" ? "rgba(239,68,68,0.4)" : "var(--border-active)"};
    color: ${type === "error" ? "#ef4444" : "var(--accent-warm)"};
    box-shadow: var(--shadow-panel);
    animation: fadeSlideIn 0.3s ease both;
    max-width: 320px;
  `;
  toast.textContent = msg;
  container.appendChild(toast);
  setTimeout(() => toast.remove(), 3500);
}

/* ─── Iniciar ─── */
connect();