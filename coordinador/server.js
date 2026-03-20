const WebSocket = require("ws");
const http = require("http");
const express = require("express");
const cors = require("cors");
const path = require("path");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = Number(process.env.PORT || 3000);
const TIMEOUT = Number(process.env.TIMEOUT_MS || 20000);
const PUBLIC_URL = process.env.PUBLIC_URL || `ws://localhost:${PORT}`;

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

/* ================= ESTADO ================= */
let servers = {};       // { [id]: { id, url, lastPulse, pulseCount, origin, ws } }
let totalTimeouts = 0;
let backups = [];       // ["ws://..."]  URLs WS de coordinadores backup
let isPrimary = true;
let lastActivity = Date.now();

// Conexiones WS activas de coordinadores backup
let backupConnections = {};  // { url: WebSocket }

// Conexiones WS de workers { id: ws }
let workerConnections = {};

/* ================= HELPERS ================= */
const now = () => Date.now();

function markPrimaryActivity() {
  isPrimary = true;
  lastActivity = now();
}

function getWorkersArray() {
  return Object.values(servers).map((w) => ({
    id: w.id,
    url: w.url,
    lastPulse: w.lastPulse,
    pulseCount: w.pulseCount || 0,
    origin: w.origin || "local",
  }));
}

function upsertWorker(worker, origin = "local") {
  if (!worker || !worker.id) return;
  const existing = servers[worker.id];
  const incomingLast = Number(worker.lastPulse || 0);
  const existingLast = Number(existing?.lastPulse || 0);

  if (!existing || incomingLast >= existingLast) {
    servers[worker.id] = {
      id: worker.id,
      url: worker.url || existing?.url || "unknown",
      lastPulse: incomingLast || now(),
      pulseCount: Number(worker.pulseCount || existing?.pulseCount || 0),
      origin,
      ws: existing?.ws || null,
    };
  }
}

/* ================= BROADCAST A DASHBOARDS ================= */
// Clientes dashboard (browser) conectados
let dashboardClients = new Set();

function broadcastToDashboards(type, payload) {
  const msg = JSON.stringify({ type, ...payload });
  for (const client of dashboardClients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

function pushDashboardState() {
  broadcastToDashboards("dashboard_update", {
    servers: getWorkersArray(),
    metrics: { totalServers: Object.keys(servers).length, totalTimeouts },
    backups,
    mode: isPrimary && now() - lastActivity < TIMEOUT ? "PRIMARY" : "BACKUP",
  });
}

/* ================= REPLICACIÓN A BACKUPS ================= */
function replicateToBackups() {
  const payload = JSON.stringify({
    type: "replicate",
    workers: getWorkersArray(),
    totalTimeouts,
  });

  for (const [url, ws] of Object.entries(backupConnections)) {
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.send(payload);
    } else {
      // Intentar reconectar
      connectToBackup(url);
    }
  }
}

/* ================= CONECTAR A UN COORDINATOR BACKUP ================= */
function connectToBackup(backupWsUrl) {
  // Evitar reconexión si ya está abierta
  const existing = backupConnections[backupWsUrl];
  if (existing && existing.readyState === WebSocket.OPEN) return;

  console.log(`🔗 Conectando a backup coordinator: ${backupWsUrl}`);

  let ws;
  try {
    ws = new WebSocket(backupWsUrl);
  } catch (e) {
    console.log(`⚠ No se pudo crear WS a ${backupWsUrl}:`, e.message);
    return;
  }

  backupConnections[backupWsUrl] = ws;

  ws.on("open", () => {
    console.log(`✅ Conectado a backup: ${backupWsUrl}`);

    // Notificar rol backup al otro coordinador
    ws.send(JSON.stringify({
      type: "coordinator_role",
      role: "backup",
      primaryUrl: PUBLIC_URL,
    }));

    // Enviar estado actual inmediatamente
    ws.send(JSON.stringify({
      type: "replicate",
      workers: getWorkersArray(),
      totalTimeouts,
    }));
  });

  ws.on("message", (msg) => {
    let data;
    try { data = JSON.parse(msg); } catch { return; }

    // El backup puede enviarnos su estado (sync bidireccional)
    if (data.type === "replicate" && Array.isArray(data.workers)) {
      data.workers.forEach((w) => upsertWorker(w, "replicated"));
      if (data.totalTimeouts !== undefined) totalTimeouts = Number(data.totalTimeouts);
      pushDashboardState();
    }

    if (data.type === "sync_request") {
      ws.send(JSON.stringify({
        type: "replicate",
        workers: getWorkersArray(),
        totalTimeouts,
      }));
    }
  });

  ws.on("close", () => {
    console.log(`⚠ Conexión a backup cerrada: ${backupWsUrl}`);
    backupConnections[backupWsUrl] = null;
    // Reconexión automática en 5s
    setTimeout(() => connectToBackup(backupWsUrl), 5000);
  });

  ws.on("error", (err) => {
    console.log(`❌ Error WS backup ${backupWsUrl}:`, err.message);
  });
}

/* ================= MANEJADORES DE MENSAJES ================= */

function handleRegister(data, ws, isDashboard) {
  const { id, url } = data;
  if (!id || !url) {
    return ws.send(JSON.stringify({ type: "error", message: "Se requiere id y url" }));
  }

  markPrimaryActivity();

  servers[id] = {
    id,
    url,
    lastPulse: now(),
    pulseCount: 0,
    origin: "local",
    ws,
  };
  workerConnections[id] = ws;

  console.log(`✅ Worker registrado: ${id} → ${url}`);

  ws.send(JSON.stringify({ type: "registered", id }));
  replicateToBackups();
  pushDashboardState();
}

function handlePulse(data, ws) {
  const { id } = data;
  if (!id) {
    return ws.send(JSON.stringify({ type: "error", message: "Se requiere id" }));
  }

  markPrimaryActivity();

  if (!servers[id]) {
    servers[id] = {
      id,
      url: "unknown",
      lastPulse: now(),
      pulseCount: 1,
      origin: "local",
      ws,
    };
  } else {
    servers[id].lastPulse = now();
    servers[id].pulseCount = (servers[id].pulseCount || 0) + 1;
    servers[id].origin = "local";
    servers[id].ws = ws;
  }

  workerConnections[id] = ws;

  ws.send(JSON.stringify({ type: "pulse_received", id }));
  replicateToBackups();
  pushDashboardState();
}

function handleGetServices(ws) {
  ws.send(JSON.stringify({
    type: "services",
    servers: getWorkersArray(),
  }));
}

function handleGetMetrics(ws) {
  ws.send(JSON.stringify({
    type: "metrics",
    totalServers: Object.keys(servers).length,
    totalTimeouts,
    backups,
    mode: isPrimary && now() - lastActivity < TIMEOUT ? "PRIMARY" : "BACKUP",
  }));
}

function handleRegisterBackup(data, ws) {
  const { url } = data;
  if (!url) {
    return ws.send(JSON.stringify({ type: "error", message: "URL requerida" }));
  }

  if (!backups.includes(url)) {
    backups.push(url);
    console.log(`🛡 Backup registrado: ${url}`);
  }

  // Conectar activamente al backup
  connectToBackup(url);

  ws.send(JSON.stringify({ type: "backup_registered", backups }));
  pushDashboardState();
}

function handleForceSync(ws) {
  if (backups.length === 0) {
    return ws.send(JSON.stringify({ type: "error", message: "No hay backups registrados" }));
  }

  // Pedir sync a todos los backups conectados
  for (const [url, bws] of Object.entries(backupConnections)) {
    if (bws && bws.readyState === WebSocket.OPEN) {
      bws.send(JSON.stringify({ type: "sync_request" }));
    }
  }

  // También enviar nuestro estado actual
  replicateToBackups();

  ws.send(JSON.stringify({ type: "sync_done", message: "Sincronización enviada a backups" }));
  pushDashboardState();
}

function handleReplicate(data) {
  isPrimary = false;
  const workers = Array.isArray(data.workers) ? data.workers : [];
  workers.forEach((w) => upsertWorker(w, "replicated"));
  if (data.totalTimeouts !== undefined) totalTimeouts = Number(data.totalTimeouts);
  pushDashboardState();
}

function handleCoordinatorRole(data) {
  const { role } = data;
  if (role === "backup") isPrimary = false;
  if (role === "primary") markPrimaryActivity();
}

/* ================= CONEXIÓN WS PRINCIPAL ================= */
wss.on("connection", (ws, req) => {
  console.log(`🔌 Nueva conexión WS desde ${req.socket.remoteAddress}`);

  let isDashboard = false;
  let workerId = null;

  ws.on("message", (message) => {
    let data;
    try {
      data = JSON.parse(message);
    } catch {
      return ws.send(JSON.stringify({ type: "error", message: "JSON inválido" }));
    }

    switch (data.type) {
      case "dashboard_connect":
        isDashboard = true;
        dashboardClients.add(ws);
        console.log("📊 Dashboard conectado");
        // Enviar estado inmediato al dashboard
        ws.send(JSON.stringify({
          type: "dashboard_update",
          servers: getWorkersArray(),
          metrics: { totalServers: Object.keys(servers).length, totalTimeouts },
          backups,
          mode: isPrimary && now() - lastActivity < TIMEOUT ? "PRIMARY" : "BACKUP",
        }));
        break;

      case "register":
        workerId = data.id;
        handleRegister(data, ws, isDashboard);
        break;

      case "pulse":
        handlePulse(data, ws);
        break;

      case "get_services":
        handleGetServices(ws);
        break;

      case "get_metrics":
        handleGetMetrics(ws);
        break;

      case "register_backup":
        handleRegisterBackup(data, ws);
        break;

      case "force_sync":
        handleForceSync(ws);
        break;

      case "replicate":
        handleReplicate(data);
        break;

      case "coordinator_role":
        handleCoordinatorRole(data);
        break;

      default:
        ws.send(JSON.stringify({ type: "error", message: `Tipo desconocido: ${data.type}` }));
    }
  });

  ws.on("close", () => {
    if (isDashboard) {
      dashboardClients.delete(ws);
      console.log("📊 Dashboard desconectado");
    }

    if (workerId && workerConnections[workerId] === ws) {
      console.log(`⚠ Worker ${workerId} desconectado`);
      delete workerConnections[workerId];
      // No eliminamos de servers, el timeout cleaner lo hará
    }
  });

  ws.on("error", (err) => {
    console.log("❌ Error WS:", err.message);
  });
});

/* ================= TIMEOUT CLEANER ================= */
setInterval(() => {
  const t = now();
  let removed = false;

  for (const id in servers) {
    if (t - servers[id].lastPulse > TIMEOUT) {
      console.log(`⏱ Timeout: worker ${id} eliminado`);
      delete servers[id];
      delete workerConnections[id];
      totalTimeouts++;
      removed = true;
    }
  }

  if (removed) {
    replicateToBackups();
    pushDashboardState();
  }
}, 5000);

/* ================= START ================= */
server.listen(PORT, () => {
  console.log(`✅ Coordinator WS corriendo en puerto ${PORT}`);
  console.log(`PUBLIC_URL = ${PUBLIC_URL}`);
  console.log(`TIMEOUT_MS = ${TIMEOUT}`);
});