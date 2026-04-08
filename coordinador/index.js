const WebSocket = require("ws");
const http = require("http");
const express = require("express");
const cors = require("cors");
const path = require("path");

/* ===============================================================
   CONFIGURACIÓN — node index.js {PUERTO} {URL_NGROK}
   =============================================================== */
const PORT           = Number(process.argv[2]) || 3000;
const PUBLIC_URL     = process.argv[3] || `http://localhost:${PORT}`;
const COORDINATOR_ID = `coordinator-alex-55222530`;

/* ===============================================================
   TIEMPOS DEL SISTEMA (exactos del parcial)
   =============================================================== */
const PING_INTERVAL = 2000;  // 2s
const PING_TIMEOUT  = 5000;  // 5s
const PING_RETRIES  = 3;

const PULSE_INTERVAL = 3000; // 3s
const PULSE_TIMEOUT  = 8000; // 8s
const PULSE_RETRIES  = 3;

/* ===============================================================
   HELPERS BÁSICOS — definidos PRIMERO para evitar bugs de orden
   =============================================================== */
function now() {
  return Date.now();
}

function generatePriority() {
  // Prioridad aleatoria: timestamp + número random entre 0 y 999
  // Entre más alto, más posibilidades de ser líder 
  return Math.floor(Math.random() * 12000);
}

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try {
      ws.send(JSON.stringify(obj));
    } catch (e) {
      console.log("❌ Error al enviar mensaje:", e.message);
    }
  }
}

/* ===============================================================
   ESTADO DEL COORDINADOR
   =============================================================== */
let peers   = {};  // { id: { id, url, ws, lastPong, missedPings, alive } }
let workers = {};  // { id: { id, url, capabilities, lastPulse, pulseCount, load, missedPulses, ws } }
let tasks   = {};  // { taskId: { taskId, workerId, type, payload, status, result, createdAt } }

let leader = {
  id:       COORDINATOR_ID,
  url:      PUBLIC_URL,
  priority: generatePriority(),
};

let dashboardClients = new Set();
let totalTimeouts    = 0;

/* ===============================================================
   EXPRESS + WS
   =============================================================== */
const app    = express();
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

console.log(`🆔 ID: ${COORDINATOR_ID}`);
console.log(`🌐 URL pública: ${PUBLIC_URL}`);

/* ===============================================================
   HELPERS DE ESTADO
   =============================================================== */
function isLeader() {
  return leader.id === COORDINATOR_ID;
}

function broadcastToPeers(obj, excludeId = null) {
  for (const peer of Object.values(peers)) {
    if (peer.id !== excludeId && peer.ws && peer.ws.readyState === WebSocket.OPEN) {
      send(peer.ws, obj);
    }
  }
}

function getDashboardState() {
  return {
    coordinatorId:  COORDINATOR_ID,
    coordinatorUrl: PUBLIC_URL,
    isLeader:       isLeader(),
    leader,
    // FIX: filtra peers con URL localhost antes de mostrarlos en el dashboard
    peers: Object.values(peers)
      .filter(p => p.url && !p.url.includes("localhost"))
      .map(p => ({
        id:       p.id,
        url:      p.url,
        alive:    p.alive,
        lastPong: p.lastPong,
      })),
    workers: Object.values(workers).map(w => ({
      id:           w.id,
      url:          w.url,
      capabilities: w.capabilities || [],
      lastPulse:    w.lastPulse,
      pulseCount:   w.pulseCount || 0,
      load:         w.load || 0,
      alive:        (now() - w.lastPulse) < PULSE_TIMEOUT,
    })),
    tasks:         Object.values(tasks),
    totalTimeouts,
    priority:      leader.priority,
  };
}

function pushDashboard() {
  const state = getDashboardState();
  const msg   = JSON.stringify({ type: "dashboard_update", ...state });
  for (const client of dashboardClients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

/* ===============================================================
   DISCOVERY — HELLO / WELCOME
   =============================================================== */
function sendHello(ws) {
  send(ws, {
    type: "hello",
    data: { id: COORDINATOR_ID, url: PUBLIC_URL },
  });
}

function sendWelcome(ws) {
  send(ws, {
    type: "welcome",
    data: {
      id: COORDINATOR_ID,
      // FIX: filtra localhost de knownPeers para no propagarlo a otros
      knownPeers: Object.values(peers)
        .filter(p => p.url && !p.url.includes("localhost"))
        .map(p => ({ id: p.id, url: p.url })),
      leader: {
        id:       leader.id,
        url:      leader.url,
        priority: leader.priority,
      },
    },
  });
}

/* ===============================================================
   connectToPeer guarda la URL en el WS (_peerUrl)
   para que "case welcome" pueda recuperarla y no registrar localhost
   =============================================================== */
function connectToPeer(peerUrl) {
  // No conectarse a sí mismo
  if (!peerUrl || peerUrl === PUBLIC_URL) return;

  // No reconectar si ya hay conexión abierta con esa URL
  const existing = Object.values(peers).find(p => p.url === peerUrl);
  if (existing && existing.ws && existing.ws.readyState === WebSocket.OPEN) {
    console.log(`⚠ Ya conectado a: ${peerUrl}`);
    return;
  }

  console.log(`🔗 Conectando a peer: ${peerUrl}`);

  let peerWs;
  try {
    peerWs = new WebSocket(peerUrl);
  } catch (e) {
    console.log(`❌ No se pudo conectar a ${peerUrl}: ${e.message}`);
    return;
  }

  // Guardar la URL en el objeto WS para recuperarla en "welcome"
  peerWs._peerUrl = peerUrl;

  peerWs.on("open", () => {
    console.log(`✅ Conectado a: ${peerUrl}`);
    sendHello(peerWs);
  });

  peerWs.on("message", (msg) => handleMessage(peerWs, msg));

  peerWs.on("close", () => {
    console.log(`⚠ Conexión cerrada con peer: ${peerUrl}`);
    for (const peer of Object.values(peers)) {
      if (peer.url === peerUrl) {
        peer.ws    = null;
        peer.alive = false;
        break;
      }
    }
  });

  peerWs.on("error", (err) => {
    console.log(`❌ Error WS peer ${peerUrl}: ${err.message}`);
  });
}

/* ===============================================================
   HEARTBEAT SIMÉTRICO — PING / PONG
   =============================================================== */
function startHeartbeat() {
  setInterval(() => {
    for (const [peerId, peer] of Object.entries(peers)) {

      if (!peer.ws || peer.ws.readyState !== WebSocket.OPEN) {
        peer.missedPings = (peer.missedPings || 0) + 1;
        if (peer.missedPings >= PING_RETRIES) {
          handlePeerDead(peerId);
        }
        continue;
      }

      if (peer.lastPong && (now() - peer.lastPong) > PING_TIMEOUT) {
        peer.missedPings = (peer.missedPings || 0) + 1;
        if (peer.missedPings >= PING_RETRIES) {
          handlePeerDead(peerId);
          continue;
        }
      } else {
        peer.missedPings = 0;
      }

      send(peer.ws, {
        type: "ping",
        data: { message: "ping de tin" },
      });
    }
  }, PING_INTERVAL);
}

function handlePeerDead(peerId) {
  if (!peers[peerId]) return;

  console.log(`💀 Peer caído: ${peerId}`);

  const wasLeader = (leader.id === peerId);
  delete peers[peerId];

  totalTimeouts++;
  pushDashboard();

  if (wasLeader) {
    console.log("👑 El líder cayó — iniciando elección de líder...");
    setTimeout(() => announceMyself(), 500);
  }
}

/* ===============================================================
   LEADER ELECTION — LEADER-ANNOUNCE
   =============================================================== */
function announceMyself() {
  // ✅ FIX PRIORIDAD: generar candidatura aleatoria y solo proclamarse líder
  // si nuestra prioridad candidata supera la del líder actual conocido.
  // Así evitamos pisar a un líder ya electo con mayor prioridad.
  const myCandidate = generatePriority();

  if (myCandidate <= leader.priority && leader.id !== COORDINATOR_ID) {
    // Ya hay un líder externo con mayor o igual prioridad — no me postulo,
    // solo reenvío su anuncio para que la red lo conozca.
    console.log(`👑 Líder actual (${leader.id}) tiene mayor prioridad (${leader.priority}) — no me postulo`);
    broadcastToPeers({
      type: "leader-announce",
      data: {
        leaderId:  leader.id,
        leaderUrl: leader.url,
        priority:  leader.priority,
      },
    });
    pushDashboard();
    return;
  }

  // Mi candidatura gana — me proclamo líder
  leader = {
    id:       COORDINATOR_ID,
    url:      PUBLIC_URL,
    priority: myCandidate,
  };

  console.log(`👑 Me postulo como líder — prioridad: ${myCandidate}`);

  broadcastToPeers({
    type: "leader-announce",
    data: {
      leaderId:  COORDINATOR_ID,
      leaderUrl: PUBLIC_URL,
      priority:  myCandidate,
    },
  });

  pushDashboard();
}

function handleLeaderAnnounce(data, fromId = null) {
  const { leaderId, leaderUrl, priority } = data;

  if (!leaderId || !leaderUrl || priority === undefined) return;

  if (priority > leader.priority) {
    console.log(`👑 Nuevo líder aceptado: ${leaderId} (prioridad ${priority})`);
    leader = { id: leaderId, url: leaderUrl, priority };

    broadcastToPeers({
      type: "leader-announce",
      data: { leaderId, leaderUrl, priority },
    }, fromId);

    pushDashboard();
  }
}

/* ===============================================================
   WORKERS — REGISTER / PULSE / REDIRECT
   =============================================================== */
function handleRegister(data, ws) {
  const { id, url, capabilities } = data;

  if (!id || !url) {
    return send(ws, {
      type: "error",
      data: { message: "register requiere id y url" },
    });
  }

  if (!isLeader()) {
    console.log(`↩ Redirect register de ${id} → líder: ${leader.id}`);
    return send(ws, {
      type: "redirect",
      data: {
        leaderId:  leader.id,
        leaderUrl: leader.url,
        priority:  leader.priority,
      },
    });
  }

  workers[id] = {
    id,
    url,
    capabilities:  capabilities || [],
    lastPulse:     now(),
    pulseCount:    0,
    load:          0,
    missedPulses:  0,
    ws,
  };

  console.log(`✅ Worker registrado: ${id} | caps: [${(capabilities || []).join(", ")}]`);

  send(ws, {
    type: "register-ok",
    data: { id, leaderId: COORDINATOR_ID, leaderUrl: PUBLIC_URL },
  });

  pushDashboard();
}

function handlePulse(data, ws) {
  const { id, load } = data;

  if (!id) {
    return send(ws, {
      type: "error",
      data: { message: "pulse requiere id" },
    });
  }

  if (!isLeader()) {
    console.log(`↩ Redirect pulse de ${id} → líder: ${leader.id}`);
    return send(ws, {
      type: "redirect",
      data: {
        leaderId:  leader.id,
        leaderUrl: leader.url,
        priority:  leader.priority,
      },
    });
  }

  if (!workers[id]) {
    return send(ws, {
      type: "error",
      data: { message: "Worker no registrado. Envía register primero." },
    });
  }

  workers[id].lastPulse    = now();
  workers[id].pulseCount   = (workers[id].pulseCount || 0) + 1;
  workers[id].load         = load !== undefined ? load : workers[id].load;
  workers[id].missedPulses = 0;
  workers[id].ws           = ws;

  send(ws, {
    type: "pulse-ok",
    data: { id, leaderId: COORDINATOR_ID },
  });

  pushDashboard();
}

/* ===============================================================
   TASK ASSIGN
   =============================================================== */
function assignTask(taskType, payload) {
  if (!isLeader()) {
    return { error: "Solo el líder puede asignar tareas" };
  }

  const candidates = Object.values(workers).filter(w => {
    const alive  = (now() - w.lastPulse) < PULSE_TIMEOUT;
    const hasCap = (w.capabilities || []).includes(taskType);
    return alive && hasCap;
  });

  if (candidates.length === 0) {
    return { error: `No hay workers disponibles con capacidad: ${taskType}` };
  }

  candidates.sort((a, b) => (a.load || 0) - (b.load || 0));
  const worker = candidates[0];

  if (!worker.ws || worker.ws.readyState !== WebSocket.OPEN) {
    return { error: `Worker ${worker.id} no tiene WS activo` };
  }

  const taskId = `task-${now()}-${Math.floor(Math.random() * 9999)}`;

  tasks[taskId] = {
    taskId,
    workerId:  worker.id,
    type:      taskType,
    payload,
    status:    "pending",
    result:    null,
    createdAt: now(),
  };

  send(worker.ws, {
    type: "task-assign",
    data: { taskId, type: taskType, payload },
  });

  console.log(`📋 Tarea [${taskId}] → worker [${worker.id}]`);
  pushDashboard();

  return { taskId, workerId: worker.id };
}

function handleTaskResult(data) {
  const { taskId, status, result, error } = data;

  if (!taskId) return;

  if (!tasks[taskId]) {
    tasks[taskId] = { taskId, workerId: "unknown", type: "unknown", status, result: null };
  }

  tasks[taskId].status     = status;
  tasks[taskId].result     = status === "ok" ? result : (error || "Error desconocido");
  tasks[taskId].finishedAt = now();

  console.log(`📬 task-result [${taskId}]: ${status}`);
  pushDashboard();
}

/* ===============================================================
   MANEJADOR CENTRAL DE MENSAJES
   =============================================================== */
function handleMessage(ws, rawMsg) {
  let parsed;
  try {
    parsed = JSON.parse(rawMsg);
  } catch {
    return send(ws, { type: "error", data: { message: "JSON inválido" } });
  }

  const { type, data } = parsed;
  if (!type) return;

  switch (type) {

    /* ─── DISCOVERY ─── */
    case "hello": {
      const { id, url } = data || {};
      if (!id || !url || url === PUBLIC_URL || id === COORDINATOR_ID) break;

      if (!peers[id]) {
        peers[id] = { id, url, ws, lastPong: now(), missedPings: 0, alive: true };
        console.log(`👋 Hello de nuevo peer: ${id} | url: ${url}`);
      } else {
        peers[id].ws          = ws;
        // FIX: solo actualizar url si la nueva NO es localhost
        // y la actual sí lo es (o está vacía) — nunca pisar una URL real con localhost
        if (url && !url.includes("localhost") && (!peers[id].url || peers[id].url.includes("localhost"))) {
          peers[id].url = url;
        }
        peers[id].alive       = true;
        peers[id].lastPong    = now();
        peers[id].missedPings = 0;
      }

      sendWelcome(ws);

      send(ws, {
        type: "leader-announce",
        data: { leaderId: leader.id, leaderUrl: leader.url, priority: leader.priority },
      });

      pushDashboard();
      break;
    }

    case "welcome": {
      const { id, knownPeers = [], leader: incomingLeader } = data || {};

      if (id && id !== COORDINATOR_ID) {
        // Usar ws._peerUrl (guardada en connectToPeer) para saber la URL real
        const realUrl = ws._peerUrl
          || Object.values(peers).find(p => p.ws === ws)?.url
          || knownPeers.find(p => p.id === id)?.url
          || "";

        if (!peers[id]) {
          peers[id] = { id, url: realUrl, ws, lastPong: now(), missedPings: 0, alive: true };
          console.log(`🤝 Welcome de: ${id} | url: ${realUrl}`);
        } else {
          peers[id].ws          = ws;
          // Solo actualizar url si la actual está vacía o es localhost
          if (!peers[id].url || peers[id].url.includes("localhost")) {
            peers[id].url = realUrl;
          }
          peers[id].alive       = true;
          peers[id].lastPong    = now();
          peers[id].missedPings = 0;
        }
      }

      // Sync: conectarse a peers que no conocemos
      for (const p of knownPeers) {
        if (p.url && p.url !== PUBLIC_URL && p.id !== COORDINATOR_ID && !peers[p.id]) {
          console.log(`🔄 Sync: conectando a nuevo peer ${p.id}`);
          connectToPeer(p.url);
        }
      }

      // Actualizar líder si tiene mayor prioridad
      if (incomingLeader && incomingLeader.priority > leader.priority) {
        leader = {
          id:       incomingLeader.id,
          url:      incomingLeader.url,
          priority: incomingLeader.priority,
        };
        console.log(`👑 Líder actualizado desde welcome: ${leader.id}`);
      }

      pushDashboard();
      break;
    }

    /* ─── HEARTBEAT ─── */
    case "ping": {
      send(ws, { type: "pong", data: { message: "pong de tan" } });
      break;
    }

    case "pong": {
      for (const peer of Object.values(peers)) {
        if (peer.ws === ws) {
          peer.lastPong    = now();
          peer.missedPings = 0;
          peer.alive       = true;
          break;
        }
      }
      break;
    }

    /* ─── LEADER ELECTION ─── */
    case "leader-announce": {
      let fromId = null;
      for (const peer of Object.values(peers)) {
        if (peer.ws === ws) { fromId = peer.id; break; }
      }
      handleLeaderAnnounce(data || {}, fromId);
      break;
    }

    /* ─── WORKERS ─── */
    case "register": {
      handleRegister(data || {}, ws);
      break;
    }

    case "pulse": {
      handlePulse(data || {}, ws);
      break;
    }

    case "task-result": {
      handleTaskResult(data || {});
      break;
    }

    /* ─── DASHBOARD ─── */
    case "dashboard_connect": {
      dashboardClients.add(ws);
      console.log("📊 Dashboard conectado");
      send(ws, { type: "dashboard_update", ...getDashboardState() });
      break;
    }

    case "dashboard_assign_task": {
      const { taskType, payload } = data || {};
      const result = assignTask(taskType, payload);
      send(ws, { type: "task_assigned", data: result });
      break;
    }

    case "dashboard_connect_peer": {
      const { url } = data || {};
      if (url) {
        connectToPeer(url);
        send(ws, { type: "peer_connecting", data: { url } });
      }
      break;
    }

    case "dashboard_announce_leader": {
      announceMyself();
      send(ws, { type: "dashboard_update", ...getDashboardState() });
      break;
    }

    /* ─── DEFAULT ─── */
    default: {
      console.log(`⚠ Tipo desconocido recibido: ${type}`);
      send(ws, { type: "error", data: { message: `Tipo desconocido: ${type}` } });
    }
  }
}

/* ===============================================================
   CONEXIÓN WS PRINCIPAL
   =============================================================== */
wss.on("connection", (ws, req) => {
  console.log(`🔌 Nueva conexión desde ${req.socket.remoteAddress}`);

  ws.on("message", (msg) => handleMessage(ws, msg));

  ws.on("close", () => {
    dashboardClients.delete(ws);

    for (const peer of Object.values(peers)) {
      if (peer.ws === ws) {
        peer.ws    = null;
        peer.alive = false;
        console.log(`⚠ WS cerrado — peer: ${peer.id}`);
        break;
      }
    }

    for (const worker of Object.values(workers)) {
      if (worker.ws === ws) {
        worker.ws = null;
        console.log(`⚠ WS cerrado — worker: ${worker.id}`);
        break;
      }
    }
  });

  ws.on("error", (err) => {
    console.log("❌ Error WS:", err.message);
  });
});

/* ===============================================================
   TIMEOUT CLEANER — WORKERS (pulse)
   =============================================================== */
setInterval(() => {
  let changed = false;

  for (const [id, w] of Object.entries(workers)) {
    const elapsed = now() - w.lastPulse;

    if (elapsed > PULSE_TIMEOUT) {
      w.missedPulses = (w.missedPulses || 0) + 1;

      if (w.missedPulses >= PULSE_RETRIES) {
        console.log(`⏱ Worker timeout eliminado: ${id}`);
        delete workers[id];
        totalTimeouts++;
        changed = true;
      }
    } else {
      w.missedPulses = 0;
    }
  }

  if (changed) pushDashboard();

}, PULSE_INTERVAL);

/* ===============================================================
   HTTP — Estado interno (debugging)
   =============================================================== */
app.get("/status", (req, res) => {
  res.json({
    id:       COORDINATOR_ID,
    url:      PUBLIC_URL,
    isLeader: isLeader(),
    leader,
    peers:   Object.values(peers).map(p => ({ id: p.id, url: p.url, alive: p.alive })),
    workers: Object.values(workers).map(w => ({
      id: w.id, url: w.url, capabilities: w.capabilities, load: w.load,
      alive: (now() - w.lastPulse) < PULSE_TIMEOUT,
    })),
    tasksCount: Object.keys(tasks).length,
  });
});

/* ===============================================================
   ARRANQUE
   =============================================================== */
server.listen(PORT, () => {
  console.log(`\n✅ Coordinator activo en puerto ${PORT}`);
  console.log(`🆔 ID:        ${COORDINATOR_ID}`);
  console.log(`🌐 URL:       ${PUBLIC_URL}`);
  console.log(`👑 Prioridad: ${leader.priority}`);
  console.log(`⏱  Ping:      cada ${PING_INTERVAL}ms | timeout ${PING_TIMEOUT}ms | retries ${PING_RETRIES}`);
  console.log(`⏱  Pulse:     cada ${PULSE_INTERVAL}ms | timeout ${PULSE_TIMEOUT}ms | retries ${PULSE_RETRIES}\n`);

  startHeartbeat();

  setTimeout(() => announceMyself(), 1000);
});