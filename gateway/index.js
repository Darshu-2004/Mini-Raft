// ============================================================
// Gateway Service
// - Serves the frontend (static HTML)
// - Manages WebSocket connections from browser clients
// - Forwards drawing strokes to the current RAFT leader
// - Broadcasts committed strokes back to all clients
// ============================================================
const express    = require('express');
const http       = require('http');
const WebSocket  = require('ws');
const axios      = require('axios');
const path       = require('path');

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

app.use(express.json());
app.use(express.static(path.join(__dirname, 'frontend')));

// ─── Config ──────────────────────────────────────────────────
const PORT         = parseInt(process.env.PORT) || 3000;
const REPLICA_URLS = (
  process.env.REPLICA_URLS ||
  'http://replica1:4001,http://replica2:4002,http://replica3:4003'
).split(',');

// ─── State ────────────────────────────────────────────────────
let currentLeaderUrl = null;
const wsClients      = new Set();

function gw(msg) { console.log(`[Gateway] ${msg}`); }

// ─── WebSocket handler ────────────────────────────────────────
wss.on('connection', async (ws) => {
  wsClients.add(ws);
  gw(`Client connected — total: ${wsClients.size}`);

  // Send full stroke log to new client so canvas is in sync
  try {
    const leaderUrl = await findLeader();
    if (leaderUrl) {
      const res = await axios.get(`${leaderUrl}/log`, { timeout: 1500 });
      const strokes = res.data.log
        .map(e => e && e.data)
        .filter(Boolean);
      ws.send(JSON.stringify({ type: 'init', strokes }));
    }
  } catch (e) {
    gw(`Could not fetch initial log: ${e.message}`);
  }

  ws.on('message', async (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'stroke') {
        await forwardStroke(msg.stroke);
      }
    } catch (e) {
      gw(`Message error: ${e.message}`);
    }
  });

  ws.on('close', () => {
    wsClients.delete(ws);
    gw(`Client disconnected — total: ${wsClients.size}`);
  });

  ws.on('error', () => wsClients.delete(ws));
});

// ─── Leader Discovery ─────────────────────────────────────────
async function findLeader() {
  // Try cached leader first
  if (currentLeaderUrl) {
    try {
      const res = await axios.get(`${currentLeaderUrl}/status`, { timeout: 500 });
      if (res.data.role === 'leader') return currentLeaderUrl;
    } catch {}
    currentLeaderUrl = null;
    gw('Cached leader unreachable — rediscovering...');
  }

  // Poll all replicas
  for (const url of REPLICA_URLS) {
    try {
      const res = await axios.get(`${url}/status`, { timeout: 500 });
      if (res.data.role === 'leader') {
        currentLeaderUrl = url;
        gw(`Leader found at ${url} (term ${res.data.term})`);
        return url;
      }
    } catch {}
  }
  return null;
}

// ─── Stroke Forwarding ────────────────────────────────────────
async function forwardStroke(stroke) {
  const MAX_RETRIES = 6;
  for (let i = 0; i < MAX_RETRIES; i++) {
    try {
      const leaderUrl = await findLeader();
      if (!leaderUrl) {
        gw(`No leader found (attempt ${i + 1}/${MAX_RETRIES}), waiting...`);
        await delay(300);
        continue;
      }

      const res = await axios.post(`${leaderUrl}/stroke`, { stroke }, { timeout: 2000 });
      if (res.data.committed) return; // success — leader notifies us via /internal/committed-stroke

      // Leader redirected (returned a non-leader response)
      currentLeaderUrl = null;
      await delay(200);
    } catch (e) {
      currentLeaderUrl = null;
      await delay(200);
    }
  }
  gw('Failed to commit stroke after max retries');
}

// ─── Internal endpoints (called by replicas) ─────────────────

// Leader calls this when a stroke is committed → broadcast to all WS clients
app.post('/internal/committed-stroke', (req, res) => {
  const { stroke, index } = req.body;
  broadcast({ type: 'stroke', stroke, index });
  res.json({ ok: true });
});

// New leader calls this to announce itself
app.post('/internal/leader-change', (req, res) => {
  const { leaderId, leaderUrl } = req.body;
  currentLeaderUrl = leaderUrl;
  gw(`Leader changed → ${leaderId} at ${leaderUrl}`);
  broadcast({ type: 'leader-change', leaderId });
  res.json({ ok: true });
});

// ─── Cluster Status (polled by frontend dashboard) ────────────
app.get('/cluster-status', async (req, res) => {
  const results = await Promise.allSettled(
    REPLICA_URLS.map(url =>
      axios.get(`${url}/status`, { timeout: 500 }).then(r => r.data)
    )
  );
  const statuses = results.map((r, i) =>
    r.status === 'fulfilled'
      ? r.value
      : { id: `replica${i + 1}`, role: 'unreachable', error: true }
  );
  res.json(statuses);
});

app.get('/health', (req, res) => res.json({ ok: true }));

// ─── Broadcast to all WS clients ─────────────────────────────
function broadcast(data) {
  const msg = JSON.stringify(data);
  for (const ws of wsClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function delay(ms) { return new Promise(r => setTimeout(r, ms)); }

// ─── Start ────────────────────────────────────────────────────
server.listen(PORT, () => {
  gw(`Running on http://localhost:${PORT}`);
  gw(`Replicas: ${REPLICA_URLS.join(', ')}`);
});
