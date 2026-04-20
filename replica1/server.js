// ============================================================
// Mini-RAFT Replica Node
// Each replica runs this file; identity comes from env vars.
// ============================================================
const express = require('express');
const axios   = require('axios');

const app = express();
app.use(express.json());

// ─── Config ──────────────────────────────────────────────────
const REPLICA_ID   = process.env.REPLICA_ID  || 'replica1';
const PORT         = parseInt(process.env.PORT) || 4001;
const PEERS        = (process.env.PEERS || '').split(',').filter(Boolean);
const GATEWAY_URL  = process.env.GATEWAY_URL || 'http://gateway:3000';

const HEARTBEAT_INTERVAL   = 150;   // ms
const ELECTION_TIMEOUT_MIN = 500;   // ms
const ELECTION_TIMEOUT_MAX = 800;   // ms

// ─── RAFT State ───────────────────────────────────────────────
let role            = 'follower';   // follower | candidate | leader
let currentTerm     = 0;
let votedFor        = null;
let log             = [];           // [{term, index, data}]
let commitIndex     = -1;
let currentLeaderId = null;

let lastHeartbeatTime     = Date.now();
let currentElectionTimeout = randomTimeout();
let heartbeatIntervalId   = null;

// ─── Helpers ─────────────────────────────────────────────────
function randomTimeout() {
  return ELECTION_TIMEOUT_MIN +
         Math.random() * (ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN);
}

function resetHeartbeatTimer() {
  lastHeartbeatTime      = Date.now();
  currentElectionTimeout = randomTimeout();
}

function rl(msg) {
  console.log(`[${REPLICA_ID}|T${currentTerm}|${role.toUpperCase().padEnd(9)}] ${msg}`);
}

function majority() {
  // With 3 nodes total (self + 2 peers), majority = 2
  return Math.floor((PEERS.length + 1) / 2) + 1;
}

// ─── Election ─────────────────────────────────────────────────
async function startElection() {
  if (role === 'leader') return;

  role            = 'candidate';
  currentTerm    += 1;
  votedFor        = REPLICA_ID;
  currentLeaderId = null;
  resetHeartbeatTimer();

  rl(`Starting election for term ${currentTerm}`);

  const lastLogIndex = log.length - 1;
  const lastLogTerm  = log.length > 0 ? log[log.length - 1].term : 0;

  let votes = 1; // self-vote

  const results = await Promise.all(
    PEERS.map(peer =>
      axios.post(`http://${peer}/request-vote`, {
        term: currentTerm,
        candidateId: REPLICA_ID,
        lastLogIndex,
        lastLogTerm
      }, { timeout: 300 })
        .then(r => (r.data.voteGranted ? 1 : 0))
        .catch(() => 0)
    )
  );

  votes += results.reduce((a, b) => a + b, 0);

  // If role changed while waiting (another leader appeared), abort
  if (role !== 'candidate') {
    rl(`Election aborted — role changed to ${role}`);
    return;
  }

  if (votes >= majority()) {
    becomeLeader();
  } else {
    rl(`Election failed (got ${votes}/${majority()} votes) — split vote, retrying`);
    role = 'follower';
    resetHeartbeatTimer();
  }
}

function becomeLeader() {
  role            = 'leader';
  currentLeaderId = REPLICA_ID;
  rl(`Became LEADER`);

  // Notify gateway
  axios.post(`${GATEWAY_URL}/internal/leader-change`, {
    leaderId:  REPLICA_ID,
    leaderUrl: `http://${REPLICA_ID}:${PORT}`
  }).catch(() => {});

  startHeartbeats();
}

function startHeartbeats() {
  if (heartbeatIntervalId) clearInterval(heartbeatIntervalId);

  heartbeatIntervalId = setInterval(async () => {
    if (role !== 'leader') {
      clearInterval(heartbeatIntervalId);
      heartbeatIntervalId = null;
      return;
    }

    for (const peer of PEERS) {
      axios.post(`http://${peer}/heartbeat`, {
        term:        currentTerm,
        leaderId:    REPLICA_ID,
        commitIndex
      }, { timeout: 100 })
        .then(res => {
          // If follower has fewer committed entries, push missing ones
          if (res.data.logLength !== undefined && res.data.logLength <= commitIndex) {
            syncFollower(peer, res.data.logLength).catch(() => {});
          }
        })
        .catch(() => {});
    }
  }, HEARTBEAT_INTERVAL);
}

// ─── Election Timer (runs every 50ms) ─────────────────────────
setInterval(() => {
  if (role !== 'leader') {
    const elapsed = Date.now() - lastHeartbeatTime;
    if (elapsed > currentElectionTimeout) {
      startElection();
    }
  }
}, 50);

// ─── RPC: RequestVote ─────────────────────────────────────────
app.post('/request-vote', (req, res) => {
  const { term, candidateId, lastLogIndex, lastLogTerm } = req.body;

  if (term > currentTerm) {
    currentTerm = term;
    role        = 'follower';
    votedFor    = null;
  }

  const myLastLogIndex = log.length - 1;
  const myLastLogTerm  = log.length > 0 ? log[log.length - 1].term : 0;

  // Candidate's log must be at least as up-to-date as ours
  const logOk =
    lastLogTerm > myLastLogTerm ||
    (lastLogTerm === myLastLogTerm && lastLogIndex >= myLastLogIndex);

  const voteGranted =
    term >= currentTerm &&
    (votedFor === null || votedFor === candidateId) &&
    logOk;

  if (voteGranted) {
    votedFor = candidateId;
    resetHeartbeatTimer();
    rl(`Voted for ${candidateId} in term ${term}`);
  }

  res.json({ term: currentTerm, voteGranted });
});

// ─── RPC: AppendEntries ───────────────────────────────────────
app.post('/append-entries', (req, res) => {
  const {
    term, leaderId, entry,
    prevLogIndex, prevLogTerm,
    leaderCommitIndex
  } = req.body;

  if (term < currentTerm) {
    return res.json({ success: false, term: currentTerm, logLength: log.length });
  }

  // Accept leader
  if (term > currentTerm) { currentTerm = term; votedFor = null; }
  role            = 'follower';
  currentLeaderId = leaderId;
  resetHeartbeatTimer();

  // Log consistency check
  if (prevLogIndex >= 0) {
    const prev = log[prevLogIndex];
    if (!prev || prev.term !== prevLogTerm) {
      rl(`AppendEntries conflict at prevLogIndex=${prevLogIndex}`);
      return res.json({ success: false, term: currentTerm, logLength: log.length });
    }
  }

  // Append entry (remove any conflicting tail first)
  if (entry) {
    if (log.length > entry.index) {
      log = log.slice(0, entry.index);
    }
    log.push(entry);
    rl(`Appended entry index=${entry.index}`);
  }

  // Advance commit index
  if (leaderCommitIndex !== undefined && leaderCommitIndex > commitIndex) {
    commitIndex = Math.min(leaderCommitIndex, log.length - 1);
  }

  res.json({ success: true, term: currentTerm, logLength: log.length });
});

// ─── RPC: Heartbeat ───────────────────────────────────────────
app.post('/heartbeat', (req, res) => {
  const { term, leaderId, commitIndex: leaderCommit } = req.body;

  if (term < currentTerm) {
    return res.json({ term: currentTerm, success: false, logLength: log.length });
  }

  if (term > currentTerm) { currentTerm = term; votedFor = null; }
  role            = 'follower';
  currentLeaderId = leaderId;
  resetHeartbeatTimer();

  if (leaderCommit > commitIndex && log.length > 0) {
    commitIndex = Math.min(leaderCommit, log.length - 1);
  }

  res.json({ term: currentTerm, success: true, logLength: log.length });
});

// ─── RPC: SyncLog (leader pushes missing entries) ─────────────
app.post('/sync-log', (req, res) => {
  const { entries, leaderCommitIndex } = req.body;

  if (!Array.isArray(entries)) {
    return res.status(400).json({ error: 'entries must be array' });
  }

  let added = 0;
  for (const entry of entries) {
    if (entry.index >= log.length) {
      log.push(entry);
      added++;
    }
  }
  log.sort((a, b) => a.index - b.index);

  if (leaderCommitIndex !== undefined) {
    commitIndex = Math.min(leaderCommitIndex, log.length - 1);
  }

  if (added > 0) {
    rl(`Catch-up: synced ${added} entries, commitIndex=${commitIndex}`);
  }

  res.json({ success: true, logLength: log.length });
});

// GET /sync-log?from=N — follower pulls missing entries from leader
app.get('/sync-log', (req, res) => {
  const fromIndex = parseInt(req.query.from) || 0;
  const entries   = log.slice(fromIndex, commitIndex + 1);
  res.json({ entries, commitIndex });
});

// ─── Stroke Intake (leader only) ─────────────────────────────
app.post('/stroke', async (req, res) => {
  if (role !== 'leader') {
    return res.status(307).json({ error: 'Not leader', leaderId: currentLeaderId });
  }

  const { stroke } = req.body;
  const newIndex   = log.length;
  const entry      = { term: currentTerm, index: newIndex, data: stroke };

  log.push(entry);
  rl(`Replicating stroke index=${newIndex}`);

  const prevLogIndex = newIndex - 1;
  const prevLogTerm  = prevLogIndex >= 0 ? log[prevLogIndex].term : 0;

  let acks = 1; // leader counts itself

  const replicateResults = await Promise.all(
    PEERS.map(peer =>
      axios.post(`http://${peer}/append-entries`, {
        term:             currentTerm,
        leaderId:         REPLICA_ID,
        entry,
        prevLogIndex,
        prevLogTerm,
        leaderCommitIndex: commitIndex
      }, { timeout: 500 })
        .then(r => {
          if (r.data.success) return 1;
          // Follower behind — async catch-up
          if (r.data.logLength < newIndex) {
            syncFollower(peer, r.data.logLength).catch(() => {});
          }
          return 0;
        })
        .catch(() => 0)
    )
  );

  acks += replicateResults.reduce((a, b) => a + b, 0);

  if (acks >= majority()) {
    commitIndex = newIndex;
    rl(`Committed stroke index=${commitIndex} (acks=${acks})`);

    // Broadcast to clients via gateway
    axios.post(`${GATEWAY_URL}/internal/committed-stroke`, {
      stroke,
      index: commitIndex
    }).catch(e => rl(`Gateway notify failed: ${e.message}`));

    return res.json({ committed: true, index: commitIndex });
  } else {
    // Rollback uncommitted entry
    log.pop();
    rl(`Stroke not committed — only ${acks} acks (need ${majority()})`);
    return res.status(503).json({ committed: false, error: 'Not enough replicas' });
  }
});

// Push missing committed entries to a lagging follower
async function syncFollower(peer, fromIndex) {
  const entries = log.slice(fromIndex, commitIndex + 1);
  if (entries.length === 0) return;
  await axios.post(`http://${peer}/sync-log`, {
    entries,
    leaderCommitIndex: commitIndex
  }, { timeout: 1000 });
  rl(`Pushed ${entries.length} catch-up entries to ${peer}`);
}

// ─── Status & Health ──────────────────────────────────────────
app.get('/status', (req, res) => {
  res.json({
    id:         REPLICA_ID,
    role,
    term:       currentTerm,
    leader:     currentLeaderId,
    logLength:  log.length,
    commitIndex,
    peers:      PEERS
  });
});

app.get('/log', (req, res) => {
  res.json({ log: log.slice(0, commitIndex + 1), commitIndex });
});

app.get('/health', (req, res) => res.json({ ok: true }));

// ─── Graceful shutdown ────────────────────────────────────────
process.on('SIGTERM', () => {
  rl('SIGTERM — shutting down gracefully');
  if (heartbeatIntervalId) clearInterval(heartbeatIntervalId);
  process.exit(0);
});

process.on('SIGINT', () => {
  rl('SIGINT — shutting down gracefully');
  if (heartbeatIntervalId) clearInterval(heartbeatIntervalId);
  process.exit(0);
});

// ─── Start ────────────────────────────────────────────────────
app.listen(PORT, () => {
  rl(`Started on port ${PORT} | peers: ${PEERS.join(', ') || 'none'}`);
  resetHeartbeatTimer();
});
