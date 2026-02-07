const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.static(path.join(__dirname, 'public')));

// ─── Game State ───
const GOAL = 2000;
const MAX_PLAYERS = 9;
const PLAYER_COLORS = [
  '#6c5ce7','#00b894','#e17055','#0984e3','#fdcb6e',
  '#e84393','#00cec9','#d63031','#a29bfe'
];

let game = createFreshGame();

function createFreshGame() {
  return {
    phase: 'lobby',            // lobby | playing | ended
    players: [],               // { id, name, color, connected }
    currentPlayerIndex: 0,
    turnNumber: 0,
    namedAthletes: [],         // { name, normalizedName, sport, namedBy, playerIndex, timestamp }
    namedAthletesSet: new Set(),
    startTime: null,
    turnTimerSeconds: 30,
    turnDeadline: null,        // timestamp when turn expires
    lastFeedback: null,        // { type, html, pendingOverride: { name, sport } }
  };
}

// Map ws -> playerId
const clients = new Map();
let nextClientId = 1;

// ─── Turn Timer ───
let turnTimeout = null;

function startTurnTimer() {
  clearTimeout(turnTimeout);
  if (game.turnTimerSeconds === 0) {
    game.turnDeadline = null;
    return;
  }
  game.turnDeadline = Date.now() + game.turnTimerSeconds * 1000;
  turnTimeout = setTimeout(() => {
    if (game.phase !== 'playing') return;
    game.lastFeedback = { type: 'error', html: "Time's up! Turn skipped." };
    advanceTurn();
    broadcast(gameState());
  }, game.turnTimerSeconds * 1000);
}

function advanceTurn() {
  clearTimeout(turnTimeout);
  game.currentPlayerIndex = (game.currentPlayerIndex + 1) % game.players.length;
  game.turnNumber++;
  game.lastFeedback = null;
  startTurnTimer();
}

// ─── Name Matching ───
function normalizeName(name) {
  return name.toLowerCase()
    .normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9\s]/g, '')
    .replace(/\s+/g, ' ')
    .trim();
}

// ─── Build state snapshot for clients ───
function gameState() {
  return {
    type: 'game_state',
    phase: game.phase,
    players: game.players.map(p => ({
      id: p.id,
      name: p.name,
      color: p.color,
      connected: p.connected,
      score: game.namedAthletes.filter(a => a.playerIndex === game.players.indexOf(p)).length
    })),
    currentPlayerIndex: game.currentPlayerIndex,
    turnNumber: game.turnNumber,
    totalAthletes: game.namedAthletes.length,
    goal: GOAL,
    namedAthletes: game.namedAthletes,
    startTime: game.startTime,
    turnTimerSeconds: game.turnTimerSeconds,
    turnDeadline: game.turnDeadline,
    lastFeedback: game.lastFeedback,
  };
}

function send(ws, msg) {
  if (ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function broadcast(msg) {
  const data = JSON.stringify(msg);
  for (const [ws] of clients) {
    if (ws.readyState === 1) ws.send(data);
  }
}

// ─── WebSocket Handling ───
wss.on('connection', (ws) => {
  const clientId = nextClientId++;
  clients.set(ws, { id: clientId, playerId: null });

  // Send current state immediately
  send(ws, { ...gameState(), yourClientId: clientId });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const client = clients.get(ws);

    switch (msg.action) {

      case 'join': {
        if (game.phase !== 'lobby') {
          send(ws, { type: 'error', message: 'Game already in progress.' });
          return;
        }
        if (game.players.length >= MAX_PLAYERS) {
          send(ws, { type: 'error', message: 'Game is full (9 players max).' });
          return;
        }
        const name = (msg.name || '').trim().slice(0, 24);
        if (!name) return;

        // Check for duplicate name
        if (game.players.some(p => p.name.toLowerCase() === name.toLowerCase())) {
          send(ws, { type: 'error', message: 'That name is already taken.' });
          return;
        }

        const player = {
          id: clientId,
          name: name,
          color: PLAYER_COLORS[game.players.length],
          connected: true,
        };
        game.players.push(player);
        client.playerId = clientId;
        broadcast(gameState());
        break;
      }

      case 'rejoin': {
        // Allow reconnect to an existing seat by name
        const name = (msg.name || '').trim();
        const existing = game.players.find(p => p.name.toLowerCase() === name.toLowerCase());
        if (existing) {
          existing.connected = true;
          existing.id = clientId;
          client.playerId = clientId;
          broadcast(gameState());
        } else if (game.phase === 'lobby') {
          // Treat as join
          ws.emit('message', JSON.stringify({ action: 'join', name: msg.name }));
        }
        break;
      }

      case 'leave': {
        if (game.phase !== 'lobby') return;
        const idx = game.players.findIndex(p => p.id === client.playerId);
        if (idx !== -1) {
          game.players.splice(idx, 1);
          // Reassign colors
          game.players.forEach((p, i) => p.color = PLAYER_COLORS[i]);
          client.playerId = null;
          broadcast(gameState());
        }
        break;
      }

      case 'start': {
        if (game.phase !== 'lobby' || game.players.length < 2) return;
        if (msg.timerSeconds !== undefined) {
          game.turnTimerSeconds = parseInt(msg.timerSeconds) || 0;
        }
        game.phase = 'playing';
        game.startTime = Date.now();
        game.currentPlayerIndex = 0;
        game.turnNumber = 1;
        startTurnTimer();
        broadcast(gameState());
        break;
      }

      case 'submit': {
        if (game.phase !== 'playing') return;
        // Only current player can submit
        const currentPlayer = game.players[game.currentPlayerIndex];
        if (client.playerId !== currentPlayer.id) {
          send(ws, { type: 'error', message: "It's not your turn!" });
          return;
        }
        const raw = (msg.name || '').trim();
        if (!raw) return;

        const normalized = normalizeName(raw);
        if (game.namedAthletesSet.has(normalized)) {
          game.lastFeedback = { type: 'error', html: `"${escHtml(raw)}" has already been named!` };
          broadcast(gameState());
          return;
        }

        // The client does the API verification and sends the result
        // We trust the client verification + group override system
        game.lastFeedback = { type: 'searching', html: 'Verifying athlete...' };
        broadcast(gameState());
        break;
      }

      case 'verified': {
        // Client confirmed the athlete via API
        if (game.phase !== 'playing') return;
        const currentPlayer = game.players[game.currentPlayerIndex];
        if (client.playerId !== currentPlayer.id) return;

        if (msg.verified) {
          acceptAthlete(msg.athleteName, msg.sport);
        } else {
          game.lastFeedback = {
            type: 'error',
            html: `Could not verify "${escHtml(msg.athleteName)}" as a professional athlete.`,
            pendingOverride: { name: msg.athleteName, sport: msg.sport || 'Unknown Sport' }
          };
          broadcast(gameState());
        }
        break;
      }

      case 'override': {
        // Any player can trigger group override
        if (game.phase !== 'playing') return;
        if (!game.lastFeedback?.pendingOverride) return;
        const { name, sport } = game.lastFeedback.pendingOverride;
        acceptAthlete(name, sport);
        break;
      }

      case 'skip': {
        if (game.phase !== 'playing') return;
        const cp = game.players[game.currentPlayerIndex];
        if (client.playerId !== cp.id) return;
        game.lastFeedback = { type: 'error', html: 'Turn skipped.' };
        advanceTurn();
        broadcast(gameState());
        break;
      }

      case 'end_game': {
        if (game.phase !== 'playing') return;
        game.phase = 'ended';
        clearTimeout(turnTimeout);
        broadcast(gameState());
        break;
      }

      case 'reset': {
        game = createFreshGame();
        clearTimeout(turnTimeout);
        // Disconnect all player IDs
        for (const [, c] of clients) c.playerId = null;
        broadcast(gameState());
        break;
      }
    }
  });

  ws.on('close', () => {
    const client = clients.get(ws);
    if (client?.playerId) {
      const player = game.players.find(p => p.id === client.playerId);
      if (player) player.connected = false;
      broadcast(gameState());
    }
    clients.delete(ws);
  });
});

function acceptAthlete(name, sport) {
  const normalized = normalizeName(name);
  if (game.namedAthletesSet.has(normalized)) return;

  const entry = {
    name, normalizedName: normalized, sport,
    namedBy: game.players[game.currentPlayerIndex].name,
    playerIndex: game.currentPlayerIndex,
    timestamp: Date.now()
  };
  game.namedAthletes.push(entry);
  game.namedAthletesSet.add(normalized);

  const sportBadge = `<span style="display:inline-block;background:#242836;color:#f0f0f0;padding:2px 10px;border-radius:20px;font-size:.8rem;margin-left:8px;font-weight:500;">${escHtml(sport)}</span>`;
  game.lastFeedback = { type: 'success', html: `${escHtml(name)} ${sportBadge}` };

  if (game.namedAthletes.length >= GOAL) {
    game.phase = 'ended';
    clearTimeout(turnTimeout);
  } else {
    advanceTurn();
  }
  broadcast(gameState());
}

function escHtml(str) {
  return str.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

// ─── Start ───
const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log('');
  console.log('===========================================');
  console.log('   NAME 2000 ATHLETES!');
  console.log('===========================================');
  console.log('');
  console.log(`   Local:    http://localhost:${PORT}`);

  // Show LAN IP for friends to connect
  const nets = require('os').networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === 'IPv4' && !net.internal) {
        console.log(`   Network:  http://${net.address}:${PORT}`);
      }
    }
  }
  console.log('');
  console.log('   Share the Network URL with your friends!');
  console.log('===========================================');
  console.log('');
});
