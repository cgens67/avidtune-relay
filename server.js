const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const HEARTBEAT_INTERVAL_MS = 20000;
const HOST_GRACE_MS = 15000;

const rooms = new Map();
const pinRegistry = new Map();

function safeDecode(str, fallback = 'Host') {
  try {
    return decodeURIComponent(str);
  } catch {
    return str || fallback;
  }
}

setInterval(() => {
  const now = Date.now();
  for (const [pin, info] of pinRegistry.entries()) {
    if (now - info.createdAt > 24 * 60 * 60 * 1000) {
      pinRegistry.delete(pin);
    }
  }
}, 60 * 60 * 1000);

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (url.pathname === '/' || url.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', activeRooms: rooms.size, activePins: pinRegistry.size }));
    return;
  }

  if (url.pathname.startsWith('/pin/')) {
    const pin = url.pathname.replace('/pin/', '').trim();
    const pinData = pinRegistry.get(pin);
    if (pinData) {
      res.writeHead(200, {
        'Content-Type': 'application/json',
        'Access-Control-Allow-Origin': '*'
      });
      res.end(JSON.stringify(pinData));
    } else {
      res.writeHead(404, {
        'Content-Type': 'application/json',
        'Access-Control-Allow-Origin': '*'
      });
      res.end(JSON.stringify({ error: 'PIN not found or expired' }));
    }
    return;
  }

  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ noServer: true });

// Keepalive ping/pong so cloud proxies don't silently drop idle sockets
const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, HEARTBEAT_INTERVAL_MS);

wss.on('close', () => clearInterval(heartbeatInterval));

server.on('upgrade', (request, socket, head) => {
  const url = new URL(request.url, `http://${request.headers.host}`);
  if (url.pathname === '/together/relay') {
    wss.handleUpgrade(request, socket, head, (ws) => {
      wss.emit('connection', ws, request);
    });
  } else {
    socket.destroy();
  }
});

function attachHostHandlers(ws, room, sessionId) {
  ws.removeAllListeners('message');
  ws.removeAllListeners('close');

  ws.on('message', (data) => {
    const raw = data.toString();
    try {
      const payload = JSON.parse(raw);
      if (payload.type === 'broadcast') {
        for (const { ws: guestWs } of room.guests.values()) {
          if (guestWs.readyState === WebSocket.OPEN) {
            guestWs.send(payload.message);
          }
        }
      } else if (payload.type === 'to_guest') {
        const target = room.guests.get(payload.participantId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          target.ws.send(payload.message);
        }
      }
    } catch {
      for (const { ws: guestWs } of room.guests.values()) {
        if (guestWs.readyState === WebSocket.OPEN) {
          guestWs.send(raw);
        }
      }
    }
  });

  ws.on('close', () => {
    // Ignore stale close if a newer host socket already took over
    if (room.hostWs !== ws) return;
    room.hostWs = null;

    if (room.hostGraceTimer) clearTimeout(room.hostGraceTimer);
    room.hostGraceTimer = setTimeout(() => {
      room.hostGraceTimer = null;
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) return;

      if (room.guests.size > 0) {
        const sortedGuests = Array.from(room.guests.entries()).sort(
          (a, b) => a[1].joinedAt - b[1].joinedAt
        );
        const [newHostId, newHostInfo] = sortedGuests[0];
        room.guests.delete(newHostId);
        room.hostWs = newHostInfo.ws;
        attachHostHandlers(newHostInfo.ws, room, sessionId);

        if (newHostInfo.ws.readyState === WebSocket.OPEN) {
          newHostInfo.ws.send(JSON.stringify({ type: 'promoted_to_host' }));
        }
      } else {
        if (room.pin) pinRegistry.delete(room.pin);
        rooms.delete(sessionId);
      }
    }, HOST_GRACE_MS);
  });
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  const url = new URL(req.url, `http://${req.headers.host}`);
  const sessionId = url.searchParams.get('sessionId');
  const sessionKey = url.searchParams.get('sessionKey');
  const role = url.searchParams.get('role');
  const pin = url.searchParams.get('pin');
  const name = url.searchParams.get('name') || 'Host';

  if (!sessionId) {
    ws.close(1008, 'sessionId required');
    return;
  }

  let room = rooms.get(sessionId);

  if (role === 'host') {
    if (!room) {
      room = { hostWs: ws, guests: new Map(), sessionKey, pin, hostGraceTimer: null };
      rooms.set(sessionId, room);
    } else {
      if (room.hostGraceTimer) {
        clearTimeout(room.hostGraceTimer);
        room.hostGraceTimer = null;
      }
      room.hostWs = ws;
      if (sessionKey) room.sessionKey = sessionKey;
      if (pin) room.pin = pin;
    }

    if (room.pin) {
      pinRegistry.set(room.pin, {
        sessionId,
        sessionKey: room.sessionKey,
        hostName: safeDecode(name),
        serverUrl: `https://${req.headers.host}`,
        createdAt: Date.now()
      });
    }

    attachHostHandlers(ws, room, sessionId);

    // Re-announce any already-connected guests so host rebuilds direct channels
    for (const [participantId, guestInfo] of room.guests.entries()) {
      if (guestInfo.ws.readyState === WebSocket.OPEN && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          type: 'guest_connected',
          participantId,
          joinedAt: guestInfo.joinedAt
        }));
      }
    }
  } else {
    const participantId = `guest_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    const joinedAt = Date.now();

    if (!room) {
      room = { hostWs: null, guests: new Map(), hostGraceTimer: null };
      rooms.set(sessionId, room);
    }
    room.guests.set(participantId, { ws, joinedAt });

    if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      room.hostWs.send(JSON.stringify({
        type: 'guest_connected',
        participantId,
        joinedAt
      }));
    }

    ws.on('message', (data) => {
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
        room.hostWs.send(JSON.stringify({
          type: 'from_guest',
          participantId,
          message: data.toString()
        }));
      }
    });

    ws.on('close', () => {
      if (!room.guests.delete(participantId)) return;
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
        room.hostWs.send(JSON.stringify({
          type: 'guest_disconnected',
          participantId
        }));
      }
      if (!room.hostWs && !room.hostGraceTimer && room.guests.size === 0) {
        if (room.pin) pinRegistry.delete(room.pin);
        rooms.delete(sessionId);
      }
    });
  }
});

server.listen(PORT, () => {
  console.log(`AvidTune Relay Server running on port ${PORT}`);
});
