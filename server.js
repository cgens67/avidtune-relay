const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;

const rooms = new Map();
const pinRegistry = new Map();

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

wss.on('connection', (ws, req) => {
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
      room = { hostWs: ws, guests: new Map(), sessionKey, pin };
      rooms.set(sessionId, room);
    } else {
      room.hostWs = ws;
      room.sessionKey = sessionKey;
      if (pin) room.pin = pin;
    }

    if (pin) {
      pinRegistry.set(pin, {
        sessionId,
        sessionKey,
        hostName: decodeURIComponent(name),
        serverUrl: `https://${req.headers.host}`,
        createdAt: Date.now()
      });
    }

    ws.on('message', (data) => {
      try {
        const payload = JSON.parse(data.toString());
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
      } catch (e) {
        for (const { ws: guestWs } of room.guests.values()) {
          if (guestWs.readyState === WebSocket.OPEN) {
            guestWs.send(data.toString());
          }
        }
      }
    });

    ws.on('close', () => {
      if (room.pin) {
        pinRegistry.delete(room.pin);
      }

      // Automatically promote earliest joined guest to host
      if (room.guests.size > 0) {
        const sortedGuests = Array.from(room.guests.entries()).sort(
          (a, b) => a[1].joinedAt - b[1].joinedAt
        );

        const [newHostId, newHostInfo] = sortedGuests[0];
        room.guests.delete(newHostId);
        room.hostWs = newHostInfo.ws;

        if (newHostInfo.ws.readyState === WebSocket.OPEN) {
          newHostInfo.ws.send(JSON.stringify({ type: 'promoted_to_host' }));
        }
      } else {
        rooms.delete(sessionId);
      }
    });
  } else {
    // Guest connection
    const participantId = `guest_${Date.now()}_${Math.random().toString(36).substr(2, 6)}`;
    const joinedAt = Date.now();

    if (!room) {
      room = { hostWs: null, guests: new Map() };
      rooms.set(sessionId, room);
    }
    room.guests.set(participantId, { ws, joinedAt });

    if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      room.hostWs.send(
        JSON.stringify({
          type: 'guest_connected',
          participantId,
          joinedAt
        })
      );
    }

    ws.on('message', (data) => {
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
        room.hostWs.send(
          JSON.stringify({
            type: 'from_guest',
            participantId,
            message: data.toString()
          })
        );
      }
    });

    ws.on('close', () => {
      room.guests.delete(participantId);
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
        room.hostWs.send(
          JSON.stringify({
            type: 'guest_disconnected',
            participantId
          })
        );
      }
      if (!room.hostWs && room.guests.size === 0) {
        rooms.delete(sessionId);
      }
    });
  }
});

server.listen(PORT, () => {
  console.log(`AvidTune Relay Server running on port ${PORT}`);
});
