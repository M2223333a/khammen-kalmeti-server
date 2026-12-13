import http from "node:http";
import { WebSocketServer, WebSocket } from "ws";
import crypto from "node:crypto";

const PORT = Number(process.env.PORT || 3000);
const ROOM_TTL_MS = 3 * 60 * 60 * 1000;
const MAX_MESSAGE_BYTES = 16 * 1024;
const MAX_MESSAGES_PER_10S = 80;

const rooms = new Map();
const clients = new Set();

function send(ws, type, data = {}) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ type, ...data }));
}
function validCode(v) {
  return typeof v === "string" && /^[A-Z0-9]{5}$/.test(v);
}
function cleanupRoom(code) {
  const room = rooms.get(code);
  if (!room) return;
  for (const [role, client] of Object.entries(room.players)) {
    if (client && client.readyState !== WebSocket.OPEN) room.players[role] = null;
  }
  if (!room.players.host && !room.players.guest) rooms.delete(code);
}
function closeRoom(code, reason = "closed") {
  const room = rooms.get(code);
  if (!room) return;
  for (const client of Object.values(room.players)) {
    if (client) send(client, "room_closed", { reason });
  }
  rooms.delete(code);
}
function rateAllowed(ws) {
  const now = Date.now();
  ws.rate = (ws.rate || []).filter(t => now - t < 10_000);
  if (ws.rate.length >= MAX_MESSAGES_PER_10S) return false;
  ws.rate.push(now);
  return true;
}

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size, clients: clients.size }));
  }
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("Khammen Kalmeti game server");
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_MESSAGE_BYTES,
  perMessageDeflate: false
});

wss.on("connection", (ws) => {
  clients.add(ws);
  ws.id = crypto.randomUUID();
  ws.roomCode = null;
  ws.role = null;
  ws.isAlive = true;

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    if (!rateAllowed(ws)) {
      send(ws, "error", { code: "rate_limited", message: "Too many messages" });
      return;
    }
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch {
      send(ws, "error", { code: "bad_json" }); return;
    }
    if (!msg || typeof msg.type !== "string") {
      send(ws, "error", { code: "bad_message" }); return;
    }

    if (msg.type === "create_room" || msg.type === "join_room") {
      if (ws.roomCode) {
        send(ws, "error", { code: "already_in_room" }); return;
      }
      const code = String(msg.code || "").toUpperCase();
      if (!validCode(code)) {
        send(ws, "error", { code: "invalid_code" }); return;
      }

      let room = rooms.get(code);
      if (msg.type === "create_room") {
        if (room && Date.now() - room.updatedAt < ROOM_TTL_MS) {
          send(ws, "error", { code: "room_exists" }); return;
        }
        if (room) closeRoom(code, "expired");
        room = { code, players: { host: ws, guest: null }, updatedAt: Date.now(), seq: 0 };
        rooms.set(code, room);
        ws.roomCode = code; ws.role = "host";
        send(ws, "room_created", { code, role: "host" });
        return;
      }

      if (!room || Date.now() - room.updatedAt >= ROOM_TTL_MS) {
        send(ws, "error", { code: "room_not_found" }); return;
      }
      if (room.players.guest && room.players.guest.readyState === WebSocket.OPEN) {
        send(ws, "error", { code: "room_full" }); return;
      }
      room.players.guest = ws;
      room.updatedAt = Date.now();
      ws.roomCode = code; ws.role = "guest";
      send(ws, "room_joined", { code, role: "guest" });
      send(room.players.host, "peer_joined", { role: "guest" });
      return;
    }

    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    if (!room || room.players[ws.role] !== ws) {
      send(ws, "error", { code: "not_in_room" }); return;
    }
    room.updatedAt = Date.now();

    if (msg.type === "game_data") {
      const targetRole = ws.role === "host" ? "guest" : "host";
      const target = room.players[targetRole];
      if (!target || target.readyState !== WebSocket.OPEN) {
        send(ws, "error", { code: "peer_offline" }); return;
      }
      if (typeof msg.data !== "object" || msg.data === null || Array.isArray(msg.data)) {
        send(ws, "error", { code: "invalid_data" }); return;
      }
      room.seq += 1;
      send(target, "game_data", { from: ws.role, seq: room.seq, data: msg.data });
      return;
    }

    if (msg.type === "leave_room") {
      const code = ws.roomCode;
      const role = ws.role;
      room.players[role] = null;
      ws.roomCode = null; ws.role = null;
      const other = room.players[role === "host" ? "guest" : "host"];
      if (other) send(other, "peer_left", { role });
      cleanupRoom(code);
      send(ws, "left_room");
      return;
    }

    if (msg.type === "heartbeat") {
      send(ws, "heartbeat_ack", { at: Date.now() });
      return;
    }

    send(ws, "error", { code: "unknown_type" });
  });

  ws.on("close", () => {
    clients.delete(ws);
    if (ws.roomCode) {
      const code = ws.roomCode;
      const room = rooms.get(code);
      if (room && room.players[ws.role] === ws) {
        room.players[ws.role] = null;
        const other = room.players[ws.role === "host" ? "guest" : "host"];
        if (other) send(other, "peer_left", { role: ws.role });
        cleanupRoom(code);
      }
    }
  });
});

const heartbeat = setInterval(() => {
  for (const ws of clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (now - room.updatedAt > ROOM_TTL_MS) closeRoom(code, "expired");
  }
}, 30_000);

server.on("close", () => clearInterval(heartbeat));
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Khammen Kalmeti server listening on ${PORT}`);
});
