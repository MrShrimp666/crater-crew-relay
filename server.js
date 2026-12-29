"use strict";

const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number.parseInt(process.env.PORT || "8765", 10) || 8765;
const HOST = "0.0.0.0";
const MAX_PLAYERS = 4;
const CODE_LENGTH = 6;
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

const MAX_CONTROL_BYTES = 2048;
const MAX_BINARY_BYTES = 64 * 1024;
const CTRL_WINDOW_MS = 10000;
const CTRL_MAX_PER_WINDOW = 60;
const BIN_WINDOW_MS = 1000;
const BIN_MAX_PER_WINDOW = 3000;
const STALE_ROOM_IDLE_MS = 30 * 60 * 1000;
const REAPER_INTERVAL_MS = 60 * 1000;

/** @type {Map<string, { code: string, hostWs: WebSocket, peers: Map<number, WebSocket>, nextPeerId: number, lastActivityMs: number }>} */
const rooms = new Map();

function normalizeRoomCode(raw) {
  return String(raw || "")
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, "")
    .slice(0, CODE_LENGTH);
}

function generateUniqueRoomCode() {
  for (let attempt = 0; attempt < 256; attempt += 1) {
    let code = "";
    for (let i = 0; i < CODE_LENGTH; i += 1) {
      code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    }
    if (!rooms.has(code)) {
      return code;
    }
  }
  throw new Error("Exhausted room code space");
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload), { binary: false });
  }
}

function sendBinaryPacket(ws, outBuf) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(outBuf, { binary: true });
  }
}

function checkRateLimit(ws, isBinary) {
  const now = Date.now();
  if (isBinary) {
    if (!ws._binWindowStart || now - ws._binWindowStart >= BIN_WINDOW_MS) {
      ws._binWindowStart = now;
      ws._binCount = 0;
    }
    ws._binCount += 1;
    if (ws._binCount > BIN_MAX_PER_WINDOW) {
      return false;
    }
    return true;
  }

  if (!ws._ctrlWindowStart || now - ws._ctrlWindowStart >= CTRL_WINDOW_MS) {
    ws._ctrlWindowStart = now;
    ws._ctrlCount = 0;
  }
  ws._ctrlCount += 1;
  if (ws._ctrlCount > CTRL_MAX_PER_WINDOW) {
    return false;
  }
  return true;
}

function cleanupSocketRoomMembership(ws) {
  const code = ws._roomCode;
  const peerId = ws._peerId;
  if (!code) {
    return;
  }
  ws._roomCode = null;
  ws._peerId = null;

  const room = rooms.get(code);
  if (!room) {
    return;
  }

  if (peerId === 1) {
    for (const [cid, clientWs] of room.peers.entries()) {
      if (cid !== 1) {
        sendJson(clientWs, { type: "host_disconnected" });
        clientWs._roomCode = null;
        clientWs._peerId = null;
        try {
          clientWs.close(1000, "Host disconnected");
        } catch (_err) {
          // ignore close errors
        }
      }
    }
    room.peers.clear();
    rooms.delete(code);
    return;
  }

  if (room.peers.has(peerId)) {
    room.peers.delete(peerId);
    room.lastActivityMs = Date.now();
    sendJson(room.hostWs, { type: "peer_disconnected", peer_id: peerId });
  }
}

function handleTextControl(ws, rawText) {
  if (Buffer.byteLength(rawText, "utf8") > MAX_CONTROL_BYTES) {
    sendJson(ws, { type: "error", message: "Control message too large." });
    try {
      ws.close(1009, "Control payload too large");
    } catch (_err) {
      // ignore
    }
    return;
  }

  let msg;
  try {
    msg = JSON.parse(rawText);
  } catch (_err) {
    sendJson(ws, { type: "error", message: "Malformed control message." });
    return;
  }

  if (!msg || typeof msg.type !== "string") {
    sendJson(ws, { type: "error", message: "Missing control message type." });
    return;
  }

  if (msg.type === "host") {
    if (ws._roomCode) {
      cleanupSocketRoomMembership(ws);
    }
    const code = generateUniqueRoomCode();
    const room = {
      code,
      hostWs: ws,
      peers: new Map([[1, ws]]),
      nextPeerId: 2,
      lastActivityMs: Date.now(),
    };
    rooms.set(code, room);
    ws._roomCode = code;
    ws._peerId = 1;
    sendJson(ws, { type: "hosted", code, peer_id: 1 });
    return;
  }

  if (msg.type === "join") {
    if (ws._roomCode) {
      cleanupSocketRoomMembership(ws);
    }
    const code = normalizeRoomCode(msg.code);
    if (code.length !== CODE_LENGTH) {
      sendJson(ws, { type: "error", message: "Invalid room code format." });
      return;
    }
    const room = rooms.get(code);
    if (!room) {
      sendJson(ws, { type: "error", message: "Room code not found." });
      return;
    }
    if (room.peers.size >= MAX_PLAYERS) {
      sendJson(ws, { type: "error", message: `Room is full (${MAX_PLAYERS}/${MAX_PLAYERS} players).` });
      return;
    }
    const peerId = room.nextPeerId;
    room.nextPeerId += 1;
    room.lastActivityMs = Date.now();
    room.peers.set(peerId, ws);
    ws._roomCode = code;
    ws._peerId = peerId;
    sendJson(ws, { type: "joined", code: room.code, peer_id: peerId });
    sendJson(room.hostWs, { type: "peer_connected", peer_id: peerId });
    return;
  }

  if (msg.type === "kick") {
    if (!ws._roomCode || ws._peerId !== 1) {
      return;
    }
    const room = rooms.get(ws._roomCode);
    if (!room) {
      return;
    }
    room.lastActivityMs = Date.now();
    const targetId = Number(msg.peer_id);
    if (!Number.isInteger(targetId) || targetId <= 1) {
      return;
    }
    const targetWs = room.peers.get(targetId);
    if (targetWs) {
      try {
        targetWs.close(4001, "Removed by host");
      } catch (_err) {
        // ignore
      }
    }
  }
}

function handleBinaryForward(ws, data) {
  const code = ws._roomCode;
  const senderId = ws._peerId;
  if (!code || !senderId) {
    return;
  }
  const room = rooms.get(code);
  if (!room) {
    return;
  }
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  if (buf.length < 6 || buf.length > MAX_BINARY_BYTES) {
    return;
  }

  room.lastActivityMs = Date.now();
  const targetPeer = buf.readInt32LE(0);
  const outBuf = Buffer.allocUnsafe(buf.length);
  buf.copy(outBuf, 4, 4);
  outBuf.writeInt32LE(senderId, 0);

  if (senderId === 1) {
    if (targetPeer === 0) {
      for (const [pid, peerWs] of room.peers.entries()) {
        if (pid !== 1) {
          sendBinaryPacket(peerWs, outBuf);
        }
      }
    } else if (targetPeer > 1) {
      const targetWs = room.peers.get(targetPeer);
      if (targetWs) {
        sendBinaryPacket(targetWs, outBuf);
      }
    } else if (targetPeer < 0) {
      const excludedPeer = -targetPeer;
      for (const [pid, peerWs] of room.peers.entries()) {
        if (pid !== 1 && pid !== excludedPeer) {
          sendBinaryPacket(peerWs, outBuf);
        }
      }
    }
    return;
  }

  if (targetPeer === 1 || targetPeer === 0) {
    sendBinaryPacket(room.hostWs, outBuf);
  } else if (targetPeer > 1 && targetPeer !== senderId) {
    const targetWs = room.peers.get(targetPeer);
    if (targetWs) {
      sendBinaryPacket(targetWs, outBuf);
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/" || req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        status: "ok",
        rooms: rooms.size,
        max_players: MAX_PLAYERS,
        uptime_s: Math.floor(process.uptime()),
      })
    );
    return;
  }
  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "Not found" }));
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_BINARY_BYTES,
});

wss.on("connection", (ws) => {
  ws._isAlive = true;
  ws._roomCode = null;
  ws._peerId = null;
  ws._ctrlWindowStart = 0;
  ws._ctrlCount = 0;
  ws._binWindowStart = 0;
  ws._binCount = 0;

  ws.on("pong", () => {
    ws._isAlive = true;
  });

  ws.on("message", (data, isBinary) => {
    if (!checkRateLimit(ws, isBinary)) {
      sendJson(ws, { type: "error", message: "Rate limit exceeded." });
      try {
        ws.close(4008, "Rate limit exceeded");
      } catch (_err) {
        // ignore
      }
      return;
    }
    if (isBinary) {
      handleBinaryForward(ws, data);
    } else {
      handleTextControl(ws, data.toString("utf8"));
    }
  });

  ws.on("close", () => {
    cleanupSocketRoomMembership(ws);
  });

  ws.on("error", () => {
    cleanupSocketRoomMembership(ws);
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws._isAlive === false) {
      cleanupSocketRoomMembership(ws);
      ws.terminate();
      continue;
    }
    ws._isAlive = false;
    ws.ping();
  }
}, 30000);
heartbeat.unref();

const staleReaper = setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    const hostDead = !room.hostWs || room.hostWs.readyState !== WebSocket.OPEN;
    const idleTooLong = now - room.lastActivityMs > STALE_ROOM_IDLE_MS;
    if (hostDead || idleTooLong) {
      for (const [cid, peerWs] of room.peers.entries()) {
        peerWs._roomCode = null;
        peerWs._peerId = null;
        try {
          peerWs.close(4002, idleTooLong ? "Room expired due to inactivity" : "Host disconnected");
        } catch (_err) {
          // ignore
        }
      }
      room.peers.clear();
      rooms.delete(code);
    }
  }
}, REAPER_INTERVAL_MS);
staleReaper.unref();

server.listen(PORT, HOST, () => {
  console.log(`[relay-server] Listening on ${HOST}:${PORT} (MAX_PLAYERS=${MAX_PLAYERS})`);
});
