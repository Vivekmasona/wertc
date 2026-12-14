const http = require("http");
const express = require("express");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate");
  next();
});

const listeners = new Set();
let webmInitChunk = null;
let liveChunks = 0;
let totalBytes = 0;
let lastChunkAt = 0;

function isLive() {
  return liveChunks > 0 && Date.now() - lastChunkAt < 3500;
}

setInterval(() => {
  for (const res of listeners) {
    if (res.writableEnded || res.destroyed) {
      listeners.delete(res);
    }
  }
}, 4000);

function pipeWebmStream(req, res) {
  req.socket.setNoDelay(true);
  req.socket.setKeepAlive(true, 10000);

  res.writeHead(200, {
    "Content-Type": "audio/webm",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  if (webmInitChunk) {
    try { res.write(webmInitChunk); } catch {}
  }

  listeners.add(res);
  const cleanup = () => listeners.delete(res);
  req.on("close", cleanup);
  req.on("error", cleanup);
  res.on("error", cleanup);
}

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    live: isLive(),
    liveChunks,
    totalBytes,
    hasInitChunk: Boolean(webmInitChunk),
    listeners: listeners.size
  });
});

app.get("/status", (req, res) => {
  res.status(200).json({
    live: isLive(),
    liveChunks,
    totalBytes,
    lastChunkAt
  });
});

app.get("/stream.mp3", (req, res) => {
  pipeWebmStream(req, res);
});

app.get("/feed", (req, res) => {
  pipeWebmStream(req, res);
});

function broadcastChunk(data) {
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  if (!buf || !buf.length) return;

  if (!webmInitChunk) {
    webmInitChunk = Buffer.from(buf);
  }

  liveChunks += 1;
  totalBytes += buf.length;
  lastChunkAt = Date.now();

  for (const res of listeners) {
    if (res.writableEnded || res.destroyed) {
      listeners.delete(res);
      continue;
    }
    if (res.writableLength > 262144) {
      try { res.end(); } catch {}
      listeners.delete(res);
      continue;
    }
    try {
      res.write(buf);
    } catch {
      listeners.delete(res);
    }
  }
}

const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  maxPayload: 2 * 1024 * 1024
});

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (data, isBinary) => {
    if (isBinary || Buffer.isBuffer(data) || data instanceof ArrayBuffer) {
      broadcastChunk(data);
      return;
    }
    try {
      const msg = JSON.parse(data.toString());
      if (msg && msg.type === "ping") {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: "pong" }));
        }
      } else if (msg && msg.type === "stop-stream") {
        webmInitChunk = null;
        lastChunkAt = 0;
      }
    } catch {}
  });

  ws.on("close", () => {
    if (wss.clients.size === 0) {
      webmInitChunk = null;
      lastChunkAt = 0;
    }
  });

  ws.on("error", () => {});
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch {}
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 12000);

server.listen(PORT, "0.0.0.0", () => {
  console.log("BiharFM WebM Stream Relay running on port", PORT);
});
