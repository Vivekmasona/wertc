const http = require("http");
const express = require("express");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate");
  res.setHeader("Pragma", "no-cache");
  res.setHeader("Expires", "0");
  next();
});

const listeners = new Set();
let liveChunks = 0;

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    mode: "zero-storage-direct-relay",
    stream: "/stream.mp3",
    listeners: listeners.size,
    liveChunks
  });
});

// Direct live stream endpoint (no history sent, pure real-time feed)
app.get("/stream.mp3", (req, res) => {
  req.socket.setNoDelay(true);
  req.socket.setKeepAlive(true, 15000);

  res.writeHead(200, {
    "Content-Type": "audio/webm",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  listeners.add(res);

  const cleanup = () => {
    listeners.delete(res);
  };

  req.on("close", cleanup);
  req.on("error", cleanup);
  res.on("error", cleanup);
});

function relayLiveChunk(data) {
  if (!listeners.size) return;

  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  if (!buf || !buf.length) return;

  liveChunks += 1;

  for (const res of listeners) {
    if (res.writableEnded || res.destroyed) {
      listeners.delete(res);
      continue;
    }

    // Prevent slow/stalled clients from filling up memory on free tier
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
  ws.on("message", (data, isBinary) => {
    if (isBinary || Buffer.isBuffer(data) || data instanceof ArrayBuffer) {
      relayLiveChunk(data);
    }
  });

  ws.on("error", () => {});
});

server.listen(PORT, () => {
  console.log("Lightweight Live FM Relay running on port", PORT);
});
