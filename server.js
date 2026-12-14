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

const streamClients = new Set();
let webmInitChunk = null;
let liveChunks = 0;
let bytesSent = 0;
let lastChunkAt = 0;

function isStreamLive() {
  return Date.now() - lastChunkAt < 4000 && liveChunks > 0;
}

setInterval(() => {
  for (const res of streamClients) {
    if (res.writableEnded || res.destroyed) {
      streamClients.delete(res);
    }
  }
}, 5000);

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    live: isStreamLive(),
    streamUrl: "/stream.mp3",
    playerUrl: "/player",
    wsClients: streamClients.size,
    liveChunks,
    bytesSent,
    hasInitChunk: Boolean(webmInitChunk)
  });
});

app.get("/status", (req, res) => {
  res.status(200).json({
    live: isStreamLive(),
    liveChunks,
    bytesSent,
    lastChunkAt
  });
});

// Direct stream endpoint for <audio src="https://wertc.onrender.com/stream.mp3">
app.get("/stream.mp3", (req, res) => {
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

  streamClients.add(res);
  const cleanup = () => streamClients.delete(res);
  req.on("close", cleanup);
  req.on("error", cleanup);
  res.on("error", cleanup);
});

// Auto-play listener / iframe page
app.get("/player", (req, res) => {
  res.status(200).type("html").send(`<!doctype html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1.0" />
  <title>BiharFM Live Player</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      min-height: 100dvh;
      background: #070709;
      color: #f4f4f6;
      font-family: system-ui, -apple-system, sans-serif;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      gap: 12px;
      padding: 16px;
      text-align: center;
    }
    .status { font-size: 0.85rem; color: #a1a1aa; }
    .status.live { color: #00e676; font-weight: 700; }
    audio { width: 100%; max-width: 420px; }
  </style>
</head>
<body>
  <div id="st" class="status">Connecting to stream...</div>
  <audio id="aud" controls playsinline preload="none"></audio>
  <script>
    const aud = document.getElementById("aud");
    const st = document.getElementById("st");
    let wasLive = false;

    async function startStream() {
      aud.src = "/stream.mp3?t=" + Date.now();
      aud.load();
      try {
        aud.muted = false;
        await aud.play();
        st.textContent = "LIVE ON AIR";
        st.className = "status live";
      } catch {
        try {
          aud.muted = true;
          await aud.play();
          st.textContent = "LIVE (Tap anywhere for sound)";
          st.className = "status live";
        } catch {
          st.textContent = "Tap Play to listen";
          st.className = "status";
        }
      }
    }

    function unmute() {
      if (aud.muted) {
        aud.muted = false;
        aud.play().catch(() => {});
        st.textContent = "LIVE ON AIR";
        st.className = "status live";
      }
    }

    document.addEventListener("pointerdown", unmute, { passive: true });
    document.addEventListener("keydown", unmute, { passive: true });

    async function checkStatus() {
      try {
        const r = await fetch("/status", { cache: "no-store" });
        const d = await r.json();
        if (d.live && !wasLive) {
          wasLive = true;
          await startStream();
        } else if (!d.live && wasLive) {
          wasLive = false;
          aud.pause();
          aud.removeAttribute("src");
          aud.load();
          st.textContent = "Stream offline — waiting for host...";
          st.className = "status";
        }
      } catch {}
    }

    checkStatus();
    setInterval(checkStatus, 1000);
  </script>
</body>
</html>`);
});

function relayLiveChunk(data) {
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  if (!buf || !buf.length) return;

  if (!webmInitChunk) {
    webmInitChunk = Buffer.from(buf);
  }
  liveChunks += 1;
  lastChunkAt = Date.now();

  for (const res of streamClients) {
    if (res.writableEnded || res.destroyed) {
      streamClients.delete(res);
      continue;
    }
    if (res.writableLength > 262144) {
      try { res.end(); } catch {}
      streamClients.delete(res);
      continue;
    }
    try {
      res.write(buf);
      bytesSent += buf.length;
    } catch {
      streamClients.delete(res);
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
      relayLiveChunk(data);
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
  console.log("BiharFM Relay running on port", PORT);
});
