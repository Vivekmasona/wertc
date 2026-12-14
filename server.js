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

const rawStreamClients = new Set();
let webmInitChunk = null;
let liveChunks = 0;

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    rawFeed: "/feed",
    streamPage: "/stream.mp3",
    hasInitChunk: Boolean(webmInitChunk),
    listeners: rawStreamClients.size,
    liveChunks
  });
});

// Raw binary chunk feed consumed by <audio> and Web Audio listener
app.get("/feed", (req, res) => {
  req.socket.setNoDelay(true);
  req.socket.setKeepAlive(true, 15000);

  res.writeHead(200, {
    "Content-Type": "audio/webm",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  if (webmInitChunk) {
    try {
      res.write(webmInitChunk);
    } catch {}
  }

  rawStreamClients.add(res);

  const cleanup = () => {
    rawStreamClients.delete(res);
  };

  req.on("close", cleanup);
  req.on("error", cleanup);
  res.on("error", cleanup);
});

// Direct /stream.mp3 endpoint: serves a clean player page on browser GET
// or raw stream if Accept header requests audio/*
app.get("/stream.mp3", (req, res) => {
  const accept = String(req.headers.accept || "");
  if (accept.includes("audio/") && !accept.includes("text/html")) {
    req.socket.setNoDelay(true);
    res.writeHead(200, {
      "Content-Type": "audio/webm",
      "Transfer-Encoding": "chunked",
      "Connection": "keep-alive",
      "Cache-Control": "no-store"
    });
    if (webmInitChunk) {
      try { res.write(webmInitChunk); } catch {}
    }
    rawStreamClients.add(res);
    const cleanup = () => rawStreamClients.delete(res);
    req.on("close", cleanup);
    req.on("error", cleanup);
    res.on("error", cleanup);
    return;
  }

  res.status(200).type("html").send(`<!doctype html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1.0" />
  <title>BiharFM Live Stream</title>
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
      gap: 16px;
      padding: 20px;
    }
    h2 { font-size: 1.15rem; font-weight: 800; }
    p { font-size: 0.85rem; color: #a1a1aa; }
    audio { width: 100%; max-width: 420px; }
  </style>
</head>
<body>
  <h2>BiharFM Studio Live</h2>
  <p id="st">Tap Play to listen live</p>
  <audio id="aud" src="/feed" controls autoplay playsinline></audio>
  <script>
    const aud = document.getElementById("aud");
    const st = document.getElementById("st");
    aud.addEventListener("playing", () => { st.textContent = "Live Audio Playing"; });
    aud.addEventListener("waiting", () => { st.textContent = "Connecting to live stream..."; });
    aud.addEventListener("error", () => { st.textContent = "Stream offline — start broadcast on Host"; });
  </script>
</body>
</html>`);
});

function relayLiveChunk(data) {
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  if (!buf || !buf.length) return;

  // Store only the first WebM init segment so late listeners can decode Opus
  if (!webmInitChunk) {
    webmInitChunk = Buffer.from(buf);
  }

  liveChunks += 1;

  for (const res of rawStreamClients) {
    if (res.writableEnded || res.destroyed) {
      rawStreamClients.delete(res);
      continue;
    }
    if (res.writableLength > 262144) {
      try { res.end(); } catch {}
      rawStreamClients.delete(res);
      continue;
    }
    try {
      res.write(buf);
    } catch {
      rawStreamClients.delete(res);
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
      return;
    }
    try {
      const msg = JSON.parse(data.toString());
      if (msg && msg.type === "stop-stream") {
        webmInitChunk = null;
      }
    } catch {}
  });

  ws.on("close", () => {
    if (wss.clients.size === 0) {
      webmInitChunk = null;
    }
  });

  ws.on("error", () => {});
});

server.listen(PORT, () => {
  console.log("BiharFM Live Relay listening on port", PORT);
});
