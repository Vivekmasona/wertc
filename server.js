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
let isLive = false;
let lastChunkAt = 0;

function markStaleIfNeeded() {
  if (isLive && Date.now() - lastChunkAt > 4000) {
    isLive = false;
  }
}

setInterval(() => {
  markStaleIfNeeded();
  for (const res of rawStreamClients) {
    if (res.writableEnded || res.destroyed) {
      rawStreamClients.delete(res);
    }
  }
}, 5000);

app.get("/", (req, res) => {
  markStaleIfNeeded();
  res.status(200).json({
    ok: true,
    live: isLive,
    streamUrl: "/stream.mp3",
    rawFeed: "/feed",
    hasInitChunk: Boolean(webmInitChunk),
    listeners: rawStreamClients.size,
    liveChunks
  });
});

app.get("/status", (req, res) => {
  markStaleIfNeeded();
  res.status(200).json({
    live: isLive,
    lastChunkAt,
    liveChunks
  });
});

function pipeRawAudioStream(req, res) {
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

  rawStreamClients.add(res);
  const cleanup = () => rawStreamClients.delete(res);
  req.on("close", cleanup);
  req.on("error", cleanup);
  res.on("error", cleanup);
}

app.get("/feed", (req, res) => {
  pipeRawAudioStream(req, res);
});

app.get("/stream.mp3", (req, res) => {
  const accept = String(req.headers.accept || "");
  if (accept.includes("audio/") && !accept.includes("text/html")) {
    pipeRawAudioStream(req, res);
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
      gap: 14px;
      padding: 20px;
      text-align: center;
    }
    .badge {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 6px 12px;
      border-radius: 999px;
      background: #14141a;
      border: 1px solid #262633;
      font-size: 0.78rem;
      color: #a1a1aa;
    }
    .dot {
      width: 9px;
      height: 9px;
      border-radius: 50%;
      background: #ff4040;
    }
    .dot.on {
      background: #00e676;
      box-shadow: 0 0 10px #00e676;
    }
    h2 { font-size: 1.15rem; font-weight: 800; }
    p { font-size: 0.85rem; color: #a1a1aa; }
    audio { width: 100%; max-width: 420px; margin-top: 4px; }
  </style>
</head>
<body>
  <div class="badge">
    <span id="dot" class="dot"></span>
    <span id="liveText">Waiting for Host</span>
  </div>
  <h2>BiharFM Studio Live</h2>
  <p id="msg">Stream start hote hi automatic play hoga</p>
  <audio id="aud" controls playsinline preload="auto"></audio>

  <script>
    const aud = document.getElementById("aud");
    const dot = document.getElementById("dot");
    const liveText = document.getElementById("liveText");
    const msg = document.getElementById("msg");

    let wasLive = false;
    let attached = false;

    function attachLiveSource() {
      aud.src = "/feed?t=" + Date.now();
      aud.load();
      attached = true;
    }

    async function tryAutoPlay() {
      if (!attached) attachLiveSource();
      try {
        aud.muted = false;
        await aud.play();
        msg.textContent = "Live Audio Playing";
      } catch {
        // Browser autoplay policy fallback: start muted then unmute on interaction
        try {
          aud.muted = true;
          await aud.play();
          msg.textContent = "Playing (Tap to unmute)";
        } catch {
          msg.textContent = "Tap Play to listen live";
        }
      }
    }

    function unmuteOnGesture() {
      if (aud.muted) {
        aud.muted = false;
        aud.play().catch(() => {});
        msg.textContent = "Live Audio Playing";
      }
    }

    document.addEventListener("pointerdown", unmuteOnGesture, { passive: true });
    document.addEventListener("keydown", unmuteOnGesture, { passive: true });

    aud.addEventListener("playing", () => {
      if (!aud.muted) msg.textContent = "Live Audio Playing";
    });

    aud.addEventListener("error", () => {
      attached = false;
      if (wasLive) {
        setTimeout(tryAutoPlay, 600);
      }
    });

    async function pollLiveStatus() {
      try {
        const r = await fetch("/status", { cache: "no-store" });
        const d = await r.json();
        const nowLive = Boolean(d && d.live);

        dot.classList.toggle("on", nowLive);
        liveText.textContent = nowLive ? "LIVE ON AIR" : "STANDBY";

        if (nowLive && !wasLive) {
          wasLive = true;
          attachLiveSource();
          await tryAutoPlay();
        } else if (nowLive && aud.paused) {
          await tryAutoPlay();
        } else if (!nowLive && wasLive) {
          wasLive = false;
          attached = false;
          aud.pause();
          aud.removeAttribute("src");
          aud.load();
          msg.textContent = "Stream paused — waiting for next track...";
        }
      } catch {}
    }

    pollLiveStatus();
    setInterval(pollLiveStatus, 900);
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
  isLive = true;
  lastChunkAt = Date.now();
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
  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });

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
        isLive = false;
        webmInitChunk = null;
      }
    } catch {}
  });

  ws.on("close", () => {
    if (wss.clients.size === 0) {
      isLive = false;
      webmInitChunk = null;
    }
  });

  ws.on("error", () => {});
});

const wsPingInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch {}
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 12000);

server.on("close", () => clearInterval(wsPingInterval));

server.listen(PORT, "0.0.0.0", () => {
  console.log("BiharFM Instant Relay listening on port", PORT);
});
