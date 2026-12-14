const http = require("http");
const { spawn } = require("child_process");
const express = require("express");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
  next();
});

const mp3Listeners = new Set();
let ffmpegProc = null;
let ffmpegAvailable = true;
let chunksReceived = 0;
let bytesRelayed = 0;
let lastInitChunk = null;

function broadcastToListeners(buf) {
  if (!buf || !buf.length) return;
  for (const res of mp3Listeners) {
    try {
      res.write(buf);
      bytesRelayed += buf.length;
    } catch {
      mp3Listeners.delete(res);
    }
  }
}

function startMp3Encoder() {
  stopMp3Encoder();
  if (!ffmpegAvailable) return;

  try {
    ffmpegProc = spawn("ffmpeg", [
      "-loglevel", "error",
      "-i", "pipe:0",
      "-vn",
      "-c:a", "libmp3lame",
      "-b:a", "128k",
      "-f", "mp3",
      "pipe:1"
    ]);

    ffmpegProc.stdout.on("data", (mp3Chunk) => {
      if (mp3Chunk && mp3Chunk.length) {
        broadcastToListeners(mp3Chunk);
      }
    });

    ffmpegProc.stderr.on("data", () => {});

    ffmpegProc.on("error", (err) => {
      if (err && err.code === "ENOENT") {
        ffmpegAvailable = false;
      }
      ffmpegProc = null;
    });

    ffmpegProc.on("close", () => {
      ffmpegProc = null;
    });
  } catch {
    ffmpegAvailable = false;
    ffmpegProc = null;
  }
}

function stopMp3Encoder() {
  if (ffmpegProc) {
    try {
      if (ffmpegProc.stdin && ffmpegProc.stdin.writable) {
        ffmpegProc.stdin.end();
      }
      ffmpegProc.kill("SIGKILL");
    } catch {}
    ffmpegProc = null;
  }
}

function handleIncomingAudioChunk(rawData) {
  const buf = Buffer.isBuffer(rawData)
    ? rawData
    : Buffer.from(rawData);

  if (!buf || !buf.length) return;
  chunksReceived += 1;

  if (!lastInitChunk) {
    lastInitChunk = Buffer.from(buf);
  }

  if (ffmpegAvailable) {
    if (!ffmpegProc) {
      startMp3Encoder();
    }
    if (ffmpegProc && ffmpegProc.stdin && ffmpegProc.stdin.writable) {
      try {
        ffmpegProc.stdin.write(buf);
        return;
      } catch {}
    }
  }

  broadcastToListeners(buf);
}

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    endpoint: "/stream.mp3",
    ffmpegAvailable,
    chunksReceived,
    bytesRelayed,
    listeners: mp3Listeners.size
  });
});

app.get("/stream.mp3", (req, res) => {
  res.writeHead(200, {
    "Content-Type": ffmpegAvailable ? "audio/mpeg" : "audio/webm",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  if (!ffmpegAvailable && lastInitChunk) {
    try {
      res.write(lastInitChunk);
    } catch {}
  }

  mp3Listeners.add(res);
  req.on("close", () => {
    mp3Listeners.delete(res);
  });
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

wss.on("connection", (ws) => {
  ws.on("message", (data, isBinary) => {
    if (isBinary || Buffer.isBuffer(data) || data instanceof ArrayBuffer) {
      handleIncomingAudioChunk(data);
      return;
    }

    try {
      const parsed = JSON.parse(data.toString());
      if (parsed && parsed.type === "stop-stream") {
        stopMp3Encoder();
        lastInitChunk = null;
      }
    } catch {}
  });

  ws.on("close", () => {
    if (wss.clients.size === 0) {
      stopMp3Encoder();
    }
  });
});

server.listen(PORT, () => {
  console.log("WebSocket -> /stream.mp3 relay running on port", PORT);
});
