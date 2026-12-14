const http = require("http");
const express = require("express");
const WebSocket = require("ws");
const wrtc = require("@roamhq/wrtc");

const { RTCPeerConnection, RTCIceCandidate } = wrtc;
const RTCAudioSink = wrtc.nonstandard && wrtc.nonstandard.RTCAudioSink;

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate");
  next();
});

const listeners = new Set();
let activeSink = null;
let lastSampleRate = 48000;
let lastChannels = 1;
let wavHeader = createWavHeader(48000, 1, 16);
let isLive = false;
let lastFrameAt = 0;
let framesCount = 0;

function createWavHeader(sampleRate = 48000, channels = 1, bitsPerSample = 16) {
  const byteRate = sampleRate * channels * (bitsPerSample / 8);
  const blockAlign = channels * (bitsPerSample / 8);
  const buf = Buffer.alloc(44);
  buf.write("RIFF", 0);
  buf.writeUInt32LE(0xffffffff, 4);
  buf.write("WAVE", 8);
  buf.write("fmt ", 12);
  buf.writeUInt32LE(16, 16);
  buf.writeUInt16LE(1, 20);
  buf.writeUInt16LE(channels, 22);
  buf.writeUInt32LE(sampleRate, 24);
  buf.writeUInt32LE(byteRate, 28);
  buf.writeUInt16LE(blockAlign, 32);
  buf.writeUInt16LE(bitsPerSample, 34);
  buf.write("data", 36);
  buf.writeUInt32LE(0xffffffff, 40);
  return buf;
}

setInterval(() => {
  if (isLive && Date.now() - lastFrameAt > 3000) {
    isLive = false;
  }
  for (const res of listeners) {
    if (res.writableEnded || res.destroyed) {
      listeners.delete(res);
    }
  }
}, 3000);

function pushPcmInstant(samples, sampleRate, channels) {
  if (!samples || !samples.buffer) return;

  const sr = Number(sampleRate) || 48000;
  const ch = Number(channels) || 1;

  if (sr !== lastSampleRate || ch !== lastChannels) {
    lastSampleRate = sr;
    lastChannels = ch;
    wavHeader = createWavHeader(sr, ch, 16);
  }

  isLive = true;
  lastFrameAt = Date.now();
  framesCount += 1;

  if (!listeners.size) return;

  const pcmBuf = Buffer.from(
    samples.buffer,
    samples.byteOffset,
    samples.byteLength
  );

  for (const res of listeners) {
    if (res.writableEnded || res.destroyed) {
      listeners.delete(res);
      continue;
    }
    if (res.writableLength > 131072) {
      try { res.end(); } catch {}
      listeners.delete(res);
      continue;
    }
    try {
      res.write(pcmBuf);
    } catch {
      listeners.delete(res);
    }
  }
}

function cleanupSink() {
  if (activeSink) {
    try { activeSink.stop(); } catch {}
    activeSink = null;
  }
  isLive = false;
}

function attachAudioTrack(track) {
  cleanupSink();
  if (!RTCAudioSink) return;

  const sink = new RTCAudioSink(track);
  activeSink = sink;

  sink.ondata = (event) => {
    if (!event || !event.samples) return;
    pushPcmInstant(event.samples, event.sampleRate, event.channelCount);
  };

  track.addEventListener("ended", () => {
    cleanupSink();
  });
}

function openAudioStream(req, res) {
  req.socket.setNoDelay(true);
  req.socket.setKeepAlive(true, 10000);

  res.writeHead(200, {
    "Content-Type": "audio/wav",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  try {
    res.write(wavHeader);
  } catch {}

  listeners.add(res);
  const cleanup = () => listeners.delete(res);
  req.on("close", cleanup);
  req.on("error", cleanup);
  res.on("error", cleanup);
}

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    live: isLive,
    stream: "/stream.mp3",
    hasAudioSink: Boolean(RTCAudioSink),
    activeSink: Boolean(activeSink),
    framesCount,
    listeners: listeners.size
  });
});

app.get("/status", (req, res) => {
  res.status(200).json({
    live: isLive,
    framesCount,
    lastFrameAt
  });
});

app.get("/stream.mp3", (req, res) => {
  openAudioStream(req, res);
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

wss.on("connection", (ws) => {
  let pc = null;
  let candidateQueue = [];

  async function flushCandidates() {
    if (!pc || !pc.remoteDescription) return;
    while (candidateQueue.length > 0) {
      const c = candidateQueue.shift();
      try {
        await pc.addIceCandidate(new RTCIceCandidate(c));
      } catch {}
    }
  }

  ws.on("message", async (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || !msg.type) return;

    if (msg.type === "webrtc-offer" && msg.sdp) {
      if (pc) {
        try { pc.close(); } catch {}
      }
      candidateQueue = [];

      pc = new RTCPeerConnection({
        iceServers: [
          { urls: "stun:stun.l.google.com:19302" },
          { urls: "stun:stun1.l.google.com:19302" }
        ]
      });

      pc.ontrack = (event) => {
        if (event.track && event.track.kind === "audio") {
          attachAudioTrack(event.track);
        }
      };

      pc.onicecandidate = (event) => {
        if (event.candidate && ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({
            type: "webrtc-candidate",
            candidate: event.candidate
          }));
        }
      };

      try {
        await pc.setRemoteDescription({ type: "offer", sdp: msg.sdp });
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);

        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({
            type: "webrtc-answer",
            sdp: pc.localDescription.sdp
          }));
        }
        await flushCandidates();
      } catch (err) {
        console.error("SDP error:", err.message);
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: "rtc-status", state: "error" }));
        }
      }
    } else if (msg.type === "webrtc-candidate" && msg.candidate && pc) {
      if (pc.remoteDescription) {
        try {
          await pc.addIceCandidate(new RTCIceCandidate(msg.candidate));
        } catch {}
      } else {
        candidateQueue.push(msg.candidate);
      }
    } else if (msg.type === "stop-stream") {
      cleanupSink();
      if (pc) {
        try { pc.close(); } catch {}
        pc = null;
      }
    }
  });

  ws.on("close", () => {
    cleanupSink();
    if (pc) {
      try { pc.close(); } catch {}
      pc = null;
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("WebRTC -> /stream.mp3 relay running on port", PORT);
});
