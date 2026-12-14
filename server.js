const http = require("http");
const express = require("express");
const WebSocket = require("ws");
const wrtc = require("@roamhq/wrtc");

const { RTCPeerConnection } = wrtc;
const RTCAudioSink = wrtc.nonstandard && wrtc.nonstandard.RTCAudioSink;

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
  next();
});

const listeners = new Set();
let activeSink = null;
let audioFramesCount = 0;
let nonZeroFramesCount = 0;
let lastSampleRate = 48000;
let lastChannels = 1;
let streamHeader = createStreamingWavHeader(48000, 1, 16);

let pendingChunks = [];
let pendingBytes = 0;
const TARGET_CHUNK_BYTES = 9600;

function createStreamingWavHeader(sampleRate = 48000, channels = 1, bitsPerSample = 16) {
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

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    hasAudioSink: Boolean(RTCAudioSink),
    activeSink: Boolean(activeSink),
    audioFramesCount,
    nonZeroFramesCount,
    lastSampleRate,
    lastChannels,
    listeners: listeners.size
  });
});

app.get("/stream.webm", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "audio/wav",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  try {
    res.write(streamHeader);
  } catch {}

  listeners.add(res);
  req.on("close", () => {
    listeners.delete(res);
  });
});

function broadcastAudio(buf) {
  for (const clientRes of listeners) {
    try {
      clientRes.write(buf);
    } catch {
      listeners.delete(clientRes);
    }
  }
}

function hasNonZeroSamples(int16Arr) {
  for (let i = 0; i < int16Arr.length; i += 8) {
    if (int16Arr[i] !== 0) return true;
  }
  return false;
}

function pushAudioPcm(samples, sampleRate, channels) {
  if (!samples || !samples.buffer) return;

  const sr = Number(sampleRate) || 48000;
  const ch = Number(channels) || 1;

  if (sr !== lastSampleRate || ch !== lastChannels) {
    lastSampleRate = sr;
    lastChannels = ch;
    streamHeader = createStreamingWavHeader(sr, ch, 16);
  }

  audioFramesCount += 1;
  if (hasNonZeroSamples(samples)) {
    nonZeroFramesCount += 1;
  }

  const pcmBuf = Buffer.from(
    samples.buffer,
    samples.byteOffset,
    samples.byteLength
  );

  pendingChunks.push(pcmBuf);
  pendingBytes += pcmBuf.length;

  if (pendingBytes >= TARGET_CHUNK_BYTES) {
    const merged = Buffer.concat(pendingChunks, pendingBytes);
    pendingChunks = [];
    pendingBytes = 0;
    broadcastAudio(merged);
  }
}

function cleanupSink() {
  if (activeSink) {
    try { activeSink.stop(); } catch {}
    activeSink = null;
  }
  pendingChunks = [];
  pendingBytes = 0;
}

function attachAudioTrack(track) {
  cleanupSink();
  if (!RTCAudioSink) return;

  const sink = new RTCAudioSink(track);
  activeSink = sink;

  sink.ondata = (event) => {
    if (!event || !event.samples) return;
    pushAudioPcm(event.samples, event.sampleRate, event.channelCount);
  };

  track.addEventListener("ended", () => {
    cleanupSink();
  });
}

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

wss.on("connection", (ws) => {
  let pc = null;

  ws.on("message", async (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || !msg.type) return;

    if (msg.type === "webrtc-offer" && msg.sdp) {
      if (pc) {
        try { pc.close(); } catch {}
      }

      pc = new RTCPeerConnection({
        iceServers: [{ urls: "stun:stun.l.google.com:19302" }]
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
      } catch (err) {
        console.error("SDP error:", err.message);
      }
    } else if (msg.type === "webrtc-candidate" && msg.candidate && pc) {
      try { await pc.addIceCandidate(msg.candidate); } catch {}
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

server.listen(PORT, () => {
  console.log("Server listening on", PORT);
});
