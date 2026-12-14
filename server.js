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

const pcmListeners = new Set();
let activeSink = null;
let audioFramesCount = 0;
let nonZeroFramesCount = 0;
let totalBytesSent = 0;
let lastSampleRate = 48000;
let lastChannels = 1;

function makeRateHeader(sampleRate) {
  const b = Buffer.alloc(4);
  b.writeUInt32LE(Number(sampleRate) || 48000, 0);
  return b;
}

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    hasAudioSink: Boolean(RTCAudioSink),
    activeSink: Boolean(activeSink),
    audioFramesCount,
    nonZeroFramesCount,
    totalBytesSent,
    lastSampleRate,
    lastChannels,
    pcmListeners: pcmListeners.size
  });
});

app.get("/pcm", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "application/octet-stream",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  try {
    res.write(makeRateHeader(lastSampleRate));
  } catch {}

  pcmListeners.add(res);
  req.on("close", () => {
    pcmListeners.delete(res);
  });
});

// Keep /stream.webm working too
app.get("/stream.webm", (req, res) => {
  res.redirect(302, "/pcm");
});

function hasNonZero(int16Arr) {
  for (let i = 0; i < int16Arr.length; i += 8) {
    if (int16Arr[i] !== 0) return true;
  }
  return false;
}

function broadcastPcm(buf) {
  for (const clientRes of pcmListeners) {
    try {
      clientRes.write(buf);
      totalBytesSent += buf.length;
    } catch {
      pcmListeners.delete(clientRes);
    }
  }
}

function pushAudioPcm(samples, sampleRate, channels) {
  if (!samples || !samples.buffer) return;

  const sr = Number(sampleRate) || 48000;
  const ch = Number(channels) || 1;
  lastSampleRate = sr;
  lastChannels = ch;

  audioFramesCount += 1;
  if (hasNonZero(samples)) {
    nonZeroFramesCount += 1;
  }

  // Convert multi-channel interleaved Int16 to mono Int16 if needed
  let monoSamples;
  if (ch > 1 && samples.length >= ch) {
    const monoLen = Math.floor(samples.length / ch);
    monoSamples = new Int16Array(monoLen);
    for (let i = 0; i < monoLen; i++) {
      let sum = 0;
      for (let c = 0; c < ch; c++) {
        sum += samples[i * ch + c];
      }
      monoSamples[i] = Math.max(-32768, Math.min(32767, Math.round(sum / ch)));
    }
  } else {
    monoSamples = samples;
  }

  const pcmBuf = Buffer.from(
    monoSamples.buffer,
    monoSamples.byteOffset,
    monoSamples.byteLength
  );

  broadcastPcm(pcmBuf);
}

function cleanupSink() {
  if (activeSink) {
    try { activeSink.stop(); } catch {}
    activeSink = null;
  }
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
