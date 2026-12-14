const http = require("http");
const { spawn } = require("child_process");
const express = require("express");
const WebSocket = require("ws");
const wrtc = require("@roamhq/wrtc");

const { RTCPeerConnection } = wrtc;
const RTCAudioSink = wrtc.nonstandard && wrtc.nonstandard.RTCAudioSink;

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
  next();
});

const mp3Listeners = new Set();
let activeSink = null;
let ffmpegProc = null;
let ffmpegAvailable = true;
let audioFramesCount = 0;
let nonZeroFramesCount = 0;
let lastSampleRate = 48000;
let lastChannels = 1;

function createWavHeader(sampleRate = 48000, channels = 1, bitsPerSample = 16) {
  const byteRate = sampleRate * channels * (bitsPerSample / 8);
  const blockAlign = channels * (bitsPerSample / 8);
  const buf = Buffer.alloc(44);
  buf.write("RIFF", 0);
  buf.writeUInt32LE(0x7fffffff, 4);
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
  buf.writeUInt32LE(0x7fffffff, 40);
  return buf;
}

function broadcastChunk(buf) {
  for (const res of mp3Listeners) {
    try {
      res.write(buf);
    } catch {
      mp3Listeners.delete(res);
    }
  }
}

function startMp3Encoder(sampleRate = 48000, channels = 1) {
  stopMp3Encoder();
  if (!ffmpegAvailable) return;

  try {
    ffmpegProc = spawn("ffmpeg", [
      "-loglevel", "error",
      "-f", "s16le",
      "-ar", String(sampleRate),
      "-ac", String(channels),
      "-i", "pipe:0",
      "-c:a", "libmp3lame",
      "-b:a", "128k",
      "-f", "mp3",
      "pipe:1"
    ]);

    ffmpegProc.stdout.on("data", (chunk) => {
      if (chunk && chunk.length) {
        broadcastChunk(chunk);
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
    try { ffmpegProc.kill("SIGKILL"); } catch {}
    ffmpegProc = null;
  }
}

function hasNonZero(int16Arr) {
  for (let i = 0; i < int16Arr.length; i += 8) {
    if (int16Arr[i] !== 0) return true;
  }
  return false;
}

function pushPcmSamples(samples, sampleRate, channels) {
  if (!samples || !samples.buffer) return;

  const sr = Number(sampleRate) || 48000;
  const ch = Number(channels) || 1;

  audioFramesCount += 1;
  if (hasNonZero(samples)) {
    nonZeroFramesCount += 1;
  }

  if (!ffmpegProc && ffmpegAvailable) {
    startMp3Encoder(sr, ch);
  } else if (sr !== lastSampleRate || ch !== lastChannels) {
    lastSampleRate = sr;
    lastChannels = ch;
    if (ffmpegAvailable) {
      startMp3Encoder(sr, ch);
    }
  }

  lastSampleRate = sr;
  lastChannels = ch;

  const pcmBuf = Buffer.from(
    samples.buffer,
    samples.byteOffset,
    samples.byteLength
  );

  if (ffmpegProc && ffmpegProc.stdin && ffmpegProc.stdin.writable) {
    try {
      ffmpegProc.stdin.write(pcmBuf);
    } catch {}
  } else if (!ffmpegAvailable) {
    broadcastChunk(pcmBuf);
  }
}

function cleanupSink() {
  if (activeSink) {
    try { activeSink.stop(); } catch {}
    activeSink = null;
  }
  stopMp3Encoder();
}

function attachAudioTrack(track) {
  cleanupSink();
  if (!RTCAudioSink) return;

  const sink = new RTCAudioSink(track);
  activeSink = sink;

  sink.ondata = (event) => {
    if (!event || !event.samples) return;
    pushPcmSamples(event.samples, event.sampleRate, event.channelCount);
  };

  track.addEventListener("ended", () => {
    cleanupSink();
  });
}

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    streamUrl: "/stream.mp3",
    ffmpegAvailable,
    hasAudioSink: Boolean(RTCAudioSink),
    activeSink: Boolean(activeSink),
    audioFramesCount,
    nonZeroFramesCount,
    listeners: mp3Listeners.size
  });
});

app.get("/stream.mp3", (req, res) => {
  const isMp3 = ffmpegAvailable;
  res.writeHead(200, {
    "Content-Type": isMp3 ? "audio/mpeg" : "audio/wav",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  if (!isMp3) {
    try { res.write(createWavHeader(lastSampleRate, lastChannels, 16)); } catch {}
  }

  mp3Listeners.add(res);
  req.on("close", () => {
    mp3Listeners.delete(res);
  });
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
      try { await pc.addIceCandidate(c); } catch {}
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
      }
    } else if (msg.type === "webrtc-candidate" && msg.candidate && pc) {
      if (pc.remoteDescription) {
        try { await pc.addIceCandidate(msg.candidate); } catch {}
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

server.listen(PORT, () => {
  console.log("Relay listening on port", PORT);
});
