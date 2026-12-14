const http = require("http");
const { spawn } = require("child_process");
const express = require("express");
const WebSocket = require("ws");
const { RTCPeerConnection } = require("@roamhq/wrtc");

const PORT = process.env.PORT || 3000;
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
  next();
});

const listeners = new Set();
let initWebmHeader = null;
let ffmpegProc = null;
let pcmInterval = null;
let latestPcmFrame = null;

app.get("/", (req, res) => {
  res.status(200).send("WebRTC to /stream.webm Relay Active");
});

// Central /stream.webm endpoint for listeners
app.get("/stream.webm", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "audio/webm",
    "Transfer-Encoding": "chunked",
    "Connection": "keep-alive",
    "Cache-Control": "no-store"
  });

  if (initWebmHeader) {
    try { res.write(initWebmHeader); } catch {}
  }

  listeners.add(res);
  req.on("close", () => {
    listeners.delete(res);
  });
});

function startWebmEncoder() {
  stopWebmEncoder();

  // Expect 48kHz, mono, 16-bit signed little-endian PCM from WebRTC audio sink
  ffmpegProc = spawn("ffmpeg", [
    "-y",
    "-f", "s16le",
    "-ar", "48000",
    "-ac", "1",
    "-i", "pipe:0",
    "-c:a", "libopus",
    "-b:a", "128k",
    "-f", "webm",
    "pipe:1"
  ]);

  ffmpegProc.stdout.on("data", (chunk) => {
    if (!chunk || !chunk.length) return;
    if (!initWebmHeader) {
      initWebmHeader = Buffer.from(chunk);
    }
    for (const clientRes of listeners) {
      try {
        clientRes.write(chunk);
      } catch {
        listeners.delete(clientRes);
      }
    }
  });

  ffmpegProc.stderr.on("data", () => {});
  ffmpegProc.on("close", () => {
    ffmpegProc = null;
  });
}

function stopWebmEncoder() {
  if (pcmInterval) {
    clearInterval(pcmInterval);
    pcmInterval = null;
  }
  latestPcmFrame = null;
  if (ffmpegProc) {
    try { ffmpegProc.kill("SIGKILL"); } catch {}
    ffmpegProc = null;
  }
}

function attachAudioTrackToWebm(track) {
  const { RTCDataChannel } = require("@roamhq/wrtc");
  const { nonstandard } = require("@roamhq/wrtc");
  if (!nonstandard || !nonstandard.RTCVideoSink && !nonstandard.RTCAudioSink) {
    return;
  }

  startWebmEncoder();
  const sink = new nonstandard.RTCAudioSink(track);

  sink.ondata = (data) => {
    // data.samples is Int16Array, data.sampleRate is usually 48000
    if (data && data.samples && data.samples.buffer) {
      latestPcmFrame = Buffer.from(
        data.samples.buffer,
        data.samples.byteOffset,
        data.samples.byteLength
      );
      if (ffmpegProc && ffmpegProc.stdin && ffmpegProc.stdin.writable) {
        try { ffmpegProc.stdin.write(latestPcmFrame); } catch {}
      }
    }
  };

  track.addEventListener("ended", () => {
    try { sink.stop(); } catch {}
    stopWebmEncoder();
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
          attachAudioTrackToWebm(event.track);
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

      await pc.setRemoteDescription({ type: "offer", sdp: msg.sdp });
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);

      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          type: "webrtc-answer",
          sdp: pc.localDescription.sdp
        }));
      }
    } else if (msg.type === "webrtc-candidate" && msg.candidate && pc) {
      try { await pc.addIceCandidate(msg.candidate); } catch {}
    } else if (msg.type === "stop-stream") {
      stopWebmEncoder();
      if (pc) {
        try { pc.close(); } catch {}
        pc = null;
      }
    }
  });

  ws.on("close", () => {
    if (pc) {
      try { pc.close(); } catch {}
      pc = null;
    }
  });
});

server.listen(PORT, () => {
  console.log("Server running on port", PORT);
});
