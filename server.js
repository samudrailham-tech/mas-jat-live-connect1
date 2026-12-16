const path = require("path");
const http = require("http");
const express = require("express");
const { WebSocketServer } = require("ws");
const { WebcastPushConnection } = require("tiktok-live-connector");

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, "public")));

let tiktokConnection = null;
let activeUsername = "";

function broadcast(payload) {
  const msg = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      client.send(msg);
    }
  });
}

function withTimeout(promise, ms) {
  return Promise.race([
    promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error(`Timeout ${ms / 1000}s saat menghubungi TikTok.`)), ms)
    )
  ]);
}

async function connectToTikTok(rawUsername) {
  const username = (rawUsername || "").replace(/^@/, "").trim();
  if (!username) {
    broadcast({ type: "status", status: "error", message: "Username wajib diisi." });
    return;
  }

  if (tiktokConnection) {
    try {
      await tiktokConnection.disconnect();
    } catch (_) {}
    tiktokConnection = null;
  }

  activeUsername = username;
  console.log(`[TRY] Connect @${username}`);
  broadcast({ type: "status", status: "connecting", message: `Menghubungkan ke @${username}...` });

  const conn = new WebcastPushConnection(username, {
    processInitialData: false,
    requestOptions: { timeout: 10000 }
  });
  tiktokConnection = conn;

  conn.on("connected", (state) => {
    console.log(`[CONNECTED] @${username} room=${state.roomId}`);
    broadcast({ type: "status", status: "connected", message: `CONNECTED ke @${username}` });
  });

  conn.on("disconnected", () => {
    console.log(`[DISCONNECTED] @${username}`);
    broadcast({ type: "status", status: "disconnected", message: `DISCONNECTED dari @${username}` });
  });

  conn.on("streamEnd", () => {
    console.log(`[STREAM_END] @${username}`);
    broadcast({ type: "status", status: "disconnected", message: `LIVE @${username} selesai.` });
  });

  conn.on("error", (err) => {
    const errMsg = err && err.message ? err.message : "Error koneksi TikTok.";
    console.error(`[CONN_ERROR] @${username}:`, errMsg);
    broadcast({ type: "status", status: "error", message: errMsg });
  });

  conn.on("chat", (data) => {
    broadcast({ type: "event", event: "chat", username: data.uniqueId, comment: data.comment });
  });

  try {
    await withTimeout(conn.connect(), 12000);
  } catch (err) {
    const errMsg = err && err.message ? err.message : "Gagal connect ke TikTok LIVE.";
    console.error(`[CONNECT_FAIL] @${username}:`, errMsg);
    try {
      await conn.disconnect();
    } catch (_) {}
    if (tiktokConnection === conn) tiktokConnection = null;
    broadcast({ type: "status", status: "error", message: errMsg });
  }
}

wss.on("connection", (ws) => {
  ws.send(
    JSON.stringify({
      type: "status",
      status: tiktokConnection ? "connected" : "disconnected",
      message: tiktokConnection ? `CONNECTED ke @${activeUsername}` : "Belum ada koneksi TikTok LIVE."
    })
  );

  ws.on("message", (raw) => {
    try {
      const data = JSON.parse(raw.toString());
      if (data.action === "connect") {
        connectToTikTok(data.username);
      }
    } catch (_) {}
  });
});

server.listen(PORT, () => {
  console.log(`Server jalan di port ${PORT}`);
});
