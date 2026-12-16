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
  const message = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      client.send(message);
    }
  });
}

async function connectToTikTok(rawUsername) {
  const username = (rawUsername || "").replace(/^@/, "").trim();
  if (!username) {
    broadcast({ type: "status", status: "error", message: "Username TikTok wajib diisi." });
    return;
  }

  if (tiktokConnection) {
    try {
      await tiktokConnection.disconnect();
    } catch (_) {}
    tiktokConnection = null;
  }

  activeUsername = username;
  broadcast({
    type: "status",
    status: "connecting",
    username,
    message: `Menghubungkan ke @${username}...`
  });

  const connection = new WebcastPushConnection(username, {
    enableExtendedGiftInfo: true,
    processInitialData: false,
    requestOptions: {
      timeout: 15000
    }
  });
  tiktokConnection = connection;

  connection.on("connected", (state) => {
    broadcast({
      type: "status",
      status: "connected",
      username,
      roomId: state.roomId,
      message: `Terhubung ke LIVE @${username}`
    });
  });

  connection.on("disconnected", () => {
    broadcast({
      type: "status",
      status: "disconnected",
      username,
      message: `Koneksi ke @${username} terputus.`
    });
  });

  connection.on("streamEnd", () => {
    broadcast({
      type: "status",
      status: "disconnected",
      username,
      message: `Siaran LIVE @${username} telah berakhir.`
    });
  });

  connection.on("error", (err) => {
    broadcast({
      type: "status",
      status: "error",
      username,
      message: err && err.message ? err.message : "Gagal terhubung ke TikTok LIVE."
    });
  });

  connection.on("chat", (data) => {
    broadcast({
      type: "event",
      event: "chat",
      username: data.uniqueId,
      comment: data.comment
    });
  });

  connection.on("gift", (data) => {
    broadcast({
      type: "event",
      event: "gift",
      username: data.uniqueId,
      giftName: data.giftName,
      repeatCount: data.repeatCount || 1
    });
  });

  connection.on("like", (data) => {
    broadcast({
      type: "event",
      event: "like",
      username: data.uniqueId,
      likeCount: data.likeCount || 1
    });
  });

  connection.on("member", (data) => {
    broadcast({
      type: "event",
      event: "follow_or_join",
      username: data.uniqueId
    });
  });

  connection.on("social", (data) => {
    broadcast({
      type: "event",
      event: "social",
      displayType: data.displayType,
      username: data.uniqueId
    });
  });

  try {
    await connection.connect();
  } catch (err) {
    broadcast({
      type: "status",
      status: "error",
      username,
      message: err && err.message ? err.message : "Tidak dapat menyambung (pastikan akun sedang LIVE)."
    });
  }
}

wss.on("connection", (ws) => {
  ws.send(
    JSON.stringify({
      type: "status",
      status: tiktokConnection ? "connected" : "disconnected",
      username: activeUsername,
      message: tiktokConnection
        ? `Terhubung ke LIVE @${activeUsername}`
        : "Belum ada koneksi TikTok LIVE."
    })
  );

  ws.on("message", (raw) => {
    try {
      const data = JSON.parse(raw.toString());
      if (data.action === "connect") {
        connectToTikTok(data.username);
      } else if (data.action === "disconnect" && tiktokConnection) {
        tiktokConnection.disconnect();
        tiktokConnection = null;
        activeUsername = "";
        broadcast({
          type: "status",
          status: "disconnected",
          message: "Koneksi diputus oleh pengguna."
        });
      }
    } catch (_) {}
  });
});

server.listen(PORT, () => {
  console.log(`MAS JAT LIVE CONNECT berjalan di port ${PORT}`);
});
