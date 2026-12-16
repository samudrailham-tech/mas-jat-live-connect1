const path = require("path");
const http = require("http");
const express = require("express");
const { WebSocketServer } = require("ws");
const tiktokLib = require("tiktok-live-connector");

// Mendukung tiktok-live-connector v2+ (TikTokLiveConnection) dan v1 (WebcastPushConnection)
const TikTokConnectionClass =
  tiktokLib.TikTokLiveConnection ||
  tiktokLib.WebcastPushConnection ||
  (tiktokLib.default && (tiktokLib.default.TikTokLiveConnection || tiktokLib.default.WebcastPushConnection));

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const PORT = process.env.PORT || 3000;
const SIGN_SERVER_URL = (process.env.SIGN_SERVER_URL || "").trim();
const PROXY_URL = (process.env.PROXY_URL || "").trim();

app.use(express.static(path.join(__dirname, "public")));

let tiktokConnection = null;
let activeUsername = "";
let currentStatus = {
  type: "status",
  status: "disconnected",
  username: "",
  message: "Belum ada koneksi TikTok LIVE."
};

function broadcast(payload) {
  const raw = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      client.send(raw);
    }
  });
}

function setStatusPayload(status, message, username = activeUsername) {
  currentStatus = {
    type: "status",
    status,
    username,
    message
  };
  broadcast(currentStatus);
}

process.on("uncaughtException", (err) => {
  const msg = err && err.message ? err.message : "Uncaught exception";
  console.error("[UNCAUGHT_EXCEPTION]", msg);
  setStatusPayload("error", msg, activeUsername);
});

process.on("unhandledRejection", (reason) => {
  const msg =
    reason && reason.message
      ? reason.message
      : typeof reason === "string"
        ? reason
        : "Unhandled promise rejection";
  console.error("[UNHANDLED_REJECTION]", msg);
  setStatusPayload("error", msg, activeUsername);
});

function withTimeout(promise, ms, label) {
  return Promise.race([
    promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error(`${label} timeout setelah ${ms / 1000} detik.`)), ms)
    )
  ]);
}

async function cleanupConnection() {
  if (!tiktokConnection) return;
  try {
    await tiktokConnection.disconnect();
  } catch (_) {}
  tiktokConnection = null;
}

async function connectToTikTok(rawUsername) {
  const username = (rawUsername || "").replace(/^@/, "").trim();
  if (!username) {
    setStatusPayload("error", "Username TikTok wajib diisi.", "");
    return;
  }

  if (!TikTokConnectionClass) {
    setStatusPayload("error", "Library TikTokLiveConnection tidak ditemukan.", username);
    return;
  }

  await cleanupConnection();
  activeUsername = username;

  console.log(`[CONNECT] Menghubungkan ke @${username}...`);
  setStatusPayload("connecting", `Menghubungkan ke @${username}...`, username);

  const options = {
    processInitialData: false,
    enableExtendedGiftInfo: true,
    requestOptions: {
      timeout: 12000
    }
  };

  if (SIGN_SERVER_URL) {
    options.signProvider = {
      signServerUrl: SIGN_SERVER_URL
    };
  }

  if (PROXY_URL) {
    options.requestOptions.proxy = PROXY_URL;
  }

  const conn = new TikTokConnectionClass(username, options);
  tiktokConnection = conn;

  conn.on("connected", (state) => {
    console.log(`[CONNECTED] @${username} (roomId: ${state.roomId})`);
    setStatusPayload("connected", `Terhubung ke LIVE @${username}`, username);
  });

  conn.on("disconnected", () => {
    console.log(`[DISCONNECTED] @${username}`);
    setStatusPayload("disconnected", `Koneksi ke @${username} terputus.`, username);
  });

  conn.on("streamEnd", () => {
    console.log(`[STREAM_END] @${username}`);
    setStatusPayload("disconnected", `Siaran LIVE @${username} telah berakhir.`, username);
  });

  conn.on("error", (err) => {
    const msg = err && err.message ? err.message : "Terjadi error pada koneksi TikTok LIVE.";
    console.error(`[ERROR] @${username}:`, msg);
    setStatusPayload("error", msg, username);
  });

  conn.on("chat", (data) => {
    const user = data.uniqueId || (data.user && data.user.uniqueId) || "viewer";
    broadcast({
      type: "event",
      event: "chat",
      username: user,
      comment: data.comment
    });
  });

  conn.on("gift", (data) => {
    const user = data.uniqueId || (data.user && data.user.uniqueId) || "viewer";
    broadcast({
      type: "event",
      event: "gift",
      username: user,
      giftName: data.giftName || (data.giftDetails && data.giftDetails.giftName) || "Gift",
      repeatCount: data.repeatCount || 1
    });
  });

  conn.on("like", (data) => {
    const user = data.uniqueId || (data.user && data.user.uniqueId) || "viewer";
    broadcast({
      type: "event",
      event: "like",
      username: user,
      likeCount: data.likeCount || 1
    });
  });

  conn.on("member", (data) => {
    const user = data.uniqueId || (data.user && data.user.uniqueId) || "viewer";
    broadcast({
      type: "event",
      event: "follow_or_join",
      username: user
    });
  });

  conn.on("social", (data) => {
    const user = data.uniqueId || (data.user && data.user.uniqueId) || "viewer";
    broadcast({
      type: "event",
      event: "social",
      displayType: data.displayType,
      username: user
    });
  });

  try {
    await withTimeout(conn.connect(), 15000, "Koneksi TikTok LIVE");
  } catch (err) {
    const msg =
      err && err.message
        ? err.message
        : "Gagal terhubung ke TikTok LIVE (pastikan akun sedang LIVE).";
    console.error(`[CONNECT_FAIL] @${username}:`, msg);
    await cleanupConnection();
    setStatusPayload("error", msg, username);
  }
}

wss.on("connection", (ws) => {
  ws.send(JSON.stringify(currentStatus));

  ws.on("message", (raw) => {
    try {
      const data = JSON.parse(raw.toString());
      if (data.action === "connect") {
        connectToTikTok(data.username);
      } else if (data.action === "disconnect") {
        cleanupConnection().then(() => {
          activeUsername = "";
          setStatusPayload("disconnected", "Koneksi diputus.", "");
        });
      }
    } catch (_) {}
  });
});

server.listen(PORT, () => {
  console.log(`MAS JAT LIVE CONNECT berjalan di port ${PORT}`);
});
