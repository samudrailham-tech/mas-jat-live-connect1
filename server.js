const path = require("path");
const http = require("http");
const express = require("express");
const { WebSocketServer } = require("ws");
const tiktokLib = require("tiktok-live-connector");

const TikTokConnectionClass =
  tiktokLib.TikTokLiveConnection ||
  tiktokLib.WebcastPushConnection ||
  (tiktokLib.default &&
    (tiktokLib.default.TikTokLiveConnection || tiktokLib.default.WebcastPushConnection));

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const PORT = process.env.PORT || 3000;
const SIGN_SERVER_URL = (process.env.SIGN_SERVER_URL || "").trim();
const EULER_API_KEY = (process.env.EULER_API_KEY || "").trim();
const PROXY_URL = (process.env.PROXY_URL || "").trim();

app.use(express.static(path.join(__dirname, "public")));

app.get("/chat", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "chat.html"));
});

let tiktokConnection = null;
let activeUsername = "";
let recentChats = [];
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

function pushRecentChat(item) {
  recentChats.push(item);
  if (recentChats.length > 30) {
    recentChats.shift();
  }
}

function extractUsername(data = {}) {
  const raw =
    data.uniqueId ||
    data.user?.uniqueId ||
    data.sender?.uniqueId ||
    data.common?.uniqueId ||
    data.user?.nickname ||
    data.nickname ||
    "unknown_user";
  return String(raw).replace(/^@/, "").trim() || "unknown_user";
}

function extractAvatarUrl(data = {}) {
  const urls =
    data.profilePictureUrl ||
    data.user?.profilePicture?.url?.[0] ||
    data.user?.profilePictureUrl ||
    data.user?.avatarThumb?.urlList?.[0] ||
    data.sender?.profilePictureUrl ||
    "";
  return typeof urls === "string" && /^https?:\/\//i.test(urls) ? urls : "";
}

function extractChatData(data = {}) {
  const username = extractUsername(data);
  const avatarUrl = extractAvatarUrl(data);
  const comment =
    data.comment ??
    data.text ??
    data.content ??
    data.message ??
    "";

  return {
    username,
    avatarUrl,
    comment: String(comment)
  };
}

function cleanErrorMessage(err) {
  const raw =
    err && err.message
      ? err.message
      : typeof err === "string"
        ? err
        : "Gagal terhubung ke TikTok LIVE.";
  const firstLine = String(raw).split("\n")[0].trim();
  if (
    firstLine.includes("room_id") ||
    firstLine.includes("SignProviderError") ||
    firstLine.includes("Euler Stream")
  ) {
    return `${firstLine} — Cek akun sedang LIVE, atau pasang SIGN_SERVER_URL / EULER_API_KEY di Railway.`;
  }
  return firstLine || "Gagal terhubung ke TikTok LIVE.";
}

process.on("uncaughtException", (err) => {
  const msg = cleanErrorMessage(err);
  console.error("[UNCAUGHT_EXCEPTION]", msg);
  setStatusPayload("error", msg, activeUsername);
});

process.on("unhandledRejection", (reason) => {
  const msg = cleanErrorMessage(reason);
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

  if (tiktokConnection && activeUsername === username && currentStatus.status === "connected") {
    return;
  }

  await cleanupConnection();
  activeUsername = username;
  recentChats = [];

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

  if (EULER_API_KEY) {
    options.signProvider = {
      ...(options.signProvider || {}),
      eulerApiKey: EULER_API_KEY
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
    const msg = cleanErrorMessage(err);
    console.error(`[ERROR] @${username}:`, msg);
    setStatusPayload("error", msg, username);
  });

  conn.on("chat", (data) => {
    const parsed = extractChatData(data);
    console.log(`[CHAT] @${parsed.username}: ${parsed.comment}`);
    if (!parsed.comment) return;

    const chatPayload = {
      type: "event",
      event: "chat",
      username: parsed.username,
      avatarUrl: parsed.avatarUrl,
      comment: parsed.comment
    };
    pushRecentChat(chatPayload);
    broadcast(chatPayload);
  });

  conn.on("gift", (data) => {
    const user = extractUsername(data);
    const giftType = data.giftType;
    const repeatEnd = data.repeatEnd;
    const repeatCount = Number(data.repeatCount || data.gift?.repeat_count || 1) || 1;
    const giftName = data.giftName || data.extendedGift?.name || "Gift";

    if (giftType === 1 && !repeatEnd) return;

    console.log(`[GIFT] @${user} mengirim ${giftName} x${repeatCount}`);
    broadcast({
      type: "event",
      event: "gift",
      username: user,
      giftName,
      repeatCount
    });
  });

  conn.on("like", (data) => {
    const user = extractUsername(data);
    const likeCount = Number(data.likeCount || data.totalLikeCount || 1) || 1;
    console.log(`[LIKE] @${user} (+${likeCount})`);
    broadcast({
      type: "event",
      event: "like",
      username: user,
      likeCount
    });
  });

  conn.on("follow", (data) => {
    const user = extractUsername(data);
    console.log(`[FOLLOW] @${user}`);
    broadcast({
      type: "event",
      event: "follow_or_join",
      subEvent: "follow",
      username: user
    });
  });

  conn.on("member", (data) => {
    const user = extractUsername(data);
    console.log(`[JOIN] @${user}`);
    broadcast({
      type: "event",
      event: "follow_or_join",
      subEvent: "join",
      username: user
    });
  });

  conn.on("social", (data) => {
    const user = extractUsername(data);
    const displayType = String(data.displayType || "");
    if (displayType.toLowerCase().includes("share") || displayType.includes("shared")) {
      console.log(`[SHARE] @${user}`);
      broadcast({
        type: "event",
        event: "social",
        username: user
      });
    }
  });

  try {
    await withTimeout(conn.connect(), 15000, "Koneksi TikTok LIVE");
  } catch (err) {
    const msg = cleanErrorMessage(err);
    console.error(`[CONNECT_FAIL] @${username}:`, msg);
    await cleanupConnection();
    setStatusPayload("error", msg, username);
  }
}

wss.on("connection", (ws) => {
  ws.send(JSON.stringify(currentStatus));

  recentChats.forEach((item) => {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify(item));
    }
  });

  ws.on("message", (raw) => {
    try {
      const data = JSON.parse(raw.toString());
      if (data.action === "connect") {
        connectToTikTok(data.username);
      } else if (data.action === "disconnect") {
        cleanupConnection().then(() => {
          activeUsername = "";
          recentChats = [];
          setStatusPayload("disconnected", "Koneksi diputus.", "");
        });
      }
    } catch (_) {}
  });
});

server.listen(PORT, () => {
  console.log(`MAS JAT LIVE CONNECT berjalan di port ${PORT}`);
});
