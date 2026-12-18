/**
 * QSkip v3 — Live Backend (Resend OTP + Cashfree Payments + PostgreSQL + Redis + WebSocket)
 *
 * Install dependencies:
 *   npm install
 */

require("dotenv").config();
const http = require("http");
const crypto = require("crypto");
const express = require("express");
const { Pool } = require("pg");
const Redis = require("ioredis");
const { WebSocketServer } = require("ws");
const { Resend } = require("resend");

const PORT = Number(process.env.PORT || 4000);
const DATABASE_URL =
  process.env.DATABASE_URL ||
  "postgres://postgres:postgres@localhost:5432/queueless";
const REDIS_URL = process.env.REDIS_URL || "redis://localhost:6379";

// Resend Email OTP client (optional fallback if key not set yet)
const RESEND_API_KEY = process.env.RESEND_API_KEY || "";
const RESEND_FROM_EMAIL = process.env.RESEND_FROM_EMAIL || "onboarding@resend.dev";
const resend = RESEND_API_KEY ? new Resend(RESEND_API_KEY) : null;

// Cashfree Payment Gateway config
const CASHFREE_APP_ID = process.env.CASHFREE_APP_ID || "";
const CASHFREE_SECRET_KEY = process.env.CASHFREE_SECRET_KEY || "";
const CASHFREE_ENV = process.env.CASHFREE_ENV === "production" ? "production" : "sandbox";
const CASHFREE_BASE_URL =
  CASHFREE_ENV === "production"
    ? "https://api.cashfree.com/pg"
    : "https://sandbox.cashfree.com/pg";
const FRONTEND_URL = process.env.FRONTEND_URL || "http://127.0.0.1:5500/frontend/index.html";

const app = express();
app.use(express.json());
app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Methods", "GET,POST,PATCH,DELETE,OPTIONS");
  res.header("Access-Control-Allow-Headers", "Content-Type, Idempotency-Key");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

// --- PostgreSQL & Redis Clients ---
const pg = new Pool({ connectionString: DATABASE_URL });

const redisOptions = {
  maxRetriesPerRequest: null,
  enableReadyCheck: false,
  tls: REDIS_URL.startsWith("rediss://") ? {} : undefined,
};
const redis = new Redis(REDIS_URL, redisOptions);
const redisSub = new Redis(REDIS_URL, redisOptions);

redis.on("error", (err) => console.error("Redis error:", err.message));
redisSub.on("error", (err) => console.error("RedisSub error:", err.message));

const POP_NEXT_TOKEN_LUA = `
  local nextToken = redis.call('LPOP', KEYS[1])
  if not nextToken then return nil end
  redis.call('HSET', KEYS[2], ARGV[1], nextToken)
  return nextToken
`;

function todayKey() {
  return new Date().toISOString().slice(0, 10);
}

function clamp(val, min, max) {
  return Math.min(max, Math.max(min, val));
}

async function getShopSnapshot(slug) {
  const { rows: shops } = await pg.query(
    `SELECT id, slug, name, shop_type, location_text, address, peak_hours, festive_days,
            peak_mode_active, services_json, token_prefix, avg_service_s
     FROM shops WHERE slug = $1`,
    [slug],
  );
  if (shops.length === 0) return null;
  const shop = shops[0];

  const { rows: counters } = await pg.query(
    "SELECT id, label, status FROM counters WHERE shop_id = $1 ORDER BY label ASC",
    [shop.id],
  );
  const activeCounters = counters.filter((c) => c.status === "active").length;
  const rawQueue = await redis.lrange(`queue:${shop.id}`, 0, -1);
  const queue = rawQueue.map((item) => JSON.parse(item));
  const waitingCount = queue.length;
  const servingMap = await redis.hgetall(`serving:${shop.id}`);

  const { rows: servedRows } = await pg.query(
    `SELECT COUNT(*)::int AS cnt FROM queue_tokens
     WHERE shop_id = $1 AND status = 'done' AND completed_at >= CURRENT_DATE`,
    [shop.id],
  );

  const multiplier = shop.peak_mode_active ? 1.35 : 1.0;
  const etaMins =
    activeCounters === 0
      ? null
      : Math.max(
          1,
          Math.round((waitingCount * shop.avg_service_s * multiplier) / 60 / activeCounters),
        );

  return {
    shop,
    counters,
    queue,
    served_today: servedRows[0]?.cnt || 0,
    waiting_count: waitingCount,
    eta_mins: etaMins,
    now_serving: Object.entries(servingMap).map(([counterId, payload]) => ({
      counter_id: counterId,
      ...JSON.parse(payload),
    })),
  };
}

async function broadcastShopUpdate(slug) {
  const snapshot = await getShopSnapshot(slug);
  if (!snapshot) return;
  await redis.publish(
    `pubsub:shop:${slug}`,
    JSON.stringify({ event: "QUEUE_UPDATED", data: snapshot }),
  );
}

// --- 1. Health Check ---
app.get("/api/v1/health", (_req, res) => {
  res.json({
    ok: true,
    resend_configured: Boolean(resend),
    cashfree_configured: Boolean(CASHFREE_APP_ID && CASHFREE_SECRET_KEY),
    cashfree_env: CASHFREE_ENV,
  });
});

// --- 2. Resend Email OTP Auth ---
app.post("/api/v1/auth/send-otp", async (req, res) => {
  const email = String(req.body?.email || "").trim().toLowerCase();
  const role = req.body?.role === "staff" ? "staff" : "guest";
  if (!email || !email.includes("@")) {
    return res.status(400).json({ error: "Enter a valid email address" });
  }

  const otp = String(Math.floor(1000 + Math.random() * 9000));
  await redis.set(`otp:${role}:${email}`, otp, "EX", 300);

  if (resend) {
    try {
      await resend.emails.send({
        from: RESEND_FROM_EMAIL,
        to: email,
        subject: `Your QSkip ${role === "staff" ? "Shop Owner" : "Guest"} OTP: ${otp}`,
        html: `<div style="font-family:Inter,sans-serif;padding:24px;max-width:420px;border:1px solid #e2e8f0;border-radius:16px">
          <h2 style="margin:0 0 8px;color:#0f172a">QSkip Verification Code</h2>
          <p style="margin:0 0 16px;color:#475569;font-size:14px">Use this 4-digit OTP to sign in as <strong>${role === "staff" ? "Shop Owner" : "Guest"}</strong>. It expires in 5 minutes.</p>
          <div style="font-size:32px;font-weight:800;letter-spacing:8px;color:#4f46e5;padding:12px 16px;background:#eef2ff;border-radius:12px;text-align:center">${otp}</div>
        </div>`,
      });
      return res.json({ sent: true, provider: "resend", role, email });
    } catch (err) {
      console.error("Resend error:", err);
      return res.status(502).json({ error: "Failed to send OTP email via Resend" });
    }
  }

  return res.json({ sent: true, provider: "demo", role, email, demo_otp: otp });
});

app.post("/api/v1/auth/verify-otp", async (req, res) => {
  const email = String(req.body?.email || "").trim().toLowerCase();
  const role = req.body?.role === "staff" ? "staff" : "guest";
  const otp = String(req.body?.otp || "").trim();

  try {
    const savedOtp = await redis.get(`otp:${role}:${email}`);
    if (!savedOtp || savedOtp !== otp) {
      return res.status(401).json({ error: "Invalid or expired OTP" });
    }
    await redis.del(`otp:${role}:${email}`);

    const { rows } = await pg.query(
      `INSERT INTO users (email, role)
       VALUES ($1, $2)
       ON CONFLICT (email, role) DO UPDATE SET email = EXCLUDED.email
       RETURNING id, email, role`,
      [email, role],
    );
    return res.json({ verified: true, user: rows[0] });
  } catch (err) {
    console.error("POST /auth/verify-otp error:", err);
    return res.status(500).json({ error: "OTP verification failed" });
  }
});

// --- 3. Shop Registration & Editable Profile ---
app.post("/api/v1/shops/register", async (req, res) => {
  const { name, shop_type, location_text, address, services, peak_hours, festive_days } = req.body || {};
  if (!name || !location_text || !address) {
    return res.status(400).json({ error: "name, location_text, and address are required" });
  }
  const slug =
    name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") +
    "-" +
    crypto.randomBytes(2).toString("hex");
  const prefix = name.slice(0, 1).toUpperCase() || "S";

  try {
    const { rows } = await pg.query(
      `INSERT INTO shops (slug, name, shop_type, location_text, address, peak_hours, festive_days, services_json, token_prefix)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
       RETURNING *`,
      [
        slug,
        name,
        shop_type || "Retail / Other",
        location_text,
        address,
        peak_hours || "5:00 PM – 8:00 PM",
        Array.isArray(festive_days) ? festive_days : [],
        JSON.stringify(Array.isArray(services) ? services : []),
        prefix,
      ],
    );
    const shop = rows[0];
    await pg.query("INSERT INTO counters (shop_id, label, status) VALUES ($1, 'Counter 1', 'active')", [shop.id]);
    return res.status(201).json(shop);
  } catch (err) {
    console.error("POST /shops/register error:", err);
    return res.status(500).json({ error: "Failed to register shop" });
  }
});

app.patch("/api/v1/shops/:slug/profile", async (req, res) => {
  const { name, shop_type, location_text, address, peak_hours, festive_days, peak_mode_active, services } = req.body || {};
  try {
    const { rows } = await pg.query(
      `UPDATE shops
       SET name = COALESCE($1, name),
           shop_type = COALESCE($2, shop_type),
           location_text = COALESCE($3, location_text),
           address = COALESCE($4, address),
           peak_hours = COALESCE($5, peak_hours),
           festive_days = COALESCE($6, festive_days),
           peak_mode_active = COALESCE($7, peak_mode_active),
           services_json = COALESCE($8::jsonb, services_json)
       WHERE slug = $9
       RETURNING *`,
      [
        name || null,
        shop_type || null,
        location_text || null,
        address || null,
        peak_hours || null,
        Array.isArray(festive_days) ? festive_days : null,
        typeof peak_mode_active === "boolean" ? peak_mode_active : null,
        Array.isArray(services) ? JSON.stringify(services) : null,
        req.params.slug,
      ],
    );
    if (rows.length === 0) return res.status(404).json({ error: "Shop not found" });
    await broadcastShopUpdate(req.params.slug);
    return res.json(rows[0]);
  } catch (err) {
    console.error("PATCH /shops/:slug/profile error:", err);
    return res.status(500).json({ error: "Failed to update shop profile" });
  }
});

// --- 4. Queue Operations ---
app.get("/api/v1/shops/:slug", async (req, res) => {
  try {
    const snapshot = await getShopSnapshot(req.params.slug);
    if (!snapshot) return res.status(404).json({ error: "Shop not found" });
    return res.json(snapshot);
  } catch (err) {
    console.error("GET /shops/:slug error:", err);
    return res.status(500).json({ error: "Internal server error" });
  }
});

app.post("/api/v1/shops/:slug/tokens", async (req, res) => {
  const idempotencyKey = req.header("Idempotency-Key") || crypto.randomUUID();
  const idempRedisKey = `idemp:${idempotencyKey}`;
  try {
    const cached = await redis.get(idempRedisKey);
    if (cached) return res.status(200).json(JSON.parse(cached));

    const { rows: shops } = await pg.query(
      "SELECT id, slug, token_prefix FROM shops WHERE slug = $1",
      [req.params.slug],
    );
    if (shops.length === 0) return res.status(404).json({ error: "Shop not found" });
    const shop = shops[0];

    const seqKey = `seq:${shop.id}:${todayKey()}`;
    const seqNum = await redis.incr(seqKey);
    if (seqNum === 1) await redis.expire(seqKey, 86400);
    const tokenCode = `${shop.token_prefix}-${String(seqNum).padStart(3, "0")}`;

    const guestName = (req.body?.guest_name || "Guest").slice(0, 80);
    const serviceType = (req.body?.service_type || "General").slice(0, 80);
    const source = req.body?.source === "walk_in" ? "walk_in" : "qr";

    const { rows: inserted } = await pg.query(
      `INSERT INTO queue_tokens (shop_id, token_code, guest_name, service_type, source, idempotency_key)
       VALUES ($1, $2, $3, $4, $5, $6)
       RETURNING id, token_code, guest_name, service_type, source, status, joined_at`,
      [shop.id, tokenCode, guestName, serviceType, source, idempotencyKey],
    );
    const token = inserted[0];

    await redis.rpush(
      `queue:${shop.id}`,
      JSON.stringify({ id: token.id, token_code: token.token_code, guest_name: token.guest_name, service_type: token.service_type, source: token.source }),
    );
    await redis.set(idempRedisKey, JSON.stringify(token), "EX", 300, "NX");
    await broadcastShopUpdate(shop.slug);
    return res.status(201).json(token);
  } catch (err) {
    console.error("POST /tokens error:", err);
    return res.status(500).json({ error: "Failed to issue token" });
  }
});

app.post("/api/v1/tokens/:id/cancel-by-staff", async (req, res) => {
  const reason = (req.body?.reason || "Cancelled by staff counter").slice(0, 160);
  try {
    const { rows } = await pg.query(
      `UPDATE queue_tokens SET status = 'cancelled', cancel_reason = $1, completed_at = now()
       WHERE id = $2 AND status IN ('waiting', 'serving')
       RETURNING id, shop_id, counter_id, token_code`,
      [reason, req.params.id],
    );
    if (rows.length === 0) return res.status(404).json({ error: "Token not found" });
    const token = rows[0];

    const items = await redis.lrange(`queue:${token.shop_id}`, 0, -1);
    for (const raw of items) {
      if (JSON.parse(raw).id === token.id) {
        await redis.lrem(`queue:${token.shop_id}`, 1, raw);
        break;
      }
    }
    if (token.counter_id) await redis.hdel(`serving:${token.shop_id}`, token.counter_id);

    const { rows: shops } = await pg.query("SELECT slug FROM shops WHERE id = $1", [token.shop_id]);
    if (shops[0]) {
      await redis.publish(
        `pubsub:shop:${shops[0].slug}`,
        JSON.stringify({ event: "TOKEN_CANCELLED", data: { token_id: token.id, token_code: token.token_code, reason } }),
      );
      await broadcastShopUpdate(shops[0].slug);
    }
    return res.json({ cancelled: true, token_code: token.token_code, reason });
  } catch (err) {
    console.error("POST /cancel-by-staff error:", err);
    return res.status(500).json({ error: "Failed to cancel token" });
  }
});

app.post("/api/v1/tokens/:id/swap-back", async (req, res) => {
  try {
    const { rows } = await pg.query("SELECT id, shop_id, token_code FROM queue_tokens WHERE id = $1 AND status = 'waiting'", [req.params.id]);
    if (rows.length === 0) return res.status(404).json({ error: "Waiting token not found" });
    const token = rows[0];
    const queueKey = `queue:${token.shop_id}`;
    const items = await redis.lrange(queueKey, 0, -1);
    const idx = items.findIndex((raw) => JSON.parse(raw).id === token.id);
    if (idx === -1 || idx >= items.length - 1) {
      return res.status(409).json({ error: "No guest behind this token to swap with" });
    }
    await redis.lset(queueKey, idx, items[idx + 1]);
    await redis.lset(queueKey, idx + 1, items[idx]);

    const { rows: shops } = await pg.query("SELECT slug FROM shops WHERE id = $1", [token.shop_id]);
    if (shops[0]) await broadcastShopUpdate(shops[0].slug);
    return res.json({ swapped: true, token_code: token.token_code, new_position: idx + 2 });
  } catch (err) {
    console.error("POST /swap-back error:", err);
    return res.status(500).json({ error: "Failed to swap slot" });
  }
});

app.post("/api/v1/counters/:id/next", async (req, res) => {
  const counterId = req.params.id;
  const finishStatus = req.body?.previous_status === "no_show" ? "no_show" : "done";
  try {
    const { rows: counters } = await pg.query(
      "SELECT c.id, c.shop_id, s.slug, s.avg_service_s FROM counters c JOIN shops s ON s.id = c.shop_id WHERE c.id = $1",
      [counterId],
    );
    if (counters.length === 0) return res.status(404).json({ error: "Counter not found" });
    const counter = counters[0];

    const prevRaw = await redis.hget(`serving:${counter.shop_id}`, counterId);
    if (prevRaw) {
      const prev = JSON.parse(prevRaw);
      const { rows: doneRows } = await pg.query(
        "UPDATE queue_tokens SET status = $1, completed_at = now() WHERE id = $2 AND status = 'serving' RETURNING called_at, completed_at",
        [finishStatus, prev.id],
      );
      if (finishStatus === "done" && doneRows[0]?.called_at) {
        const actualSec = clamp((new Date(doneRows[0].completed_at) - new Date(doneRows[0].called_at)) / 1000, 30, 1200);
        const newEma = Math.round(counter.avg_service_s * 0.8 + actualSec * 0.2);
        await pg.query("UPDATE shops SET avg_service_s = $1 WHERE id = $2", [newEma, counter.shop_id]);
      }
      await redis.hdel(`serving:${counter.shop_id}`, counterId);
    }

    const nextRaw = await redis.eval(POP_NEXT_TOKEN_LUA, 2, `queue:${counter.shop_id}`, `serving:${counter.shop_id}`, counterId);
    let nextToken = null;
    if (nextRaw) {
      nextToken = JSON.parse(nextRaw);
      await pg.query("UPDATE queue_tokens SET status = 'serving', counter_id = $1, called_at = now() WHERE id = $2", [counterId, nextToken.id]);
    }
    await broadcastShopUpdate(counter.slug);
    return res.json({ now_serving: nextToken });
  } catch (err) {
    console.error("POST /next error:", err);
    return res.status(500).json({ error: "Failed to advance queue" });
  }
});

// --- 5. Cashfree Payment Gateway (Create Order & Verify) ---
app.post("/api/v1/tokens/:id/cashfree-order", async (req, res) => {
  const amount = Number(req.body?.amount);
  const customerPhone = String(req.body?.customer_phone || "9999999999").replace(/\D/g, "").slice(-10) || "9999999999";
  const customerEmail = req.body?.customer_email || "guest@qskip.app";
  const customerName = req.body?.customer_name || "QSkip Guest";

  if (!Number.isFinite(amount) || amount < 1 || amount > 1000000) {
    return res.status(400).json({ error: "Enter a valid bill amount between ₹1 and ₹10,00,000" });
  }

  try {
    const orderId = `QL_${req.params.id.slice(0, 8)}_${Date.now()}`;

    await pg.query(
      "UPDATE queue_tokens SET bill_amount = $1, payment_status = 'pending', payment_order_id = $2 WHERE id = $3",
      [Math.round(amount), orderId, req.params.id],
    );

    if (!CASHFREE_APP_ID || !CASHFREE_SECRET_KEY) {
      return res.json({
        mode: "demo",
        order_id: orderId,
        amount: Math.round(amount),
        message: "Add CASHFREE_APP_ID and CASHFREE_SECRET_KEY in .env to launch live Cashfree Checkout.",
      });
    }

    const cfRes = await fetch(`${CASHFREE_BASE_URL}/orders`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "x-api-version": "2023-08-01",
        "x-client-id": CASHFREE_APP_ID,
        "x-client-secret": CASHFREE_SECRET_KEY,
      },
      body: JSON.stringify({
        order_id: orderId,
        order_amount: Math.round(amount),
        order_currency: "INR",
        customer_details: {
          customer_id: req.params.id,
          customer_name: customerName,
          customer_email: customerEmail,
          customer_phone: customerPhone,
        },
        order_meta: {
          return_url: `${FRONTEND_URL}?order_id={order_id}`,
        },
      }),
    });

    const cfData = await cfRes.json();
    if (!cfRes.ok) {
      console.error("Cashfree error:", cfData);
      return res.status(502).json({ error: cfData.message || "Cashfree order creation failed" });
    }

    return res.json({
      mode: CASHFREE_ENV,
      order_id: cfData.order_id,
      payment_session_id: cfData.payment_session_id,
      amount: Math.round(amount),
    });
  } catch (err) {
    console.error("POST /cashfree-order error:", err);
    return res.status(500).json({ error: "Failed to create Cashfree order" });
  }
});

app.get("/api/v1/payments/cashfree/verify/:orderId", async (req, res) => {
  const { orderId } = req.params;
  if (!CASHFREE_APP_ID || !CASHFREE_SECRET_KEY) {
    return res.status(400).json({ error: "Cashfree credentials not configured" });
  }
  try {
    const cfRes = await fetch(`${CASHFREE_BASE_URL}/orders/${orderId}`, {
      headers: {
        "x-api-version": "2023-08-01",
        "x-client-id": CASHFREE_APP_ID,
        "x-client-secret": CASHFREE_SECRET_KEY,
      },
    });
    const cfData = await cfRes.json();
    if (!cfRes.ok) return res.status(502).json({ error: cfData.message || "Verification failed" });

    if (cfData.order_status === "PAID") {
      const { rows } = await pg.query(
        `UPDATE queue_tokens SET payment_status = 'paid', payment_method = 'Cashfree', paid_at = now()
         WHERE payment_order_id = $1
         RETURNING id, shop_id, token_code, bill_amount, payment_status`,
        [orderId],
      );
      if (rows[0]) {
        const { rows: shops } = await pg.query("SELECT slug FROM shops WHERE id = $1", [rows[0].shop_id]);
        if (shops[0]) await broadcastShopUpdate(shops[0].slug);
      }
    }
    return res.json({ order_id: orderId, order_status: cfData.order_status });
  } catch (err) {
    console.error("GET /verify error:", err);
    return res.status(500).json({ error: "Failed to verify payment" });
  }
});

// --- WebSocket Server ---
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
const roomClients = new Map();

redisSub.psubscribe("pubsub:shop:*");
redisSub.on("pmessage", (_pattern, channel, message) => {
  const slug = channel.replace("pubsub:shop:", "");
  const clients = roomClients.get(slug);
  if (!clients) return;
  for (const ws of clients) {
    if (ws.readyState === ws.OPEN) ws.send(message);
  }
});

wss.on("connection", async (ws, req) => {
  const match = (req.url || "").match(/^\/ws\/shops\/([a-zA-Z0-9_-]+)/);
  if (!match) return ws.close(1008, "Invalid WebSocket path");
  const slug = match[1];
  if (!roomClients.has(slug)) roomClients.set(slug, new Set());
  roomClients.get(slug).add(ws);

  const snapshot = await getShopSnapshot(slug).catch(() => null);
  if (snapshot && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify({ event: "QUEUE_UPDATED", data: snapshot }));
  }

  ws.on("close", () => {
    const clients = roomClients.get(slug);
    if (clients) {
      clients.delete(ws);
      if (clients.size === 0) roomClients.delete(slug);
    }
  });
});

server.listen(PORT, () => {
  console.log(`QSkip v3 live backend listening on http://localhost:${PORT}`);
});
