// API gateway: single public entrypoint. Redis sliding-window rate
// limiting, thin JSON proxying to the internal services, a Kafka->SSE
// bridge so the dashboard can watch the saga live, and it serves the
// built dashboard.
import express from 'express';
import cors from 'cors';
import { existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRedis, createKafka, TOPICS } from '@stampede/lib';

const PORT = +(process.env.PORT || 4700);
const RATE_LIMIT = +(process.env.RATE_LIMIT || 5000); // per window per ip
const RATE_WINDOW_MS = +(process.env.RATE_WINDOW_MS || 10000);

const SERVICES = {
  catalog: process.env.CATALOG_URL || 'http://localhost:4711',
  inventory: process.env.INVENTORY_URL || 'http://localhost:4712',
  orders: process.env.ORDERS_URL || 'http://localhost:4714',
  notifications: process.env.NOTIFICATIONS_URL || 'http://localhost:4715',
  analytics: process.env.ANALYTICS_URL || 'http://localhost:4716',
};

const redis = createRedis();
const app = express();
app.use(cors());
app.use(express.json({ limit: '64kb' }));

// ---- rate limiting (skip the SSE stream) ----
app.use(async (req, res, next) => {
  if (req.path === '/api/events') return next();
  const key = req.ip || 'unknown';
  const allowed = await redis.ratelimit(key, Date.now(), RATE_WINDOW_MS, RATE_LIMIT).catch(() => 1);
  if (!allowed) {
    await redis.incr('metrics:gw:throttled').catch(() => {});
    return res.status(429).json({ error: 'rate limit exceeded, slow down' });
  }
  next();
});

// strict demo endpoint: 5 requests per 10s, so 429s are easy to show
app.get('/api/limited', async (req, res) => {
  const ok = await redis.ratelimit(`demo:${req.ip}`, Date.now(), 10000, 5);
  if (!ok) return res.status(429).json({ error: 'demo limit: 5 requests per 10s' });
  res.json({ ok: true });
});

// ---- JSON proxy to internal services ----
function proxyTo(base) {
  return async (req, res) => {
    try {
      const url = base + req.url;
      const init = { method: req.method, headers: { 'Content-Type': 'application/json' } };
      if (req.method !== 'GET' && req.method !== 'HEAD') init.body = JSON.stringify(req.body ?? {});
      const upstream = await fetch(url, init);
      res.status(upstream.status);
      const text = await upstream.text();
      res.set('Content-Type', upstream.headers.get('content-type') || 'application/json');
      res.send(text);
    } catch (e) {
      res.status(502).json({ error: `upstream unreachable: ${e.message}` });
    }
  };
}
for (const [name, base] of Object.entries(SERVICES)) app.use(`/api/${name}`, proxyTo(base));

app.get('/api/gateway/metrics', async (_req, res) => {
  res.json({ throttled: +(await redis.get('metrics:gw:throttled')) || 0, rateLimit: RATE_LIMIT, windowMs: RATE_WINDOW_MS });
});

// ---- Kafka -> SSE bridge: the dashboard's live saga feed ----
const sseClients = new Set();
const kafka = createKafka(`gateway-${process.pid}`);
const sseConsumer = kafka.consumer({ groupId: `gateway-sse-${process.pid}-${Date.now().toString(36)}` });
await sseConsumer.connect();
for (const topic of [TOPICS.orders, TOPICS.inventory, TOPICS.payments, TOPICS.catalog, TOPICS.dlt]) {
  await sseConsumer.subscribe({ topic });
}
await sseConsumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    if (!sseClients.size) return;
    const line = JSON.stringify({ topic, partition, event: JSON.parse(message.value.toString()) });
    for (const client of sseClients) client.write(`data: ${line}\n\n`);
  },
});

app.get('/api/events', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.flushHeaders();
  res.write(': connected\n\n');
  sseClients.add(res);
  const ping = setInterval(() => res.write(': ping\n\n'), 25000);
  req.on('close', () => {
    clearInterval(ping);
    sseClients.delete(res);
  });
});

// ---- dashboard ----
const dist = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '..', 'dashboard', 'dist');
if (existsSync(dist)) {
  app.use(express.static(dist));
  app.get(/^\/(?!api).*/, (_req, res) => res.sendFile(join(dist, 'index.html')));
} else {
  app.get('/', (_req, res) => res.json({ name: 'stampede', note: 'run `npm run build` to serve the dashboard' }));
}

app.listen(PORT, () => console.log(`[gateway] stampede gateway on :${PORT}`));
