// Catalog service: owns the products database and is the caching showcase.
// Reads go L1 (in-process LRU) -> L2 (Redis, stampede-protected,
// stale-while-revalidate) -> Postgres. Writes publish product.updated to
// Kafka; every service instance holding a cached copy consumes and
// invalidates. Consuming an event stream (vs pub/sub) means a restarting
// instance replays invalidations it missed.
import express from 'express';
import pg from 'pg';
import {
  createRedis,
  createKafka,
  ensureTopics,
  createProducer,
  runConsumer,
  makeEvent,
  createCache,
  L1Cache,
  TOPICS,
} from '@stampede/lib';

const PORT = +(process.env.PORT || 4711);
const INSTANCE = `catalog-${process.pid}-${Math.random().toString(36).slice(2, 6)}`;

const db = new pg.Pool({
  connectionString: process.env.DATABASE_URL || 'postgres://postgres:stampede@localhost:5434/catalog',
  max: 10,
});
const redis = createRedis();
const cache = createCache(redis, { l1: new L1Cache({ max: 200, ttlMs: 2000 }) });
const kafka = createKafka(INSTANCE);
await ensureTopics(kafka);
const producer = await createProducer(kafka);

await db.query(`CREATE TABLE IF NOT EXISTS products (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  price INTEGER NOT NULL,
  description TEXT DEFAULT '',
  updated_at TIMESTAMPTZ DEFAULT now()
)`);

const { rows: existing } = await db.query('SELECT count(*)::int AS n FROM products');
if (existing[0].n === 0) {
  const seed = [
    ['flash-1', 'Quantum Phone X', 49999, 'The flash sale product. 10:00 AM. Good luck.'],
    ['p-2', 'Mech Keyboard 75', 8999, 'Hot-swappable, gasket mount'],
    ['p-3', 'Noise-Cancelling Buds', 4999, '40h battery, multipoint'],
    ['p-4', '4K Action Cam', 21999, 'Waterproof to 10m'],
    ['p-5', 'Smartwatch S9', 12999, 'AMOLED, 14-day battery'],
    ['p-6', 'Espresso Grinder', 15999, '48mm burrs, single dose'],
    ['p-7', 'Gaming Mouse Pro', 3499, '58g, 8k polling'],
    ['p-8', 'USB-C Dock 11-in-1', 6499, 'Dual 4K60 out'],
    ['p-9', 'Air Purifier Mini', 7999, 'HEPA H13, 30sqm'],
    ['p-10', 'Ring Light Studio', 2999, '18in bi-color'],
    ['p-11', 'Portable SSD 2TB', 13999, '2000MB/s, USB4'],
    ['p-12', 'Standing Desk Motor', 24999, 'Dual motor, memory presets'],
  ];
  for (const [id, name, price, description] of seed) {
    await db.query('INSERT INTO products (id, name, price, description) VALUES ($1,$2,$3,$4)', [
      id, name, price, description,
    ]);
  }
  console.log(`[${INSTANCE}] seeded ${seed.length} products`);
}

async function loadProduct(id, slowMs = 0) {
  // slowMs simulates an expensive query (joins, aggregates) - stampedes only
  // exist when the load takes longer than the gap between concurrent misses
  if (slowMs) await new Promise((res) => setTimeout(res, slowMs));
  const { rows } = await db.query('SELECT * FROM products WHERE id = $1', [id]);
  return rows[0] || null;
}

// Invalidation consumer: unique group per instance so every replica gets
// every invalidation event (broadcast semantics over a consumer group API).
await runConsumer({
  kafka,
  redis,
  groupId: `catalog-invalidate-${INSTANCE}`,
  topics: [TOPICS.catalog],
  producer,
  log: console.log,
  handler: async ({ event }) => {
    if (event.type !== 'product.updated') return;
    await cache.invalidate(`product:${event.data.productId}`);
    await cache.invalidate('products:all');
  },
});

const app = express();
app.use(express.json());

app.get('/products', async (_req, res) => {
  const products = await cache.getOrLoad(
    'products:all',
    async () => (await db.query('SELECT * FROM products ORDER BY id')).rows,
    { ttlSec: 30, staleSec: 30 }
  );
  res.json(products);
});

app.get('/products/:id', async (req, res) => {
  // ?nostampede=1 disables the per-key loader lock - exists purely so the
  // stampede load test can demonstrate the before/after difference
  const protect = req.query.nostampede !== '1';
  const slowMs = Math.min(+(req.query.slowms || 0), 1000);
  const product = await cache.getOrLoad(
    `product:${req.params.id}`,
    () => loadProduct(req.params.id, slowMs),
    { ttlSec: 30, staleSec: 30, protect }
  );
  if (!product) return res.status(404).json({ error: 'not found' });
  res.json(product);
});

app.put('/products/:id', async (req, res) => {
  const { name, price, description } = req.body;
  const { rows } = await db.query(
    `UPDATE products SET name = COALESCE($2, name), price = COALESCE($3, price),
     description = COALESCE($4, description), updated_at = now()
     WHERE id = $1 RETURNING *`,
    [req.params.id, name, price, description]
  );
  if (!rows[0]) return res.status(404).json({ error: 'not found' });
  await producer.send(TOPICS.catalog, req.params.id, makeEvent('product.updated', { productId: req.params.id }));
  res.json(rows[0]);
});

app.get('/metrics/cache', async (_req, res) => res.json(await cache.metrics()));
app.post('/metrics/cache/reset', async (_req, res) => {
  await cache.resetMetrics();
  cache.l1.clear();
  res.json({ ok: true });
});
app.post('/cache/flush', async (req, res) => {
  cache.l1.clear();
  await cache.invalidate(`product:${req.body.productId || 'flash-1'}`);
  res.json({ ok: true });
});
app.get('/health', (_req, res) => res.json({ ok: true, instance: INSTANCE }));

app.listen(PORT, () => console.log(`[${INSTANCE}] catalog on :${PORT}`));
