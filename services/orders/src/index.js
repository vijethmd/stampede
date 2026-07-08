// Orders service: owns the orders database and starts the saga. It never
// talks to inventory or payments directly - the whole order lifecycle is
// choreographed over Kafka:
//   order.placed -> (inventory) -> inventory.reserved|rejected
//                -> (payments)  -> payment.charged|failed
//                -> back here   -> confirmed / failed (+ compensation)
import express from 'express';
import pg from 'pg';
import {
  createRedis,
  createKafka,
  ensureTopics,
  createProducer,
  runConsumer,
  makeEvent,
  TOPICS,
} from '@stampede/lib';

const PORT = +(process.env.PORT || 4714);
const CATALOG_URL = process.env.CATALOG_URL || 'http://localhost:4711';
const INSTANCE = `orders-${process.pid}`;

const db = new pg.Pool({
  connectionString: process.env.DATABASE_URL || 'postgres://postgres:stampede@localhost:5434/orders',
  max: 20,
});
const redis = createRedis();
const kafka = createKafka(INSTANCE);
await ensureTopics(kafka);
const producer = await createProducer(kafka);

await db.query(`CREATE TABLE IF NOT EXISTS orders (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  amount INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  reason TEXT,
  placed_at BIGINT NOT NULL,
  finished_at BIGINT
)`);
await db.query('CREATE INDEX IF NOT EXISTS orders_placed_idx ON orders (placed_at DESC)');

async function finish(orderId, status, reason = null) {
  const { rows } = await db.query(
    `UPDATE orders SET status = $2, reason = $3, finished_at = $4
     WHERE id = $1 AND status = 'pending' RETURNING *`,
    [orderId, status, reason, Date.now()]
  );
  return rows[0];
}

await runConsumer({
  kafka,
  redis,
  groupId: 'orders-svc',
  topics: [TOPICS.inventory, TOPICS.payments],
  producer,
  log: console.log,
  concurrency: 16,
  handler: async ({ event }) => {
    const d = event.data;
    if (event.type === 'inventory.rejected') {
      const order = await finish(d.orderId, 'failed', d.reason === 'insufficient' ? 'out_of_stock' : d.reason);
      if (order) await producer.send(TOPICS.orders, d.orderId, makeEvent('order.failed', { ...d, reason: order.reason }));
    } else if (event.type === 'payment.charged') {
      const order = await finish(d.orderId, 'confirmed');
      if (order) await producer.send(TOPICS.orders, d.orderId, makeEvent('order.confirmed', d));
    } else if (event.type === 'payment.failed') {
      const order = await finish(d.orderId, 'failed', 'payment_declined');
      if (order) await producer.send(TOPICS.orders, d.orderId, makeEvent('order.failed', { ...d, reason: 'payment_declined' }));
    }
  },
});

const app = express();
app.use(express.json());

app.post('/orders', async (req, res) => {
  try {
    const { productId, qty = 1, userId = 'anonymous' } = req.body;
    if (!productId) return res.status(400).json({ error: 'productId required' });

    // price lookup goes through catalog's cached read path
    const pRes = await fetch(`${CATALOG_URL}/products/${productId}`);
    if (!pRes.ok) return res.status(404).json({ error: 'unknown product' });
    const product = await pRes.json();

    const id = `o_${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
    const amount = product.price * qty;
    await db.query(
      'INSERT INTO orders (id, user_id, product_id, qty, amount, placed_at) VALUES ($1,$2,$3,$4,$5,$6)',
      [id, userId, productId, qty, amount, Date.now()]
    );
    await producer.send(TOPICS.orders, id, makeEvent('order.placed', { orderId: id, productId, qty, userId, amount }));
    res.status(201).json({ id, status: 'pending' });
  } catch (e) {
    res.status(500).json({ error: String(e.message || e) });
  }
});

app.get('/orders/recent', async (req, res) => {
  const { rows } = await db.query('SELECT * FROM orders ORDER BY placed_at DESC LIMIT $1', [
    Math.min(+(req.query.limit || 50), 200),
  ]);
  res.json(rows);
});

app.get('/orders/stats', async (_req, res) => {
  const { rows } = await db.query(`SELECT
    count(*)::int AS total,
    count(*) FILTER (WHERE status = 'pending')::int AS pending,
    count(*) FILTER (WHERE status = 'confirmed')::int AS confirmed,
    count(*) FILTER (WHERE reason = 'out_of_stock')::int AS failed_out_of_stock,
    count(*) FILTER (WHERE reason = 'payment_declined')::int AS failed_payment,
    COALESCE(sum(amount) FILTER (WHERE status = 'confirmed'), 0)::bigint AS revenue,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY finished_at - placed_at)
      FILTER (WHERE finished_at IS NOT NULL) AS saga_p50_ms,
    percentile_cont(0.99) WITHIN GROUP (ORDER BY finished_at - placed_at)
      FILTER (WHERE finished_at IS NOT NULL) AS saga_p99_ms
    FROM orders`);
  res.json(rows[0]);
});

app.get('/orders/:id', async (req, res) => {
  const { rows } = await db.query('SELECT * FROM orders WHERE id = $1', [req.params.id]);
  if (!rows[0]) return res.status(404).json({ error: 'not found' });
  res.json(rows[0]);
});

app.post('/admin/truncate', async (_req, res) => {
  await db.query('TRUNCATE orders');
  res.json({ ok: true });
});
app.get('/health', (_req, res) => res.json({ ok: true, instance: INSTANCE }));

app.listen(PORT, () => console.log(`[${INSTANCE}] orders on :${PORT}`));
