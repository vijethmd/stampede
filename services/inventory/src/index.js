// Inventory service: sale-time stock lives in Redis and every mutation is
// an atomic Lua script - reserve (check-and-decrement), release
// (compensation) and finalize. This is the no-oversell guarantee.
// Saga role: order.placed -> reserve -> inventory.reserved|rejected;
// payment.failed -> release; payment.charged -> finalize.
import express from 'express';
import {
  createRedis,
  createKafka,
  ensureTopics,
  createProducer,
  runConsumer,
  makeEvent,
  TOPICS,
} from '@stampede/lib';

const PORT = +(process.env.PORT || 4712);
const INSTANCE = `inventory-${process.pid}`;

const redis = createRedis();
const kafka = createKafka(INSTANCE);
await ensureTopics(kafka);
const producer = await createProducer(kafka);

await runConsumer({
  kafka,
  redis,
  groupId: 'inventory-svc',
  topics: [TOPICS.orders, TOPICS.payments],
  producer,
  log: console.log,
  concurrency: 16,
  handler: async ({ event }) => {
    const d = event.data;
    if (event.type === 'order.placed') {
      const outcome = await redis.reserve(d.productId, d.orderId, d.qty || 1, Date.now());
      if (outcome === 'reserved' || outcome === 'duplicate') {
        await producer.send(TOPICS.inventory, d.productId, makeEvent('inventory.reserved', d));
      } else {
        await producer.send(
          TOPICS.inventory,
          d.productId,
          makeEvent('inventory.rejected', { ...d, reason: outcome })
        );
      }
    } else if (event.type === 'payment.failed') {
      const outcome = await redis.release(d.orderId);
      if (outcome === 'released') {
        await producer.send(TOPICS.inventory, d.productId, makeEvent('inventory.released', d));
      }
    } else if (event.type === 'payment.charged') {
      await redis.finalize(d.orderId);
    }
  },
});

const app = express();
app.use(express.json());

app.get('/stock/:productId', async (req, res) => {
  const stock = await redis.get(`stock:${req.params.productId}`);
  if (stock === null) return res.status(404).json({ error: 'no stock record' });
  res.json({ productId: req.params.productId, stock: +stock });
});

app.put('/stock/:productId', async (req, res) => {
  const qty = +req.body.stock;
  if (!Number.isInteger(qty) || qty < 0) return res.status(400).json({ error: 'stock must be a non-negative integer' });
  await redis.set(`stock:${req.params.productId}`, qty);
  res.json({ productId: req.params.productId, stock: qty });
});

app.get('/metrics', async (_req, res) => {
  const [reserved, rejected, released, finalized] = await redis.mget(
    'metrics:inv:reserved',
    'metrics:inv:rejected',
    'metrics:inv:released',
    'metrics:inv:finalized'
  );
  res.json({
    reserved: +reserved || 0,
    rejected: +rejected || 0,
    released: +released || 0,
    finalized: +finalized || 0,
  });
});
app.get('/health', (_req, res) => res.json({ ok: true, instance: INSTANCE }));

app.listen(PORT, () => console.log(`[${INSTANCE}] inventory on :${PORT}`));
