// Analytics service: consumes every topic and materializes live metrics
// into Redis (counters, per-minute timeseries, top-products sorted set).
// Runs in the shared consumer group "analytics-svc": scale it to 3
// instances and Kafka rebalances the partitions across them.
import express from 'express';
import { createRedis, createKafka, ensureTopics, createProducer, runConsumer, TOPICS } from '@stampede/lib';

const PORT = +(process.env.PORT || 4716);
const INSTANCE = `analytics-${process.pid}-${Math.random().toString(36).slice(2, 6)}`;

const redis = createRedis();
const kafka = createKafka(INSTANCE);
await ensureTopics(kafka);
const producer = await createProducer(kafka);

const minuteKey = (at) => `an:ts:${Math.floor(at / 60000)}`;

await runConsumer({
  kafka,
  redis,
  groupId: 'analytics-svc',
  topics: [TOPICS.orders, TOPICS.inventory, TOPICS.payments, TOPICS.catalog, TOPICS.dlt],
  producer,
  log: console.log,
  concurrency: 8,
  handler: async ({ event, partition, topic }) => {
    const m = redis
      .multi()
      .hincrby('an:totals', event.type, 1)
      .hincrby('an:consumers', `${INSTANCE}:p${partition}`, 1)
      .expire('an:consumers', 30)
      .hincrby(minuteKey(event.at), event.type, 1)
      .expire(minuteKey(event.at), 7200);
    if (event.type === 'order.confirmed') {
      m.zincrby('an:top', event.data.qty || 1, event.data.productId);
      m.incrby('an:revenue', event.data.amount || 0);
    }
    await m.exec();
  },
});

const app = express();

app.get('/summary', async (_req, res) => {
  const [totals, revenue, consumers] = await Promise.all([
    redis.hgetall('an:totals'),
    redis.get('an:revenue'),
    redis.hgetall('an:consumers'),
  ]);
  const n = (k) => +(totals[k] || 0);
  res.json({
    placed: n('order.placed'),
    confirmed: n('order.confirmed'),
    failed: n('order.failed'),
    reserved: n('inventory.reserved'),
    rejected: n('inventory.rejected'),
    released: n('inventory.released'),
    charged: n('payment.charged'),
    declined: n('payment.failed'),
    poison: n('dlt.poison'),
    revenue: +(revenue || 0),
    consumers: Object.keys(consumers).sort(),
  });
});

app.get('/timeseries', async (req, res) => {
  const minutes = Math.min(+(req.query.minutes || 30), 120);
  const nowMin = Math.floor(Date.now() / 60000);
  const pipe = redis.pipeline();
  for (let i = minutes - 1; i >= 0; i--) pipe.hgetall(`an:ts:${nowMin - i}`);
  const rows = await pipe.exec();
  res.json(
    rows.map(([, h], idx) => {
      const min = nowMin - (minutes - 1 - idx);
      return {
        t: new Date(min * 60000).toISOString().slice(11, 16),
        placed: +(h?.['order.placed'] || 0),
        confirmed: +(h?.['order.confirmed'] || 0),
        failed: +(h?.['order.failed'] || 0),
      };
    })
  );
});

app.get('/top', async (_req, res) => {
  const flat = await redis.zrevrange('an:top', 0, 9, 'WITHSCORES');
  const out = [];
  for (let i = 0; i < flat.length; i += 2) out.push({ productId: flat[i], sold: +flat[i + 1] });
  res.json(out);
});

app.get('/health', (_req, res) => res.json({ ok: true, instance: INSTANCE }));
app.listen(PORT, () => console.log(`[${INSTANCE}] analytics on :${PORT}`));
