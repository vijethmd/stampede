// Notifications service: pure Kafka consumer. Turns terminal order events
// into user-facing notifications (kept in a capped Redis list for the demo;
// swap for email/push in real life).
import express from 'express';
import { createRedis, createKafka, ensureTopics, createProducer, runConsumer, TOPICS } from '@stampede/lib';

const PORT = +(process.env.PORT || 4715);
const INSTANCE = `notifications-${process.pid}`;

const redis = createRedis();
const kafka = createKafka(INSTANCE);
await ensureTopics(kafka);
const producer = await createProducer(kafka);

await runConsumer({
  kafka,
  redis,
  groupId: 'notifications-svc',
  topics: [TOPICS.orders],
  producer,
  log: console.log,
  concurrency: 8,
  handler: async ({ event }) => {
    if (event.type !== 'order.confirmed' && event.type !== 'order.failed') return;
    const d = event.data;
    const message =
      event.type === 'order.confirmed'
        ? `Order ${d.orderId} confirmed: ${d.qty} x ${d.productId} for Rs.${d.amount}`
        : `Order ${d.orderId} failed (${d.reason})`;
    await redis
      .multi()
      .lpush('notif:recent', JSON.stringify({ userId: d.userId, message, type: event.type, at: event.at }))
      .ltrim('notif:recent', 0, 199)
      .incr('metrics:notif:sent')
      .exec();
  },
});

const app = express();
app.get('/notifications', async (req, res) => {
  const raw = await redis.lrange('notif:recent', 0, Math.min(+(req.query.limit || 50), 200) - 1);
  res.json(raw.map((s) => JSON.parse(s)));
});
app.get('/health', (_req, res) => res.json({ ok: true, instance: INSTANCE }));
app.listen(PORT, () => console.log(`[${INSTANCE}] notifications on :${PORT}`));
