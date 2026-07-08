// Payments service: a deliberately slow and flaky mock PSP. Consumes
// inventory.reserved, "charges the card" with 100-500ms latency and a
// configurable decline rate, then emits payment.charged|failed. Kill this
// service mid-sale: orders queue up in Kafka and drain when it returns.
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

const PORT = +(process.env.PORT || 4713);
const FAIL_RATE = +(process.env.PAYMENT_FAIL_RATE ?? 0.15);
const MIN_MS = +(process.env.PAYMENT_MIN_MS ?? 100);
const MAX_MS = +(process.env.PAYMENT_MAX_MS ?? 500);
const INSTANCE = `payments-${process.pid}`;

const redis = createRedis();
const kafka = createKafka(INSTANCE);
await ensureTopics(kafka);
const producer = await createProducer(kafka);

const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

await runConsumer({
  kafka,
  redis,
  groupId: 'payments-svc',
  topics: [TOPICS.inventory],
  producer,
  log: console.log,
  concurrency: 32,
  handler: async ({ event }) => {
    if (event.type !== 'inventory.reserved') return;
    const d = event.data;
    await sleep(MIN_MS + Math.random() * (MAX_MS - MIN_MS));
    const declined = Math.random() < FAIL_RATE;
    await producer.send(
      TOPICS.payments,
      d.orderId,
      makeEvent(declined ? 'payment.failed' : 'payment.charged', d)
    );
  },
});

const app = express();
app.get('/health', (_req, res) => res.json({ ok: true, instance: INSTANCE, failRate: FAIL_RATE }));
app.listen(PORT, () => console.log(`[${INSTANCE}] payments on :${PORT} (declines ${FAIL_RATE * 100}%)`));
