import { Kafka, logLevel } from 'kafkajs';

// Topic map. Keying strategy is deliberate:
//  - orders.events    keyed by orderId   -> per-order event ordering
//  - inventory.events keyed by productId -> all stock movements for one
//                                           product land on one partition
//  - payments.events  keyed by orderId
//  - catalog.events   keyed by productId -> cache invalidation fan-out
export const TOPICS = {
  orders: 'orders.events',
  inventory: 'inventory.events',
  payments: 'payments.events',
  catalog: 'catalog.events',
  dlt: 'stampede.dlt',
};

export function createKafka(clientId) {
  return new Kafka({
    clientId,
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    logLevel: logLevel.NOTHING,
    retry: { retries: 10, initialRetryTime: 300 },
  });
}

export async function ensureTopics(kafka) {
  const admin = kafka.admin();
  await admin.connect();
  await admin
    .createTopics({
      topics: Object.values(TOPICS).map((topic) => ({
        topic,
        numPartitions: 3,
        replicationFactor: 1,
      })),
      waitForLeaders: true,
    })
    .catch(() => {}); // already exist
  await admin.disconnect();
}

export function makeEvent(type, data) {
  return {
    id: `e_${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`,
    type,
    at: Date.now(),
    data,
  };
}

export async function createProducer(kafka) {
  const p = kafka.producer({ allowAutoTopicCreation: true });
  await p.connect();
  return {
    raw: p,
    send: (topic, key, event) =>
      p.send({ topic, messages: [{ key: String(key), value: JSON.stringify(event) }] }),
    disconnect: () => p.disconnect(),
  };
}

// Consumer wrapper providing the guarantees every Kafka consumer needs:
//  1. idempotency  - Kafka is at-least-once; a Redis NX marker per
//     (group, eventId) makes redelivered events no-ops
//  2. poison handling - a handler that throws sends the event to the
//     dead-letter topic instead of wedging the partition
//  3. optional concurrency - Kafka serializes handling per partition, which
//     protects ordering but caps throughput at partitions x handler-latency.
//     Where events are independent (payments: one event per order), opting
//     into concurrent batch processing trades ordering we don't need for
//     throughput we do. Crash mid-batch redelivers the batch; the
//     idempotency markers make the replays no-ops.
export async function runConsumer({ kafka, redis, groupId, topics, producer, handler, log, concurrency = 1 }) {
  const consumer = kafka.consumer({
    groupId,
    sessionTimeout: 10000,
    heartbeatInterval: 3000,
  });
  await consumer.connect();
  // fromBeginning: a *fresh* group starts at the earliest offset, so events
  // produced while the group was still joining are consumed, not skipped.
  // Restarts resume from committed offsets regardless.
  for (const topic of topics) await consumer.subscribe({ topic, fromBeginning: true });

  async function handleOne(message, topic, partition) {
    let event;
    try {
      event = JSON.parse(message.value.toString());
    } catch {
      return; // unparseable: drop
    }
    const seenKey = `processed:${groupId}:${event.id}`;
    const firstDelivery = await redis.set(seenKey, '1', 'EX', 3600, 'NX');
    if (!firstDelivery) return;
    try {
      await handler({ event, topic, partition, key: message.key?.toString() });
    } catch (err) {
      log?.(`[${groupId}] ${event.type} handler failed: ${err.message} -> DLT`);
      if (producer) {
        await producer
          .send(
            TOPICS.dlt,
            message.key?.toString() || '',
            makeEvent('dlt.poison', {
              originalTopic: topic,
              originalEvent: event,
              error: String(err.message || err),
              group: groupId,
            })
          )
          .catch(() => {});
      }
    }
  }

  if (concurrency <= 1) {
    await consumer.run({
      partitionsConsumedConcurrently: 3,
      eachMessage: ({ topic, partition, message }) => handleOne(message, topic, partition),
    });
  } else {
    await consumer.run({
      partitionsConsumedConcurrently: 3,
      eachBatch: async ({ batch, heartbeat }) => {
        const msgs = batch.messages;
        let i = 0;
        await Promise.all(
          Array.from({ length: Math.min(concurrency, msgs.length) }, async () => {
            while (i < msgs.length) {
              const m = msgs[i++];
              await handleOne(m, batch.topic, batch.partition);
            }
          })
        );
        await heartbeat();
      },
    });
  }
  return consumer;
}
