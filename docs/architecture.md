# Stampede architecture

Design decisions and the reasoning behind them. Companion to the README.

## Why choreography, not orchestration

The order saga is choreographed: each service reacts to events and emits
its own. There is no coordinator that calls inventory then payments then
orders. Consequences:

- **Services are independent.** Payments can be down for ten minutes; the
  saga does not fail, it pauses. `inventory.reserved` events accumulate in
  Kafka and the moment payments returns, it drains the backlog. This is
  demonstrated live in the outage drill.
- **Adding a consumer costs nothing.** Notifications and analytics were
  added without touching the order flow — they just subscribed.
- The tradeoff: the flow is implicit. You read it from the topic graph, not
  from one function. `docs` + the dashboard's pipeline view mitigate this.

## Partition keying (the part interviewers ask about)

| Topic | Key | Why |
|---|---|---|
| orders.events | orderId | all lifecycle events for one order stay ordered |
| inventory.events | productId | all stock movements for one product serialize onto one partition |
| payments.events | orderId | charge/decline for one order stays ordered |
| catalog.events | productId | invalidations for one product stay ordered |

Note the subtlety: stock *correctness* does not come from partitioning —
it comes from the atomic Lua script. Partitioning by productId is about
locality and bounded reordering, not the oversell guarantee. If correctness
depended on partition-serialized consumption, scaling consumers or DLT
detours would break it. It doesn't.

## Ordering vs throughput: a measured tradeoff

Kafka consumers process messages serially per partition. With 3 partitions
and a payment provider that takes 100-500ms per charge, payment throughput
caps at ~10/s and a 300-order flash sale takes minutes to settle: measured
saga p99 was **82 seconds**.

Where events are independent (every payment concerns a different order),
serial-per-partition ordering buys nothing. The consumer wrapper accepts a
`concurrency` option: it switches to batch consumption and processes up to
N messages of a batch concurrently. Redelivery after a mid-batch crash is
handled by the idempotency markers, not by offset gymnastics.

Result: saga p99 dropped from 82s to **2.9s** (p50 632ms). Same hardware,
one config value — because the bottleneck was a semantics choice, not
capacity.

## Delivery semantics

Kafka gives at-least-once. Every consumer therefore runs behind two
defenses in `packages/lib`:

1. **Idempotency markers**: `SET processed:{group}:{eventId} NX` — a
   redelivered event is a no-op. The inventory Lua scripts are additionally
   idempotent at the domain level (duplicate reserve for the same order
   returns `duplicate`, double release is a `noop`).
2. **Dead-letter topic**: a handler that throws publishes the poisoned
   event (with original topic, group, error) to `stampede.dlt` and moves
   on, instead of crash-looping on the same offset forever.

## The no-oversell guarantee

All sale-time stock lives in Redis and is mutated only by three Lua
scripts:

- `reserve` — check stock, decrement, record reservation. One atomic step:
  two concurrent buyers cannot both observe the last unit.
- `release` — compensation when payment fails: return units, drop the
  reservation. Idempotent.
- `finalize` — payment succeeded: drop the reservation, keep the decrement.

The flash-sale audit checks five invariants after every run — every buyer
got a verdict, confirmed <= offered stock, stock never negative,
`final = offered - confirmed`, and `confirmed + rejected + declined =
placed`. CI runs this audit on every push.

## The cache, tier by tier

Read path for a product page: **L1** (in-process LRU, ~2s TTL, absorbs the
hot key with zero network hops) -> **L2** (Redis cache-aside, values
wrapped as `{v, exp}`) -> Postgres.

- **Stampede protection**: on a cold miss, `SET lock:cache:{key} NX PX 5000`
  elects one loader. Losers poll the cache key rather than the database.
  Measured: 1,000 concurrent cold reads of one product = 1 Postgres query
  (vs 601 with protection off).
- **Stale-while-revalidate**: after logical expiry but before physical
  expiry, readers get the stale value instantly and a single background
  refresh runs. Latency stays flat through expiry instead of spiking.
- **Invalidation over Kafka**: `product.updated` events invalidate both
  tiers on every instance. Each catalog instance uses a unique consumer
  group for this topic, which turns Kafka's queue semantics into broadcast
  semantics — and unlike Redis pub/sub, a restarting instance replays what
  it missed.

## Failure modes, honestly

- **Reservation leak**: if payments never answers (not down, but silent),
  reservations hold stock until their 1h TTL. A reaper that expires
  reservations back to stock would close this; TTL bounds the damage today.
- **Gateway SSE bridge** uses a throwaway consumer group per process;
  events during a gateway restart are not replayed to browsers (it is a
  live view, not a log).
- **Analytics counters** are Redis, not a warehouse; they trade durability
  for liveness deliberately.
- **Exactly-once**: not claimed, anywhere. At-least-once + idempotency is
  the honest contract, same as production systems.
