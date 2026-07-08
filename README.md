# Stampede

[![ci](https://github.com/vijethmd/stampede/actions/workflows/ci.yml/badge.svg)](https://github.com/vijethmd/stampede/actions/workflows/ci.yml)

A flash-sale commerce platform built as event-driven microservices: seven
services choreographing an order saga over **Kafka**, with a **Redis**
caching layer engineered for the thing the project is named after — the
cache stampede. Every reliability and performance claim below is measured
by scripts in this repo, and CI re-runs the flash-sale oversell audit on
every push.

**Measured** (MacBook, single Redpanda broker, one instance of each service):

| Metric | Result |
|---|---|
| Flash sale | 3,000 concurrent buyers vs 300 units: **0 oversold**, books balance exactly |
| Order placement | 2,065 orders/s sustained, p50 63ms |
| Saga end-to-end (place -> reserve -> charge -> confirm) | p50 632ms, p99 2.9s |
| Cache stampede, 1,000 concurrent cold reads | **601 DB queries -> 1** with protection on |
| Payment-service outage mid-sale | orders park in Kafka, **zero lost**, backlog drains on restart |
| Compensation invariant | payment declines = stock releases, exactly (156 = 156) |

## Architecture

```
                          ┌─────────┐   Redis: sliding-window rate limit
        buyers ─────────> │ gateway │   Kafka->SSE bridge for the dashboard
                          └────┬────┘
                 REST          │
   ┌─────────┬─────────┬──────┴──┐
   v         v         v         v
┌───────┐ ┌───────┐ ┌────────┐ ┌──────────────┐
│catalog│ │orders │ │inventory│ │(read APIs of │
│  PG   │ │  PG   │ │ Redis  │ │ every service)│
└───┬───┘ └───┬───┘ └────┬───┘ └──────────────┘
    │         │          │
    └─────────┴────┬─────┴──────────────────────────┐
                   v                                 │
    ═══════════ KAFKA (Redpanda) ═══════════════    │
    orders.events / inventory.events /               │
    payments.events / catalog.events / DLT           │
                   │                                 │
        ┌──────────┼──────────┬──────────┐          │
        v          v          v          v          │
    ┌────────┐ ┌────────┐ ┌─────────────┐ ┌───────────┐
    │payments│ │notific.│ │  analytics  │ │ consumers  │
    │mock PSP│ │        │ │(scale to 3) │ │ everywhere │
    └────────┘ └────────┘ └─────────────┘ └───────────┘
```

**The saga** (choreography — services never call each other to mutate
state, they only react to events):

```
order.placed ──> inventory.reserved ──> payment.charged ──> order.confirmed
     │                    │                    │
     │                    └─> inventory.rejected ─> order.failed (out_of_stock)
     │                                         │
     │                                         └─> payment.failed
     │                                              ├─> order.failed (declined)
     │                                              └─> inventory.released  (compensation)
```

Partition keying is deliberate: order events key on `orderId` (per-order
ordering), inventory events key on `productId` (all movements for one
product serialize onto one partition). See
[docs/architecture.md](docs/architecture.md) for the full design: idempotent
consumers, dead-letter topic, the ordering-vs-throughput tradeoff (opting
into concurrent batch consumption cut saga p99 from 82s to 2.9s), and why
the no-oversell guarantee is one Lua script.

## Where Redis earns its keep

- **Atomic flash-sale inventory** — reserve is a single Lua
  check-and-decrement; 20 concurrent buyers racing for the last unit means
  exactly 1 reservation (unit-tested). Compensation (release) and
  finalization are equally atomic.
- **Two-tier cache-aside** — in-process LRU (L1) in front of Redis (L2) in
  front of Postgres, with live hit-ratio metrics on the dashboard.
- **Stampede protection** — on a cold miss, a per-key `SET NX` lock elects
  one loader; everyone else waits for the cache fill. 1,000 concurrent cold
  reads = 1 database query instead of 601.
- **Stale-while-revalidate** — logically expired entries are served
  instantly while one background caller refreshes.
- **Event-driven invalidation** — product updates publish to Kafka; every
  service instance consumes and invalidates. A restarting instance replays
  invalidations it missed — something plain pub/sub cannot do.
- **Sliding-window rate limiting** at the gateway (sorted-set Lua).
- **Consumer idempotency markers** — Kafka is at-least-once; a `SET NX` per
  (group, eventId) makes redeliveries no-ops.

## Quickstart

```sh
# everything in containers
docker compose up --build
# scale the analytics consumer group and watch partitions rebalance:
docker compose up -d --scale analytics=3

# or run services locally: needs Redis :6379, Kafka :9092, Postgres :5434
docker run -d --name redpanda -p 9092:9092 redpandadata/redpanda:v24.2.7 \
  redpanda start --overprovisioned --smp 1 --memory 512M --node-id 0 --check=false \
  --kafka-addr 0.0.0.0:9092 --advertise-kafka-addr localhost:9092
docker run -d --name pg -p 5434:5432 -e POSTGRES_PASSWORD=stampede postgres:16-alpine
docker exec pg psql -U postgres -c 'CREATE DATABASE catalog' -c 'CREATE DATABASE orders'

npm install && npm run build
npm run stack        # starts all 7 services
```

Dashboard: http://localhost:4700 — storefront with live stock, the saga
event stream (Kafka over SSE), analytics fed by consumers, and cache
metrics.

## Proving it works

```sh
npm test                                          # cache + inventory Lua + rate limiter
node scripts/flashsale.js --buyers 3000 --stock 300   # the oversell audit
node scripts/stampede.js --concurrency 1000           # the cache stampede benchmark
```

The flash sale ends with a five-invariant audit (every buyer got a verdict,
no oversell, stock never negative, books balance, event conservation) and
exits nonzero if any fails. The outage drill: `pkill -f services/payments`
mid-sale, watch orders park as `pending`, restart it, watch the backlog
drain — nothing is lost because the saga lives in Kafka, not in RAM.

## Repo layout

```
packages/lib       shared: Kafka wrapper (idempotency, DLT, concurrency),
                   Redis + Lua (reserve/release/finalize/ratelimit),
                   two-tier stampede-proof cache
services/gateway   rate limiting, JSON proxy, Kafka->SSE bridge, dashboard
services/catalog   products (Postgres) + the caching showcase
services/inventory sale-time stock in Redis, saga reserve/release/finalize
services/orders    orders (Postgres), saga start + terminal states
services/payments  mock PSP: slow, flaky, kill-it-mid-sale-able
services/notifications, services/analytics   pure Kafka consumers
dashboard          React + Tailwind + Recharts
scripts            flashsale audit, stampede benchmark, local stack runner
```
