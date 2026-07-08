import test from 'node:test';
import assert from 'node:assert/strict';
import { createRedis } from '../src/redis.js';
import { createCache, L1Cache } from '../src/cache.js';

const url = (process.env.REDIS_URL || 'redis://127.0.0.1:6379').replace(/\/\d+$/, '') + '/13';
const r = createRedis(url);
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

test.before(async () => {
  await r.flushdb();
});
test.after(async () => {
  await r.quit();
});

test('cache-aside: first read loads, second read hits', async () => {
  const cache = createCache(r);
  let loads = 0;
  const loader = async () => {
    loads++;
    return { name: 'thing' };
  };
  const a = await cache.getOrLoad('k1', loader);
  const b = await cache.getOrLoad('k1', loader);
  assert.deepEqual(a, b);
  assert.equal(loads, 1);
  const m = await cache.metrics();
  assert.equal(m.db_loads, 1);
  assert.ok(m.l1_hits >= 1);
});

test('stampede protection: 50 concurrent cold misses cause exactly 1 load', async () => {
  await r.flushdb();
  let loads = 0;
  const slowLoader = async () => {
    loads++;
    await sleep(300);
    return { v: 42 };
  };
  // separate cache instances = separate L1s, like separate processes
  const results = await Promise.all(
    Array.from({ length: 50 }, () => createCache(r, { l1: new L1Cache() }).getOrLoad('hot', slowLoader))
  );
  assert.equal(loads, 1);
  for (const res of results) assert.deepEqual(res, { v: 42 });
});

test('without protection the stampede hits the loader many times', async () => {
  await r.flushdb();
  let loads = 0;
  const slowLoader = async () => {
    loads++;
    await sleep(100);
    return { v: 1 };
  };
  await Promise.all(
    Array.from({ length: 20 }, () =>
      createCache(r, { l1: new L1Cache() }).getOrLoad('hot2', slowLoader, { protect: false })
    )
  );
  assert.ok(loads >= 10, `expected many loads, got ${loads}`);
});

test('invalidate clears both tiers', async () => {
  await r.flushdb();
  const cache = createCache(r);
  let loads = 0;
  const loader = async () => ({ n: ++loads });
  assert.deepEqual(await cache.getOrLoad('k2', loader), { n: 1 });
  await cache.invalidate('k2');
  assert.deepEqual(await cache.getOrLoad('k2', loader), { n: 2 });
});

test('L1 evicts least-recently-used at capacity', () => {
  const l1 = new L1Cache({ max: 2, ttlMs: 60000 });
  l1.set('a', 1);
  l1.set('b', 2);
  l1.get('a'); // refresh a
  l1.set('c', 3); // evicts b
  assert.equal(l1.get('a'), 1);
  assert.equal(l1.get('b'), undefined);
  assert.equal(l1.get('c'), 3);
});
