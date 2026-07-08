import test from 'node:test';
import assert from 'node:assert/strict';
import { createRedis } from '../src/redis.js';

const url = (process.env.REDIS_URL || 'redis://127.0.0.1:6379').replace(/\/\d+$/, '') + '/12';
const r = createRedis(url);

test.before(async () => {
  await r.flushdb();
});
test.after(async () => {
  await r.quit();
});

test('reserve decrements stock and records the reservation', async () => {
  await r.set('stock:p1', 10);
  assert.equal(await r.reserve('p1', 'o1', 3, Date.now()), 'reserved');
  assert.equal(await r.get('stock:p1'), '7');
});

test('reserve is idempotent per order', async () => {
  assert.equal(await r.reserve('p1', 'o1', 3, Date.now()), 'duplicate');
  assert.equal(await r.get('stock:p1'), '7');
});

test('insufficient stock rejects without decrementing', async () => {
  assert.equal(await r.reserve('p1', 'o2', 100, Date.now()), 'insufficient');
  assert.equal(await r.get('stock:p1'), '7');
});

test('unknown product rejects', async () => {
  assert.equal(await r.reserve('ghost', 'o3', 1, Date.now()), 'no_product');
});

test('release returns units to stock (compensation)', async () => {
  assert.equal(await r.release('o1'), 'released');
  assert.equal(await r.get('stock:p1'), '10');
  assert.equal(await r.release('o1'), 'noop'); // idempotent
});

test('finalize keeps the decrement and drops the reservation', async () => {
  await r.reserve('p1', 'o4', 2, Date.now());
  assert.equal(await r.get('stock:p1'), '8');
  assert.equal(await r.finalize('o4'), 1);
  assert.equal(await r.get('stock:p1'), '8'); // sold, not restocked
  assert.equal(await r.release('o4'), 'noop'); // nothing left to release
});

test('the last unit cannot be sold twice: concurrent reserves', async () => {
  await r.set('stock:last', 1);
  const outcomes = await Promise.all(
    Array.from({ length: 20 }, (_, i) => r.reserve('last', `race-${i}`, 1, Date.now()))
  );
  assert.equal(outcomes.filter((o) => o === 'reserved').length, 1);
  assert.equal(outcomes.filter((o) => o === 'insufficient').length, 19);
  assert.equal(await r.get('stock:last'), '0');
});

test('rate limiter allows up to the limit then blocks', async () => {
  const now = Date.now();
  const results = [];
  for (let i = 0; i < 7; i++) results.push(await r.ratelimit('ip1', now + i, 10000, 5));
  assert.deepEqual(results, [1, 1, 1, 1, 1, 0, 0]);
});
