// The cache stampede benchmark: invalidate one hot product, then hit it
// with C concurrent readers. With protection ON, exactly one database load
// should happen; with protection OFF, hundreds hammer Postgres at once.
//
//   node scripts/stampede.js --concurrency 1000
import { arg, pool } from './lib/stack.js';

const GATEWAY = arg('gateway', 'http://localhost:4700');
const C = +arg('concurrency', 1000);
const PRODUCT = arg('product', 'flash-1');
const SLOW_MS = +arg('slowms', 150); // simulated cost of the database query

const j = (r) => r.json();

async function run(label, nostampede) {
  // flush the key and reset counters so each run measures cleanly
  await fetch(`${GATEWAY}/api/catalog/cache/flush`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ productId: PRODUCT }),
  });
  await fetch(`${GATEWAY}/api/catalog/metrics/cache/reset`, { method: 'POST' });

  const t0 = Date.now();
  await pool(
    C,
    Array.from({ length: C }, () => () =>
      fetch(`${GATEWAY}/api/catalog/products/${PRODUCT}?slowms=${SLOW_MS}${nostampede ? '&nostampede=1' : ''}`).then(j)
    )
  );
  const elapsed = Date.now() - t0;
  const m = await fetch(`${GATEWAY}/api/catalog/metrics/cache`).then(j);
  console.log(
    `${label}: ${C} concurrent readers -> ${m.db_loads} database loads ` +
      `(${m.stampede_waits} waited for the elected loader) in ${elapsed}ms`
  );
  return m.db_loads;
}

console.log(`cache stampede benchmark: ${C} concurrent cold reads of ${PRODUCT}\n`);
const unprotected = await run('protection OFF', true);
const protectedLoads = await run('protection ON ', false);

console.log(
  `\nresult: ${unprotected} DB queries -> ${protectedLoads} ` +
    `(${Math.round(unprotected / Math.max(protectedLoads, 1))}x reduction)`
);
process.exit(protectedLoads <= 3 ? 0 : 1);
