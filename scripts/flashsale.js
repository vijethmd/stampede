// The flash sale: N concurrent buyers, S units of stock, one product.
// Afterwards, audit the books: confirmed orders must exactly equal units
// sold, stock must never go negative, and every buyer must get a verdict.
//
//   node scripts/flashsale.js --buyers 3000 --stock 300 --concurrency 400
import { arg, sleep, pool, percentiles } from './lib/stack.js';

const GATEWAY = arg('gateway', 'http://localhost:4700');
const BUYERS = +arg('buyers', 3000);
const STOCK = +arg('stock', 300);
const CONCURRENCY = +arg('concurrency', 400);
const PRODUCT = arg('product', 'flash-1');

const j = (r) => r.json();
const post = (path, body) =>
  fetch(GATEWAY + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

console.log(`flash sale: ${BUYERS} buyers, ${STOCK} units of ${PRODUCT}, concurrency ${CONCURRENCY}`);

// reset the books
await post('/api/orders/admin/truncate', {});
const invBefore = await fetch(`${GATEWAY}/api/inventory/metrics`).then(j);
await fetch(`${GATEWAY}/api/inventory/stock/${PRODUCT}`, {
  method: 'PUT',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ stock: STOCK }),
});

// fire the stampede
const latencies = [];
let placeErrors = 0;
const t0 = Date.now();
await pool(
  CONCURRENCY,
  Array.from({ length: BUYERS }, (_, i) => async () => {
    const start = Date.now();
    try {
      const res = await post('/api/orders/orders', {
        productId: PRODUCT,
        qty: 1,
        userId: `buyer_${i}`,
      });
      if (res.status !== 201) placeErrors++;
    } catch {
      placeErrors++;
    }
    latencies.push(Date.now() - start);
  })
);
const placeElapsed = Date.now() - t0;
const placed = BUYERS - placeErrors;
console.log(
  `placed ${placed}/${BUYERS} orders in ${(placeElapsed / 1000).toFixed(2)}s ` +
    `(${Math.round((placed / placeElapsed) * 1000)} orders/s)`
);

// wait for the saga to settle every order
let stats;
for (let i = 0; i < 600; i++) {
  stats = await fetch(`${GATEWAY}/api/orders/orders/stats`).then(j);
  if (stats.total >= placed && stats.pending === 0) break;
  if (i % 8 === 0) process.stdout.write(`  ...settling: ${stats.total - stats.pending}/${stats.total} settled\r`);
  await sleep(500);
}

const [stockRes, inv] = await Promise.all([
  fetch(`${GATEWAY}/api/inventory/stock/${PRODUCT}`).then(j),
  fetch(`${GATEWAY}/api/inventory/metrics`).then(j),
]);
const lat = percentiles(latencies);

console.log('\n== flash sale results ==');
console.log(`buyers            ${BUYERS} (placement errors: ${placeErrors})`);
console.log(`stock offered     ${STOCK}`);
console.log(`confirmed         ${stats.confirmed}`);
console.log(`out of stock      ${stats.failed_out_of_stock}`);
console.log(`payment declined  ${stats.failed_payment} (stock released back: ${inv.released - invBefore.released})`);
console.log(`revenue           Rs.${(+stats.revenue).toLocaleString('en-IN')}`);
console.log(`final stock       ${stockRes.stock}`);
console.log(`placement latency p50=${lat.p50}ms p95=${lat.p95}ms p99=${lat.p99}ms`);
console.log(`saga end-to-end   p50=${Math.round(stats.saga_p50_ms)}ms p99=${Math.round(stats.saga_p99_ms)}ms`);

// ---- the audit ----
const checks = [
  ['every buyer got a verdict', stats.pending === 0 && stats.total === placed],
  ['no oversell: confirmed <= stock', stats.confirmed <= STOCK],
  ['stock never negative', stockRes.stock >= 0],
  ['books balance: final = offered - confirmed', stockRes.stock === STOCK - stats.confirmed],
  [
    'conservation: confirmed + out_of_stock + declined = placed',
    stats.confirmed + stats.failed_out_of_stock + stats.failed_payment === placed,
  ],
];
let ok = true;
console.log('\n== audit ==');
for (const [name, passed] of checks) {
  console.log(`${passed ? 'PASS' : 'FAIL'}  ${name}`);
  if (!passed) ok = false;
}
console.log(ok ? '\nNO OVERSELL, BOOKS BALANCE' : '\nAUDIT FAILED');
process.exit(ok ? 0 : 1);
