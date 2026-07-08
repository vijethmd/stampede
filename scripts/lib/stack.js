import { spawn } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..', '..');

export const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

export function arg(name, fallback) {
  const idx = process.argv.indexOf(`--${name}`);
  if (idx === -1) return fallback;
  const val = process.argv[idx + 1];
  return val && !val.startsWith('--') ? val : true;
}

export const SERVICES = {
  catalog: 4711,
  inventory: 4712,
  payments: 4713,
  orders: 4714,
  notifications: 4715,
  analytics: 4716,
  gateway: 4700,
};

export function spawnService(name, env = {}, { quiet = true } = {}) {
  return spawn(process.execPath, [join(root, 'services', name, 'src', 'index.js')], {
    env: { ...process.env, ...env },
    stdio: quiet ? 'ignore' : 'inherit',
  });
}

export async function waitForHealth(urls, timeoutMs = 60000) {
  const t0 = Date.now();
  const pending = new Set(urls);
  while (pending.size) {
    for (const url of [...pending]) {
      try {
        const res = await fetch(`${url}/health`, { signal: AbortSignal.timeout(1500) });
        if (res.ok) pending.delete(url);
      } catch {
        /* not up yet */
      }
    }
    if (Date.now() - t0 > timeoutMs) throw new Error(`services not healthy: ${[...pending].join(', ')}`);
    if (pending.size) await sleep(500);
  }
}

export async function startStack(env = {}, opts = {}) {
  const procs = {};
  for (const name of Object.keys(SERVICES)) {
    procs[name] = spawnService(name, env, opts);
  }
  await waitForHealth(Object.entries(SERVICES).map(([n, p]) => `http://localhost:${p}`));
  return {
    procs,
    stop() {
      for (const p of Object.values(procs)) p.kill('SIGKILL');
    },
  };
}

// concurrency-limited task runner for load generation
export async function pool(n, tasks) {
  const results = [];
  let i = 0;
  const workers = Array.from({ length: n }, async () => {
    while (i < tasks.length) {
      const idx = i++;
      results[idx] = await tasks[idx]();
    }
  });
  await Promise.all(workers);
  return results;
}

export function percentiles(arr) {
  if (!arr.length) return { p50: 0, p95: 0, p99: 0 };
  const s = [...arr].sort((a, b) => a - b);
  const at = (p) => s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))];
  return { p50: at(50), p95: at(95), p99: at(99) };
}
