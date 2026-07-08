const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

// Tiny in-process LRU with TTL: the L1 tier in front of Redis. Absorbs
// hot-key traffic (one product taking most reads) without a network hop.
export class L1Cache {
  constructor({ max = 500, ttlMs = 2000 } = {}) {
    this.max = max;
    this.ttlMs = ttlMs;
    this.map = new Map();
  }
  get(key) {
    const hit = this.map.get(key);
    if (!hit) return undefined;
    if (Date.now() > hit.exp) {
      this.map.delete(key);
      return undefined;
    }
    this.map.delete(key); // refresh recency
    this.map.set(key, hit);
    return hit.v;
  }
  set(key, v) {
    if (this.map.size >= this.max) this.map.delete(this.map.keys().next().value);
    this.map.set(key, { v, exp: Date.now() + this.ttlMs });
  }
  del(key) {
    this.map.delete(key);
  }
  clear() {
    this.map.clear();
  }
}

// Two-tier cache-aside with stampede protection and stale-while-revalidate.
//
// Values live in Redis wrapped as {v, exp}: physically cached for
// ttlSec + staleSec, logically fresh until `exp`. Between exp and physical
// expiry, readers are served the stale value instantly while one caller
// refreshes in the background.
//
// On a cold miss, a per-key NX lock elects one loader; everyone else polls
// the cache instead of hitting the database. That turns "5000 concurrent
// misses = 5000 database queries" into "= 1 database query".
export function createCache(redis, { l1 = new L1Cache() } = {}) {
  const m = (field, n = 1) => redis.hincrby('metrics:cache', field, n).catch(() => {});

  async function store(key, v, ttlSec, staleSec) {
    await redis.set(
      `cache:${key}`,
      JSON.stringify({ v, exp: Date.now() + ttlSec * 1000 }),
      'EX',
      ttlSec + staleSec
    );
  }

  async function loadAndStore(key, loader, ttlSec, staleSec) {
    m('db_loads');
    const v = await loader();
    await store(key, v, ttlSec, staleSec);
    l1.set(key, v);
    return v;
  }

  return {
    l1,

    async getOrLoad(key, loader, { ttlSec = 30, staleSec = 30, protect = true } = {}) {
      const l1Hit = l1.get(key);
      if (l1Hit !== undefined) {
        m('l1_hits');
        return l1Hit;
      }

      const raw = await redis.get(`cache:${key}`);
      if (raw) {
        const { v, exp } = JSON.parse(raw);
        l1.set(key, v);
        if (Date.now() < exp) {
          m('l2_hits');
          return v;
        }
        // stale: serve immediately, refresh in the background (single flight)
        m('stale_served');
        redis
          .set(`lock:cache:${key}`, '1', 'PX', 5000, 'NX')
          .then((lock) => (lock ? loadAndStore(key, loader, ttlSec, staleSec) : null))
          .catch(() => {});
        return v;
      }

      m('misses');
      if (!protect) return loadAndStore(key, loader, ttlSec, staleSec);

      const lock = await redis.set(`lock:cache:${key}`, '1', 'PX', 5000, 'NX');
      if (lock) {
        try {
          return await loadAndStore(key, loader, ttlSec, staleSec);
        } finally {
          redis.del(`lock:cache:${key}`).catch(() => {});
        }
      }

      // someone else is loading: wait for their result instead of stampeding
      m('stampede_waits');
      for (let i = 0; i < 50; i++) {
        await sleep(100);
        const filled = await redis.get(`cache:${key}`);
        if (filled) {
          const { v } = JSON.parse(filled);
          l1.set(key, v);
          return v;
        }
      }
      return loadAndStore(key, loader, ttlSec, staleSec); // loader died; take over
    },

    async invalidate(key) {
      l1.del(key);
      await redis.del(`cache:${key}`);
      m('invalidations');
    },

    async metrics() {
      const h = await redis.hgetall('metrics:cache');
      const out = {};
      for (const k of [
        'l1_hits',
        'l2_hits',
        'misses',
        'stale_served',
        'stampede_waits',
        'db_loads',
        'invalidations',
      ]) {
        out[k] = +(h[k] || 0);
      }
      const reads = out.l1_hits + out.l2_hits + out.stale_served + out.misses;
      out.hit_ratio = reads ? +(((out.l1_hits + out.l2_hits + out.stale_served) / reads).toFixed(4)) : 0;
      return out;
    },

    async resetMetrics() {
      await redis.del('metrics:cache');
    },
  };
}
