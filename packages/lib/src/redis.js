import Redis from 'ioredis';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const luaDir = join(dirname(fileURLToPath(import.meta.url)), 'lua');
const SCRIPTS = ['reserve', 'release', 'finalize', 'ratelimit'];

export function createRedis(url = process.env.REDIS_URL || 'redis://127.0.0.1:6379') {
  const r = new Redis(url, { maxRetriesPerRequest: null });
  for (const name of SCRIPTS) {
    r.defineCommand(name, {
      numberOfKeys: 0,
      lua: readFileSync(join(luaDir, `${name}.lua`), 'utf8'),
    });
  }
  return r;
}
