import { Redis } from 'ioredis';
import { config } from './config.js';

const clients = new Map<string, Redis>();

/** Named Redis connections (blocking stream reads need their own connection). */
export function getRedis(name = 'default'): Redis {
  let c = clients.get(name);
  if (!c) {
    c = new Redis(config.redisUrl, { maxRetriesPerRequest: 2, enableAutoPipelining: true, lazyConnect: false });
    c.on('error', () => undefined);
    clients.set(name, c);
  }
  return c;
}

export async function closeRedis() {
  await Promise.all([...clients.values()].map((c) => c.quit().catch(() => c.disconnect())));
  clients.clear();
}
