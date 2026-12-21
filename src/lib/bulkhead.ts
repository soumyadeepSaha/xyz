import { tooMany } from './errors.js';

/**
 * Keyed bulkhead (per hot SKU). Caps concurrent DB work on one row so a single flash product
 * cannot exhaust the connection pool, and bounds the queue so excess load is shed fast with
 * 429 + Retry-After instead of piling up latency (backpressure).
 */
export class KeyedBulkhead {
  private state = new Map<string, { active: number; queue: Array<() => void> }>();
  constructor(private concurrency: number, private maxQueue: number, private maxWaitMs = 2000) {}

  async run<T>(key: string, fn: () => Promise<T>): Promise<T> {
    let s = this.state.get(key);
    if (!s) this.state.set(key, (s = { active: 0, queue: [] }));
    if (s.active >= this.concurrency) {
      if (s.queue.length >= this.maxQueue) throw tooMany(1, 'backpressure', { key, queued: s.queue.length });
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(() => {
          const i = s!.queue.indexOf(go);
          if (i >= 0) s!.queue.splice(i, 1);
          reject(tooMany(1, 'backpressure_timeout', { key }));
        }, this.maxWaitMs);
        const go = () => {
          clearTimeout(t);
          resolve();
        };
        s!.queue.push(go);
      });
    }
    s.active++;
    try {
      return await fn();
    } finally {
      s.active--;
      const next = s.queue.shift();
      if (next) next();
      else if (s.active === 0) this.state.delete(key);
    }
  }

  stats() {
    let active = 0, queued = 0;
    for (const s of this.state.values()) { active += s.active; queued += s.queue.length; }
    return { active, queued, keys: this.state.size };
  }
}
