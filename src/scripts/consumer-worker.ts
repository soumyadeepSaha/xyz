/**
 * Standalone consumer process used by the chaos test. Records every applied event in Redis so the
 * orchestrator can prove nothing was lost when this process is SIGKILLed mid-flow.
 *   GROUP=<consumer group> RUN=<run id> SLOW_MS=<per-event delay> tsx src/scripts/consumer-worker.ts
 */
import { startConsumer } from '../lib/events.js';
import { createLogger } from '../lib/logger.js';
import { Metrics } from '../lib/metrics.js';
import { getRedis } from '../lib/redis.js';

const group = process.env.GROUP!;
const run = process.env.RUN!;
const slow = Number(process.env.SLOW_MS ?? 0);
const log = createLogger(`chaos-worker-${process.pid}`);
const r = getRedis('worker');

startConsumer({
  group,
  topic: 'inventory',
  log,
  metrics: new Metrics('chaos-worker'),
  handler: async (ev) => {
    if (!String(ev.partition_key).startsWith(`chaos-${run}:`)) return;
    if (slow) await new Promise((res) => setTimeout(res, slow));
    const p = r.pipeline();
    p.sadd(`chaos:${run}:applied`, ev.event_id);
    p.incr(`chaos:${run}:deliveries`);
    p.hincrby(`chaos:${run}:by_pid`, String(process.pid), 1);
    await p.exec();
  },
});
log.info({ group, run, pid: process.pid }, 'chaos consumer worker started');
