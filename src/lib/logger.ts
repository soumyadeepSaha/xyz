import pino from 'pino';
import { Writable } from 'node:stream';
import { config } from './config.js';
import { ctx } from './context.js';
import { getRedis } from './redis.js';

/**
 * Structured JSON logs. Every line carries `service` and, when inside a request/event
 * context, `correlation_id` + `user_id`. Lines are also shipped (warn+ always, info sampled)
 * to the Redis stream `ops:logs`, which the AI ops copilot queries.
 */
export const OPS_LOG_STREAM = 'ops:logs';

let buffer: string[] = [];
let flushTimer: NodeJS.Timeout | undefined;

function shipLine(line: string) {
  buffer.push(line);
  if (buffer.length >= 500) flush();
  else if (!flushTimer) flushTimer = setTimeout(flush, 500);
}

function flush() {
  if (flushTimer) clearTimeout(flushTimer);
  flushTimer = undefined;
  if (!buffer.length) return;
  const lines = buffer;
  buffer = [];
  try {
    const r = getRedis('ops-log-sink');
    const p = r.pipeline();
    for (const l of lines) p.xadd(OPS_LOG_STREAM, 'MAXLEN', '~', '300000', '*', 'l', l);
    p.exec().catch(() => undefined);
  } catch {
    /* log shipping is best effort */
  }
}

const opsSink = new Writable({
  write(chunk, _enc, cb) {
    const s = chunk.toString();
    for (const line of s.split('\n')) {
      if (!line) continue;
      const m = /"level":(\d+)/.exec(line);
      const level = m ? Number(m[1]) : 30;
      const isHttpError = /"status":(4\d\d|5\d\d)/.test(line);
      if (level >= 40 || isHttpError || /"ship":true/.test(line) || Math.random() < config.ops.logSampleRate) shipLine(line);
    }
    cb();
  },
});

const shipEnabled = process.env.OPS_LOG_SHIP !== 'false';

const root = pino(
  {
    level: config.logLevel,
    base: undefined,
    timestamp: pino.stdTimeFunctions.isoTime,
    messageKey: 'msg',
    formatters: { level: (_label, n) => ({ level: n, lvl: pino.levels.labels[n] }) },
    mixin() {
      const c = ctx();
      return c ? { correlation_id: c.correlationId, user_id: c.userId } : {};
    },
  },
  shipEnabled ? pino.multistream([{ stream: process.stdout }, { stream: opsSink }]) : process.stdout,
);

export const createLogger = (service: string) => root.child({ service });
export type Logger = ReturnType<typeof createLogger>;
export const flushLogs = flush;
