import os from 'node:os';
import pg from 'pg';
import { Redis } from 'ioredis';
import { config } from './config.js';
import { getRedis } from './redis.js';
import { newId, withContext, correlationId } from './context.js';
import type { Logger } from './logger.js';
import type { Metrics } from './metrics.js';
import type { Tx } from './db.js';

/* ------------------------------------------------------------------ envelope */

export interface EventEnvelope<P = any> {
  event_id: string;
  type: string;
  schema_version: number;
  occurred_at: string;
  producer: string;
  aggregate_type: string;
  aggregate_id: string;
  partition_key: string;
  /** Monotonic per aggregate (stock row version / order version). Consumers drop anything <= what they applied. */
  sequence: number;
  correlation_id?: string;
  payload: P;
}

export type Topic = 'inventory' | 'orders';

export function partitionOf(key: string, n = config.events.partitions): number {
  // FNV-1a 32-bit: stable across languages/processes, so a product always maps to the same partition.
  let h = 0x811c9dc5;
  for (let i = 0; i < key.length; i++) {
    h ^= key.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return (h >>> 0) % n;
}

export const streamName = (topic: Topic, p: number) => `stream:${topic}:p${p}`;
export const allStreams = (topic: Topic) => Array.from({ length: config.events.partitions }, (_, p) => streamName(topic, p));
export const dlqName = (group: string) => `dlq:${group}`;

export function makeEvent<P>(e: Omit<EventEnvelope<P>, 'event_id' | 'occurred_at' | 'schema_version' | 'correlation_id'> & { correlation_id?: string }): EventEnvelope<P> {
  return { event_id: newId(), occurred_at: new Date().toISOString(), schema_version: 1, correlation_id: e.correlation_id ?? correlationId(), ...e };
}

/* ------------------------------------------------------------------ outbox */

/** Append an event to the service's outbox *inside the caller's transaction* (no dual writes). */
export async function appendOutbox(c: Tx, schema: string, topic: Topic, ev: EventEnvelope) {
  await c.query(`INSERT INTO ${schema}.outbox (event_id, topic, partition_key, envelope) VALUES ($1,$2,$3,$4)`, [ev.event_id, topic, ev.partition_key, ev]);
}

const LEASE_RENEW = `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end`;
const LEASE_RELEASE = `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end`;

async function acquireOrRenew(r: Redis, key: string, owner: string, ms: number): Promise<boolean> {
  const renewed = (await r.eval(LEASE_RENEW, 1, key, owner, String(ms))) as number;
  if (renewed === 1) return true;
  return (await r.set(key, owner, 'PX', ms, 'NX')) === 'OK';
}

/**
 * Outbox relay: a single leader (Redis lease) drains `<schema>.outbox` in id order and
 * XADDs to the partitioned stream. Rows are marked published only after the XADD succeeded,
 * so a crash between the two causes a duplicate (consumers dedupe), never a loss.
 * Published rows are retained as the durable event log used for replay.
 */
export function startOutboxRelay(o: { pool: pg.Pool; schema: string; log: Logger; metrics: Metrics; batch?: number }) {
  const r = getRedis(`relay-${o.schema}`);
  const owner = `${os.hostname()}-${process.pid}-${newId().slice(0, 8)}`;
  const leaseKey = `lease:outbox:${o.schema}`;
  const published = o.metrics.counter('outbox_published_total', 'Events relayed from outbox to broker', ['topic']);
  const lag = o.metrics.gauge('outbox_backlog', 'Unpublished outbox rows');
  const relayLag = o.metrics.histogram('outbox_relay_delay_seconds', 'Commit-to-publish delay', [], [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10]);
  let running = true;
  let leader = false;
  let wake: (() => void) | undefined;

  // LISTEN/NOTIFY so the relay wakes on commit instead of polling at high frequency.
  let listener: pg.PoolClient | undefined;
  o.pool
    .connect()
    .then(async (c) => {
      listener = c;
      c.on('notification', () => wake?.());
      await c.query(`LISTEN ${o.schema}_outbox`);
    })
    .catch((e) => o.log.warn({ err: e.message }, 'outbox LISTEN failed; falling back to polling'));

  const leaseTimer = setInterval(async () => {
    try {
      const was = leader;
      leader = await acquireOrRenew(r, leaseKey, owner, 3000);
      if (leader && !was) o.log.info({ event: 'relay_leader_acquired', schema: o.schema }, 'outbox relay leadership acquired');
    } catch {
      leader = false;
    }
  }, 1000);
  acquireOrRenew(r, leaseKey, owner, 3000).then((l) => (leader = l)).catch(() => undefined);

  const backlogTimer = setInterval(async () => {
    try {
      const { rows } = await o.pool.query(`SELECT count(*)::int AS n FROM ${o.schema}.outbox WHERE published_at IS NULL`);
      lag.set(rows[0].n);
    } catch {
      /* ignore */
    }
  }, 5000);

  const loop = async () => {
    while (running) {
      let n = 0;
      if (leader) {
        try {
          n = await drainOnce(o.pool, o.schema, r, o.batch ?? 500, (topic, ev) => {
            published.inc({ topic });
            relayLag.observe((Date.now() - Date.parse(ev.occurred_at)) / 1000);
          });
        } catch (e: any) {
          o.log.error({ event: 'outbox_relay_error', err: e.message, schema: o.schema }, 'outbox relay failed; will retry');
          await sleep(500);
        }
      }
      if (n === 0) await new Promise<void>((res) => { wake = res; setTimeout(res, leader ? 200 : 1000); });
    }
  };
  loop();

  return {
    stop: async () => {
      running = false;
      wake?.();
      clearInterval(leaseTimer);
      clearInterval(backlogTimer);
      await r.eval(LEASE_RELEASE, 1, leaseKey, owner).catch(() => undefined);
      listener?.release();
    },
  };
}

export async function drainOnce(pool: pg.Pool, schema: string, r: Redis, batch: number, onPublished?: (topic: string, ev: EventEnvelope) => void): Promise<number> {
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    const { rows } = await c.query(
      `SELECT id, topic, partition_key, envelope FROM ${schema}.outbox WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`,
      [batch],
    );
    if (!rows.length) {
      await c.query('COMMIT');
      return 0;
    }
    const p = r.pipeline();
    for (const row of rows) {
      p.xadd(streamName(row.topic, partitionOf(row.partition_key)), 'MAXLEN', '~', String(config.events.streamMaxLen), '*', 'e', JSON.stringify(row.envelope));
    }
    const res = await p.exec();
    const failed = res?.find(([err]) => err);
    if (failed) throw failed[0];
    await c.query(`UPDATE ${schema}.outbox SET published_at = now() WHERE id = ANY($1::bigint[])`, [rows.map((x) => x.id)]);
    await c.query('COMMIT');
    for (const row of rows) onPublished?.(row.topic, row.envelope);
    return rows.length;
  } catch (e) {
    await c.query('ROLLBACK').catch(() => undefined);
    throw e;
  } finally {
    c.release();
  }
}

/* ------------------------------------------------------------------ consumers */

export interface ConsumerOptions {
  group: string;
  topic: Topic;
  log: Logger;
  metrics: Metrics;
  handler: (ev: EventEnvelope) => Promise<void>;
  /** Test/chaos hook: called after a batch is read but before it is processed/acked. */
  onBatchRead?: (count: number) => Promise<void> | void;
}

/**
 * Partitioned, ordered, at-least-once consumer on Redis Streams.
 *  - Each partition is owned by exactly one consumer instance at a time (Redis lease) => per-product ordering.
 *  - Messages are acked only after the handler (which is idempotent) succeeds.
 *  - On takeover (crash, deploy), the new owner first XAUTOCLAIMs the dead owner's pending messages.
 *  - Poison messages are retried with backoff, then moved to `dlq:<group>` and acked so the partition keeps flowing.
 */
export function startConsumer(o: ConsumerOptions) {
  const consumerId = `${o.group}-${os.hostname()}-${process.pid}-${newId().slice(0, 6)}`;
  const r = getRedis(`consumer-${o.group}-ctl`);
  const blocking = getRedis(`consumer-${o.group}-${consumerId}-block`);
  const streams = allStreams(o.topic);
  const owned = new Set<string>();
  const needsReclaim = new Set<string>();
  const consumed = o.metrics.counter('events_consumed_total', 'Events consumed', ['group', 'type', 'result']);
  const e2e = o.metrics.histogram('event_end_to_end_seconds', 'Event occurred_at -> applied', ['group'], [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30]);
  const ownedGauge = o.metrics.gauge('consumer_partitions_owned', 'Partitions owned by this consumer', ['group']);
  let running = true;

  const ensureGroups = async () => {
    for (const s of streams) {
      try {
        await r.xgroup('CREATE', s, o.group, '0', 'MKSTREAM');
      } catch (e: any) {
        if (!String(e.message).includes('BUSYGROUP')) throw e;
      }
    }
  };

  const leaseKey = (s: string) => `lease:${o.group}:${s}`;
  const refreshLeases = async () => {
    for (const s of streams) {
      try {
        const ok = await acquireOrRenew(r, leaseKey(s), consumerId, config.events.leaseMs);
        if (ok && !owned.has(s)) {
          owned.add(s);
          needsReclaim.add(s);
          o.log.info({ event: 'partition_acquired', group: o.group, stream: s }, 'partition lease acquired');
        } else if (!ok && owned.has(s)) {
          owned.delete(s);
          o.log.warn({ event: 'partition_lost', group: o.group, stream: s }, 'partition lease lost');
        }
      } catch {
        /* redis hiccup: keep current view, lease TTL protects correctness */
      }
    }
    ownedGauge.set({ group: o.group }, owned.size);
  };

  const handle = async (stream: string, id: string, fields: string[]) => {
    const raw = fields[fields.indexOf('e') + 1];
    let ev: EventEnvelope;
    try {
      ev = JSON.parse(raw);
    } catch {
      await toDlq(stream, id, raw, 'unparseable');
      return;
    }
    let lastErr: any;
    for (let attempt = 1; attempt <= config.events.maxDeliveries; attempt++) {
      try {
        await withContext({ correlationId: ev.correlation_id ?? ev.event_id, service: o.group }, () => o.handler(ev));
        await r.xack(stream, o.group, id);
        consumed.inc({ group: o.group, type: ev.type, result: 'ok' });
        e2e.observe({ group: o.group }, (Date.now() - Date.parse(ev.occurred_at)) / 1000);
        return;
      } catch (e: any) {
        lastErr = e;
        consumed.inc({ group: o.group, type: ev.type, result: 'retry' });
        withContext({ correlationId: ev.correlation_id ?? ev.event_id }, () =>
          o.log.warn({ event: 'consumer_retry', group: o.group, type: ev.type, event_id: ev.event_id, attempt, err: e.message }, 'event handler failed, retrying'),
        );
        await sleep(Math.min(2000, 50 * 2 ** attempt));
      }
    }
    await toDlq(stream, id, raw, lastErr?.message ?? 'unknown', ev);
  };

  const toDlq = async (stream: string, id: string, raw: string, error: string, ev?: EventEnvelope) => {
    await r.xadd(dlqName(o.group), '*', 'e', raw, 'stream', stream, 'msg_id', id, 'error', error, 'failed_at', new Date().toISOString());
    await r.xack(stream, o.group, id);
    consumed.inc({ group: o.group, type: ev?.type ?? 'unknown', result: 'dlq' });
    withContext({ correlationId: ev?.correlation_id ?? id }, () =>
      o.log.error({ event: 'consumer_dlq', group: o.group, type: ev?.type, event_id: ev?.event_id, stream, err: error }, 'event moved to dead-letter queue'),
    );
  };

  const reclaim = async (s: string) => {
    let cursor = '0-0';
    do {
      const res = (await r.xautoclaim(s, o.group, consumerId, 0, cursor, 'COUNT', 200)) as [string, [string, string[]][]];
      cursor = res[0];
      const msgs = (res[1] ?? []).filter((m) => m && m[1]);
      if (msgs.length) o.log.info({ event: 'pending_reclaimed', group: o.group, stream: s, count: msgs.length }, 'reclaimed pending messages from previous owner');
      for (const [id, fields] of msgs) await handle(s, id, fields);
    } while (cursor !== '0-0' && running);
  };

  const loop = async () => {
    await ensureGroups();
    await refreshLeases();
    const leaseTimer = setInterval(() => refreshLeases().catch(() => undefined), Math.floor(config.events.leaseMs / 3));
    try {
      while (running) {
        for (const s of [...needsReclaim]) {
          needsReclaim.delete(s);
          if (owned.has(s)) await reclaim(s).catch((e) => o.log.error({ err: e.message }, 'reclaim failed'));
        }
        const list = [...owned];
        if (!list.length) {
          await sleep(500);
          continue;
        }
        let res: [string, [string, string[]][]][] | null = null;
        try {
          res = (await blocking.xreadgroup('GROUP', o.group, consumerId, 'COUNT', 200, 'BLOCK', 500, 'STREAMS', ...list, ...list.map(() => '>'))) as any;
        } catch (e: any) {
          if (String(e.message).includes('NOGROUP')) await ensureGroups();
          else await sleep(200);
          continue;
        }
        if (!res) continue;
        await o.onBatchRead?.(res.reduce((a, [, m]) => a + m.length, 0));
        // Partitions are processed in parallel; messages within a partition strictly in order.
        await Promise.all(res.map(async ([s, msgs]) => {
          for (const [id, fields] of msgs) await handle(s, id, fields);
        }));
      }
    } finally {
      clearInterval(leaseTimer);
    }
  };
  const done = loop().catch((e) => o.log.error({ err: e.message, group: o.group }, 'consumer loop crashed'));

  return {
    id: consumerId,
    stop: async () => {
      running = false;
      await done;
      for (const s of owned) await r.eval(LEASE_RELEASE, 1, leaseKey(s), consumerId).catch(() => undefined);
      blocking.disconnect();
    },
    /** Simulate a crash: stop without releasing leases or acking in-flight messages. */
    kill: () => {
      running = false;
      blocking.disconnect();
    },
  };
}

/** Idempotency guard for consumers; call inside the same transaction as the side effect. */
export async function firstTime(c: Tx, schema: string, consumer: string, eventId: string): Promise<boolean> {
  const { rowCount } = await c.query(`INSERT INTO ${schema}.processed_events (consumer, event_id) VALUES ($1,$2) ON CONFLICT DO NOTHING`, [consumer, eventId]);
  return rowCount === 1;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
