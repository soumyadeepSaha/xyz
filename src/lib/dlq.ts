import { getRedis } from './redis.js';
import { dlqName } from './events.js';
import { config } from './config.js';

export interface DlqEntry {
  dlq_id: string;
  stream: string;
  msg_id: string;
  error: string;
  failed_at: string;
  event: any;
}

const toObj = (fields: string[]) => {
  const o: Record<string, string> = {};
  for (let i = 0; i < fields.length; i += 2) o[fields[i]] = fields[i + 1];
  return o;
};

export async function listDlq(group: string, count = 100): Promise<DlqEntry[]> {
  const r = getRedis('dlq');
  const rows = (await r.xrange(dlqName(group), '-', '+', 'COUNT', count)) as [string, string[]][];
  return rows.map(([id, f]) => {
    const o = toObj(f);
    let event: any = o.e;
    try { event = JSON.parse(o.e); } catch { /* keep raw */ }
    return { dlq_id: id, stream: o.stream, msg_id: o.msg_id, error: o.error, failed_at: o.failed_at, event };
  });
}

/**
 * Replays dead-lettered events by re-appending them to their original partition stream
 * (same partition => ordering relative to later events is restored by the version guards).
 * Other consumer groups on that stream will see the event again; their idempotency makes that a no-op.
 */
export async function replayDlq(group: string, ids?: string[]): Promise<{ replayed: number }> {
  const r = getRedis('dlq');
  const entries = await listDlq(group, 10_000);
  let replayed = 0;
  for (const e of entries) {
    if (ids && !ids.includes(e.dlq_id)) continue;
    const raw = typeof e.event === 'string' ? e.event : JSON.stringify(e.event);
    await r.xadd(e.stream, 'MAXLEN', '~', String(config.events.streamMaxLen), '*', 'e', raw);
    await r.xdel(dlqName(group), e.dlq_id);
    replayed++;
  }
  return { replayed };
}

export async function dlqDepth(groups: string[]) {
  const r = getRedis('dlq');
  const out: Record<string, number> = {};
  for (const g of groups) out[g] = await r.xlen(dlqName(g)).catch(() => 0);
  return out;
}
