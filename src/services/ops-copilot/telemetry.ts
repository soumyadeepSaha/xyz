import pg from 'pg';
import type { Redis } from 'ioredis';
import { request } from 'undici';
import { config } from '../../lib/config.js';
import { OPS_LOG_STREAM } from '../../lib/logger.js';
import { allStreams, dlqName } from '../../lib/events.js';

/* ------------------------------------------------------------------ prometheus scraping */

type Sample = { name: string; labels: Record<string, string>; value: number };

export function parseProm(text: string): Sample[] {
  const out: Sample[] = [];
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue;
    const m = /^([a-zA-Z_:][\w:]*)(\{([^}]*)\})?\s+([^\s]+)/.exec(line);
    if (!m) continue;
    const labels: Record<string, string> = {};
    if (m[3]) for (const kv of m[3].matchAll(/(\w+)="((?:[^"\\]|\\.)*)"/g)) labels[kv[1]] = kv[2];
    const v = Number(m[4]);
    if (Number.isFinite(v)) out.push({ name: m[1], labels, value: v });
  }
  return out;
}

export const SERVICES: Record<string, string> = {
  gateway: `http://127.0.0.1:${config.ports.gateway}`,
  inventory: config.urls.inventory,
  checkout: config.urls.checkout,
  catalog: config.urls.catalog,
  'payment-mock': config.urls.payment,
  notification: process.env.NOTIFICATION_URL ?? `http://127.0.0.1:${config.ports.notification}`,
};

const key = (s: Sample, drop: string[] = []) => s.name + JSON.stringify(Object.entries(s.labels).filter(([k]) => !drop.includes(k) && k !== 'service').sort());

/**
 * Scrapes every service's /metrics, converts counters into per-second rates and histograms into p95,
 * and stores compact derived series in ops.metric_points (what the copilot and dashboard query).
 */
export class Scraper {
  private prev = new Map<string, { at: number; samples: Map<string, Sample> }>();
  constructor(private pool: pg.Pool) {}

  async scrapeOnce(): Promise<number> {
    const ts = new Date();
    const rows: [Date, string, string, string, number][] = [];
    await Promise.all(Object.entries(SERVICES).map(async ([svc, base]) => {
      let text: string;
      try {
        const res = await request(`${base}/metrics`, { headersTimeout: 2000, bodyTimeout: 2000 });
        text = await res.body.text();
        rows.push([ts, svc, 'up', '', 1]);
      } catch {
        rows.push([ts, svc, 'up', '', 0]);
        return;
      }
      const now = Date.now();
      const samples = new Map(parseProm(text).map((s) => [key(s), s]));
      const prev = this.prev.get(svc);
      this.prev.set(svc, { at: now, samples });
      if (!prev) return;
      const dt = (now - prev.at) / 1000;
      const delta = (s: Sample) => Math.max(0, s.value - (prev.samples.get(key(s))?.value ?? 0));

      let req = 0, e5 = 0, e4 = 0, r429 = 0;
      const routeErr = new Map<string, number>();
      const buckets = new Map<number, number>();
      for (const s of samples.values()) {
        if (s.name === 'http_requests_total') {
          const d = delta(s);
          req += d;
          const st = Number(s.labels.status);
          if (st >= 500) e5 += d;
          else if (st === 429) r429 += d;
          else if (st >= 400) e4 += d;
          if ((st >= 500 || st === 429) && d > 0) routeErr.set(`${s.labels.method} ${s.labels.route} ${st}`, (routeErr.get(`${s.labels.method} ${s.labels.route} ${st}`) ?? 0) + d);
        } else if (s.name === 'http_request_duration_seconds_bucket') {
          const le = s.labels.le === '+Inf' ? Infinity : Number(s.labels.le);
          buckets.set(le, (buckets.get(le) ?? 0) + delta(s));
        } else if (s.name.endsWith('_total') && !s.name.startsWith('process_') && !s.name.startsWith('nodejs_')) {
          const d = delta(s);
          if (d > 0) rows.push([ts, svc, s.name, labelStr(s.labels), d / dt]);
        } else if (['outbox_backlog', 'gateway_inflight', 'inventory_bulkhead_queued', 'consumer_partitions_owned', 'catalog_projection_version_lag'].includes(s.name)) {
          rows.push([ts, svc, s.name, labelStr(s.labels), s.value]);
        } else if (s.name === 'nodejs_eventloop_lag_p99_seconds') {
          rows.push([ts, svc, 'eventloop_lag_p99_ms', '', s.value * 1000]);
        }
      }
      rows.push([ts, svc, 'req_rate', '', req / dt], [ts, svc, 'err5xx_rate', '', e5 / dt], [ts, svc, 'err4xx_rate', '', e4 / dt], [ts, svc, 'shed429_rate', '', r429 / dt]);
      for (const [k, v] of routeErr) rows.push([ts, svc, 'route_error_rate', k, v / dt]);
      const p95 = quantile(buckets, 0.95);
      if (p95 !== undefined) rows.push([ts, svc, 'p95_ms', '', p95 * 1000]);
      const p50 = quantile(buckets, 0.5);
      if (p50 !== undefined) rows.push([ts, svc, 'p50_ms', '', p50 * 1000]);
    }));
    if (rows.length) {
      const vals: unknown[] = [];
      const ph = rows.map((r, i) => {
        vals.push(...r);
        return `($${i * 5 + 1},$${i * 5 + 2},$${i * 5 + 3},$${i * 5 + 4},$${i * 5 + 5})`;
      });
      await this.pool.query(`INSERT INTO ops.metric_points (ts, service, metric, labels, value) VALUES ${ph.join(',')}`, vals);
    }
    return rows.length;
  }

  async prune() {
    await this.pool.query(`DELETE FROM ops.metric_points WHERE ts < now() - interval '24 hours'`);
  }
}

const labelStr = (l: Record<string, string>) => Object.entries(l).filter(([k]) => k !== 'service').map(([k, v]) => `${k}=${v}`).sort().join(',');

function quantile(buckets: Map<number, number>, q: number): number | undefined {
  const sorted = [...buckets.entries()].sort((a, b) => a[0] - b[0]);
  const total = sorted.length ? sorted[sorted.length - 1][1] : 0;
  if (!total) return undefined;
  const target = total * q;
  let prevLe = 0, prevCount = 0;
  for (const [le, count] of sorted) {
    if (count >= target) {
      if (!Number.isFinite(le)) return prevLe;
      const frac = count === prevCount ? 0 : (target - prevCount) / (count - prevCount);
      return prevLe + (le - prevLe) * frac;
    }
    prevLe = le;
    prevCount = count;
  }
  return prevLe;
}

/* ------------------------------------------------------------------ queries */

export interface Window { from: Date; to: Date }

export async function metricSeries(pool: pg.Pool, w: Window, metric: string, service?: string, bucketSec = 10) {
  const { rows } = await pool.query(
    `SELECT to_timestamp(floor(extract(epoch FROM ts) / $4) * $4) AS t, service, labels, avg(value) AS v
       FROM ops.metric_points
      WHERE metric = $1 AND ts >= $2 AND ts < $3 AND ($5::text IS NULL OR service = $5)
      GROUP BY 1, 2, 3 ORDER BY 1`,
    [metric, w.from, w.to, bucketSec, service ?? null],
  );
  return rows.map((r) => ({ t: r.t, service: r.service, labels: r.labels, v: Number(Number(r.v).toFixed(3)) }));
}

/** Per (service, metric, labels): average + peak in window, vs average in a baseline window. */
export async function compare(pool: pg.Pool, w: Window, baseline: Window) {
  const { rows } = await pool.query(
    `WITH win AS (
       SELECT service, metric, labels, avg(value) AS avg_v, max(value) AS max_v FROM ops.metric_points
        WHERE ts >= $1 AND ts < $2 GROUP BY 1, 2, 3
     ), base AS (
       SELECT service, metric, labels, avg(value) AS avg_v FROM ops.metric_points
        WHERE ts >= $3 AND ts < $4 GROUP BY 1, 2, 3
     )
     SELECT win.service, win.metric, win.labels, win.avg_v, win.max_v, COALESCE(base.avg_v, 0) AS base_v
       FROM win LEFT JOIN base USING (service, metric, labels)`,
    [w.from, w.to, baseline.from, baseline.to],
  );
  return rows.map((r) => ({ service: r.service, metric: r.metric, labels: r.labels, avg: Number(r.avg_v), peak: Number(r.max_v), baseline: Number(r.base_v) }));
}

export interface LogLine {
  ts: string;
  level: number;
  lvl?: string;
  service: string;
  msg: string;
  correlation_id?: string;
  [k: string]: unknown;
}

export async function logsInWindow(r: Redis, w: Window, max = 50_000): Promise<LogLine[]> {
  const rows = (await r.xrange(OPS_LOG_STREAM, String(w.from.getTime()), String(w.to.getTime()), 'COUNT', max)) as [string, string[]][];
  const out: LogLine[] = [];
  for (const [, f] of rows) {
    try {
      const l = JSON.parse(f[1]);
      l.ts = l.ts ?? l.time;
      out.push(l);
    } catch {
      /* skip */
    }
  }
  return out;
}

const normalize = (s: string) => s.replace(/[0-9a-f]{8}-[0-9a-f-]{27}/gi, '<uuid>').replace(/pay_\w+/g, '<pay>').replace(/\d+/g, '<n>').slice(0, 160);

/** Operational change events ("what changed?"): config flips, fault injection, deploys, reseeds. */
export const CHANGE_EVENTS = new Set(['chaos_injected', 'payment_knobs_changed', 'deploy', 'config_changed', 'relay_leader_acquired', 'read_model_rebuilt']);

export function changeEvents(lines: LogLine[]) {
  return lines.filter((l) => CHANGE_EVENTS.has(String(l.event))).map((l) => ({ ts: l.ts, service: l.service, event: String(l.event), msg: l.msg, detail: Object.fromEntries(Object.entries(l).filter(([k]) => !['ts', 'time', 'level', 'lvl', 'service', 'msg', 'event', 'ship', 'correlation_id'].includes(k))) }));
}

/** Groups warn/error logs into signatures: what failed, where, how often, first/last seen, sample correlation ids. */
export function errorSignatures(lines: LogLine[]) {
  const groups = new Map<string, { service: string; signature: string; level: string; count: number; first: string; last: string; samples: string[]; minuteCounts: Record<string, number> }>();
  for (const l of lines) {
    const isHttpErr = l.kind === 'http' && (Number(l.status) >= 500 || Number(l.status) === 429);
    if (l.level < 40 && !isHttpErr) continue;
    if (l.service === 'ops-copilot' || CHANGE_EVENTS.has(String(l.event))) continue; // ignore self-noise; changes are reported separately
    const errText = typeof l.err === 'object' && l.err ? String((l.err as any).message ?? '') : String(l.err ?? l.reason ?? l.msg ?? '');
    const what = l.kind === 'http' ? `HTTP ${l.status} ${l.method} ${l.route}` : `${l.event ?? 'log'}: ${normalize(errText)}${l.target ? ` (target=${l.target}${l.op ? ` op=${l.op}` : ''}${l.reason && l.err ? ` ${l.reason}` : ''})` : ''}`;
    const k = `${l.service}|${what}`;
    let g = groups.get(k);
    if (!g) groups.set(k, (g = { service: l.service, signature: what, level: l.lvl ?? String(l.level), count: 0, first: l.ts, last: l.ts, samples: [], minuteCounts: {} }));
    g.count++;
    if (l.ts < g.first) g.first = l.ts;
    if (l.ts > g.last) g.last = l.ts;
    if (l.correlation_id && g.samples.length < 3 && !g.samples.includes(l.correlation_id)) g.samples.push(l.correlation_id);
    const minute = l.ts.slice(0, 16);
    g.minuteCounts[minute] = (g.minuteCounts[minute] ?? 0) + 1;
  }
  return [...groups.values()].sort((a, b) => b.count - a.count);
}

export async function trace(r: Redis, correlationId: string, around?: Window) {
  const w = around ?? { from: new Date(Date.now() - 6 * 3600_000), to: new Date() };
  const lines = await logsInWindow(r, w, 300_000);
  return lines.filter((l) => l.correlation_id === correlationId).sort((a, b) => a.ts.localeCompare(b.ts));
}

export async function pipelineStatus(r: Redis) {
  const groups: Record<string, { pending: number; lag: number }> = {};
  for (const topic of ['inventory', 'orders'] as const) {
    for (const s of allStreams(topic)) {
      try {
        const info = (await r.xinfo('GROUPS', s)) as any[];
        for (const g of info) {
          const o: Record<string, any> = {};
          for (let i = 0; i < g.length; i += 2) o[g[i]] = g[i + 1];
          const name = `${topic}/${o.name}`;
          groups[name] ??= { pending: 0, lag: 0 };
          groups[name].pending += Number(o.pending ?? 0);
          groups[name].lag += Number(o.lag ?? 0);
        }
      } catch {
        /* stream not created yet */
      }
    }
  }
  const dlq: Record<string, number> = {};
  for (const g of ['catalog', 'notification']) dlq[g] = await r.xlen(dlqName(g)).catch(() => 0);
  return { consumer_groups: groups, dlq };
}
