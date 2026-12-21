import { describe, it, expect } from 'vitest';
import { signWebhook, verifyWebhook } from '../src/lib/webhook.js';
import { partitionOf } from '../src/lib/events.js';
import { parseWindow } from '../src/services/ops-copilot/analyzer.js';
import { parseProm } from '../src/services/ops-copilot/telemetry.js';
import { KeyedBulkhead } from '../src/lib/bulkhead.js';

describe('webhook signature', () => {
  const secret = 'whsec_aiopen_r2_test';
  it('round-trips and matches the documented format', () => {
    const body = '{"id":"evt_1"}';
    const h = signWebhook(secret, body, 1700000000);
    expect(h).toMatch(/^t=1700000000,v1=[0-9a-f]{64}$/);
    expect(verifyWebhook(secret, body, h, 300, 1700000100).ok).toBe(true);
  });
  it('rejects tampering, wrong secret, missing parts and stale timestamps', () => {
    const body = '{"id":"evt_1"}';
    const h = signWebhook(secret, body, 1700000000);
    expect(verifyWebhook(secret, body + ' ', h, 300, 1700000000)).toMatchObject({ ok: false, reason: 'signature_mismatch' });
    expect(verifyWebhook('other', body, h, 300, 1700000000).ok).toBe(false);
    expect(verifyWebhook(secret, body, 'v1=abc', 300, 1700000000)).toMatchObject({ ok: false, reason: 'missing_timestamp' });
    expect(verifyWebhook(secret, body, h, 300, 1700001000)).toMatchObject({ ok: false, reason: 'timestamp_out_of_tolerance' });
  });
  it('accepts any matching v1 (secret rotation)', () => {
    const body = 'x';
    const good = signWebhook(secret, body, 1700000000).split(',')[1];
    expect(verifyWebhook(secret, body, `t=1700000000,v1=${'a'.repeat(64)},${good}`, 300, 1700000000).ok).toBe(true);
  });
});

describe('partitioning', () => {
  it('is stable and spreads keys', () => {
    expect(partitionOf('s1:p1')).toBe(partitionOf('s1:p1'));
    const used = new Set(Array.from({ length: 500 }, (_, i) => partitionOf(`store-${i}:sku-${i % 20}`)));
    expect(used.size).toBe(16);
  });
});

describe('ops copilot time parsing', () => {
  const now = new Date('2026-12-21T15:00:00Z'); // 20:30 IST
  it('reads "20:03" in the ops time zone (IST) as today 14:33Z', () => {
    const w = parseWindow('why did checkout errors spike at 20:03?', now, 'Asia/Kolkata');
    expect(w.focus!.toISOString()).toBe('2026-12-21T14:33:00.000Z');
    expect(w.window.from.toISOString()).toBe('2026-12-21T14:32:00.000Z');
  });
  it('resolves a future clock time to yesterday, handles pm and UTC', () => {
    expect(parseWindow('errors at 23:10', now, 'Asia/Kolkata').focus!.toISOString()).toBe('2026-12-20T17:40:00.000Z');
    expect(parseWindow('spike at 8:03 pm', now, 'Asia/Kolkata').focus!.toISOString()).toBe('2026-12-21T14:33:00.000Z');
    expect(parseWindow('spike at 14:00 UTC', now, 'Asia/Kolkata').focus!.toISOString()).toBe('2026-12-21T14:00:00.000Z');
  });
  it('supports "last N minutes"', () => {
    const w = parseWindow('what failed in the last 5 minutes', now);
    expect(now.getTime() - w.window.from.getTime()).toBe(5 * 60_000);
  });
});

describe('prometheus parser', () => {
  it('parses labels and values', () => {
    const s = parseProm('# HELP x\nhttp_requests_total{service="gateway",route="/api/x",status="500"} 7\nup 1\n');
    expect(s[0]).toEqual({ name: 'http_requests_total', labels: { service: 'gateway', route: '/api/x', status: '500' }, value: 7 });
  });
});

describe('bulkhead backpressure', () => {
  it('caps concurrency and sheds beyond the queue with 429', async () => {
    const b = new KeyedBulkhead(2, 2, 1000);
    let active = 0, peak = 0;
    const job = () => b.run('k', async () => { active++; peak = Math.max(peak, active); await new Promise((r) => setTimeout(r, 30)); active--; return 1; });
    const res = await Promise.allSettled(Array.from({ length: 8 }, job));
    expect(peak).toBe(2);
    expect(res.filter((r) => r.status === 'fulfilled').length).toBe(4);
    expect(res.filter((r) => r.status === 'rejected').every((r: any) => r.reason.status === 429)).toBe(true);
  });
});
