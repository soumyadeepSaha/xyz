import { createHmac, timingSafeEqual } from 'node:crypto';

/**
 * Payment webhook signature (Stripe-style):
 *   X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
 * Multiple v1 entries are accepted (secret rotation). Timestamp tolerance guards replays.
 */
export function signWebhook(secret: string, rawBody: string, t = Math.floor(Date.now() / 1000)) {
  const v1 = createHmac('sha256', secret).update(`${t}.${rawBody}`).digest('hex');
  return `t=${t},v1=${v1}`;
}

export type VerifyResult = { ok: true; t: number } | { ok: false; reason: string };

export function verifyWebhook(secret: string, rawBody: string, header: string | undefined, toleranceSec = 300, now = Math.floor(Date.now() / 1000)): VerifyResult {
  if (!header) return { ok: false, reason: 'missing_signature' };
  let t: number | undefined;
  const sigs: string[] = [];
  for (const part of header.split(',')) {
    const [k, v] = part.trim().split('=', 2);
    if (k === 't') t = Number(v);
    else if (k === 'v1' && v) sigs.push(v);
  }
  if (!t || !Number.isFinite(t)) return { ok: false, reason: 'missing_timestamp' };
  if (!sigs.length) return { ok: false, reason: 'missing_v1' };
  if (Math.abs(now - t) > toleranceSec) return { ok: false, reason: 'timestamp_out_of_tolerance' };
  const expected = Buffer.from(createHmac('sha256', secret).update(`${t}.${rawBody}`).digest('hex'), 'utf8');
  for (const s of sigs) {
    const got = Buffer.from(s, 'utf8');
    if (got.length === expected.length && timingSafeEqual(got, expected)) return { ok: true, t };
  }
  return { ok: false, reason: 'signature_mismatch' };
}
