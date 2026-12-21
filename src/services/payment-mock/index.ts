import { request } from 'undici';
import { createService } from '../../lib/http.js';
import { getRedis } from '../../lib/redis.js';
import { config } from '../../lib/config.js';
import { badRequest, conflict, notFound, unauthorized, AppError } from '../../lib/errors.js';
import { newId } from '../../lib/context.js';
import { signWebhook } from '../../lib/webhook.js';

export const PAYMENT_API_KEY = config.payment.apiKey;

interface Payment {
  id: string;
  order_id: string;
  amount_paise: number;
  currency: string;
  status: 'pending' | 'succeeded' | 'failed' | 'cancelled' | 'refunded';
  outcome: 'succeeded' | 'failed';
  failure_reason?: string;
  callback_url: string;
  created_at: string;
  correlation_id?: string;
}

interface Delivery {
  event_id: string;
  payment_id: string;
  type: string;
  attempt: number;
}

/**
 * Mock payment provider that behaves like a real one *badly*:
 *  - webhooks are delayed (200 ms – 2.5 s), signed (t=…,v1=HMAC), sometimes dropped (retried later),
 *    sometimes duplicated, retried with exponential backoff on non-2xx;
 *  - a configurable share of payments are declined;
 *  - admin knobs inject an outage or latency, which the chaos demo and AI-ops scenarios use.
 * State lives in Redis so restarts don't lose in-flight payments.
 */
export async function startPaymentMock() {
  const kit = createService('payment-mock');
  const { app, log, metrics } = kit;
  const r = getRedis('payment');
  const delivered = metrics.counter('payment_webhooks_total', 'Webhook delivery attempts', ['type', 'result']);
  const created = metrics.counter('payment_created_total', 'Payments created', ['outcome']);
  const knobs = {
    declineRate: config.payment.declineRate,
    dropRate: config.payment.dropRate,
    duplicateRate: config.payment.duplicateRate,
    outage: false,
    latencyMs: 0,
  };

  const auth = (req: any) => {
    if (req.headers.authorization !== `Bearer ${PAYMENT_API_KEY}`) throw unauthorized('invalid api key');
  };
  const load = async (id: string): Promise<Payment | undefined> => {
    const s = await r.get(`pay:${id}`);
    return s ? JSON.parse(s) : undefined;
  };
  const save = (p: Payment) => r.set(`pay:${p.id}`, JSON.stringify(p), 'EX', 7 * 86400);
  const schedule = (d: Delivery, delayMs: number) => r.zadd('pay:schedule', Date.now() + delayMs, JSON.stringify(d));
  const gate = async () => {
    if (knobs.latencyMs) await new Promise((res) => setTimeout(res, knobs.latencyMs));
    if (knobs.outage) throw new AppError(503, 'provider_outage', 'payment provider unavailable');
  };

  app.post('/v1/payments', async (req, reply) => {
    auth(req);
    await gate();
    const b = req.body as any;
    const key = req.headers['idempotency-key'] as string | undefined;
    if (!key) throw badRequest('Idempotency-Key required');
    if (!b?.order_id || !Number.isInteger(b?.amount_paise)) throw badRequest('order_id and integer amount_paise required');
    const existing = await r.get(`pay:idem:${key}`);
    if (existing) {
      const p = await load(existing);
      return reply.status(200).send(publicView(p!));
    }
    const id = `pay_${newId().replace(/-/g, '').slice(0, 24)}`;
    const declined = Math.random() < knobs.declineRate || b.amount_paise <= 0;
    const p: Payment = {
      id,
      order_id: b.order_id,
      amount_paise: b.amount_paise,
      currency: b.currency ?? 'INR',
      status: 'pending',
      outcome: declined ? 'failed' : 'succeeded',
      failure_reason: declined ? 'card_declined' : undefined,
      callback_url: b.callback_url ?? config.urls.publicWebhook,
      created_at: new Date().toISOString(),
      correlation_id: req.id as string,
    };
    // NX: two concurrent creates with the same key => exactly one payment.
    const won = await r.set(`pay:idem:${key}`, id, 'EX', 7 * 86400, 'NX');
    if (!won) {
      const p2 = await load((await r.get(`pay:idem:${key}`))!);
      return reply.status(200).send(publicView(p2 ?? p));
    }
    await save(p);
    created.inc({ outcome: p.outcome });
    const delay = config.payment.minDelayMs + Math.random() * (config.payment.maxDelayMs - config.payment.minDelayMs);
    const evId = `evt_${newId().replace(/-/g, '').slice(0, 24)}`;
    await schedule({ event_id: evId, payment_id: id, type: `payment.${p.outcome}`, attempt: 1 }, delay);
    if (Math.random() < knobs.duplicateRate) await schedule({ event_id: evId, payment_id: id, type: `payment.${p.outcome}`, attempt: 1 }, delay + 500 + Math.random() * 3000);
    return reply.status(201).send(publicView(p));
  });

  app.get('/v1/payments/:id', async (req) => {
    auth(req);
    await gate();
    const p = await load((req.params as any).id);
    if (!p) throw notFound('payment not found');
    return publicView(p);
  });

  app.post('/v1/payments/:id/cancel', async (req) => {
    auth(req);
    await gate();
    const p = await load((req.params as any).id);
    if (!p) throw notFound('payment not found');
    if (p.status === 'cancelled' || p.status === 'failed') return publicView(p);
    if (p.status !== 'pending') throw conflict('payment_not_cancellable', `payment is ${p.status}`, publicView(p));
    p.status = 'cancelled';
    await save(p);
    return publicView(p);
  });

  app.post('/v1/payments/:id/refund', async (req) => {
    auth(req);
    await gate();
    const p = await load((req.params as any).id);
    if (!p) throw notFound('payment not found');
    if (p.status === 'refunded') return publicView(p);
    if (p.status !== 'succeeded') throw conflict('payment_not_refundable', `payment is ${p.status}`, publicView(p));
    p.status = 'refunded';
    await save(p);
    await schedule({ event_id: `evt_${newId().replace(/-/g, '').slice(0, 24)}`, payment_id: p.id, type: 'payment.refunded', attempt: 1 }, 100);
    log.info({ event: 'payment_refunded', payment_id: p.id, order_id: p.order_id }, 'payment refunded');
    return publicView(p);
  });

  app.post('/v1/admin/config', async (req) => {
    auth(req);
    const b = (req.body ?? {}) as any;
    for (const k of ['declineRate', 'dropRate', 'duplicateRate', 'latencyMs'] as const) if (b[k] !== undefined) (knobs as any)[k] = Number(b[k]);
    if (b.outage !== undefined) knobs.outage = !!b.outage;
    log.warn({ event: 'payment_knobs_changed', knobs, ship: true }, 'payment provider behaviour changed');
    return knobs;
  });

  // ---- webhook delivery worker
  let running = true;
  const deliver = async (d: Delivery) => {
    const p = await load(d.payment_id);
    if (!p) return;
    if (d.type !== 'payment.refunded') {
      if (p.status === 'cancelled') {
        delivered.inc({ type: d.type, result: 'skipped_cancelled' });
        return;
      }
      if (p.status === 'pending') {
        p.status = p.outcome; // the provider "settles" the payment at first delivery time
        await save(p);
      }
    }
    if (knobs.outage || Math.random() < knobs.dropRate) {
      delivered.inc({ type: d.type, result: 'dropped' });
      return retry(d, 'dropped');
    }
    const body = JSON.stringify({
      id: d.event_id,
      type: d.type,
      created: Math.floor(Date.now() / 1000),
      data: { payment_id: p.id, order_id: p.order_id, amount_paise: p.amount_paise, currency: p.currency, status: p.status, failure_reason: p.failure_reason },
    });
    try {
      const res = await request(p.callback_url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-signature': signWebhook(config.webhookSecret, body), 'x-correlation-id': p.correlation_id ?? d.event_id },
        body,
        headersTimeout: 5000,
        bodyTimeout: 5000,
      });
      await res.body.dump();
      if (res.statusCode >= 200 && res.statusCode < 300) {
        delivered.inc({ type: d.type, result: 'ok' });
        return;
      }
      delivered.inc({ type: d.type, result: `http_${res.statusCode}` });
      return retry(d, `http_${res.statusCode}`);
    } catch (e: any) {
      delivered.inc({ type: d.type, result: 'error' });
      return retry(d, e.message);
    }
  };
  const retry = async (d: Delivery, why: string) => {
    if (d.attempt >= 10) {
      log.error({ event: 'webhook_gave_up', payment_id: d.payment_id, type: d.type, why }, 'webhook delivery abandoned');
      return;
    }
    const backoff = Math.min(30_000, 500 * 2 ** (d.attempt - 1)) * (0.5 + Math.random());
    await schedule({ ...d, attempt: d.attempt + 1 }, backoff);
  };
  const worker = async () => {
    while (running) {
      try {
        const due = await r.zrangebyscore('pay:schedule', 0, Date.now(), 'LIMIT', 0, 200);
        for (const m of due) {
          if ((await r.zrem('pay:schedule', m)) === 1) deliver(JSON.parse(m)).catch(() => undefined); // ZREM = claim
        }
        if (due.length) continue;
      } catch {
        /* redis blip */
      }
      await new Promise((res) => setTimeout(res, 100));
    }
  };
  worker();

  await app.listen({ port: config.ports.payment, host: '0.0.0.0' });
  log.info({ port: config.ports.payment }, 'payment-mock listening');
  return {
    kit,
    knobs,
    stop: async () => {
      running = false;
      await app.close();
    },
  };
}

const publicView = (p: Payment) => ({ id: p.id, order_id: p.order_id, amount_paise: p.amount_paise, currency: p.currency, status: p.status, failure_reason: p.status === 'failed' ? p.failure_reason : undefined, created_at: p.created_at });
