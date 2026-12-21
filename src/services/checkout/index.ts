import { createService } from '../../lib/http.js';
import { getPool } from '../../lib/db.js';
import { config } from '../../lib/config.js';
import { AppError, badRequest, notFound } from '../../lib/errors.js';
import { startOutboxRelay, sleep } from '../../lib/events.js';
import { verifyWebhook } from '../../lib/webhook.js';
import { createHash } from 'node:crypto';
import { CheckoutSaga, orderView, requestHash } from './saga.js';

/**
 * Checkout service: order lifecycle + payment saga orchestration.
 * Idempotency:
 *  - POST /checkout requires Idempotency-Key; (user, key) -> stored response. Same key + same body => the
 *    original response is replayed; same key + different body => 422; concurrent duplicate => waits, then replays.
 *  - One order per reservation (UNIQUE), regardless of keys.
 *  - Webhooks deduped by provider event id; transitions serialized by row lock.
 */
export async function startCheckout() {
  const kit = createService('checkout', { internalAuth: true });
  const { app, log, metrics } = kit;
  const pool = getPool('checkout', config.checkout.dbPool);
  const settlePool = getPool('checkout-settlement', Number(process.env.CHECKOUT_SETTLE_DB_POOL ?? 30));
  const saga = new CheckoutSaga(pool, log, metrics, settlePool);
  const webhooks = metrics.counter('payment_webhooks_received_total', 'Payment webhooks received', ['result']);
  const idem = metrics.counter('idempotency_total', 'Idempotency-Key outcomes', ['result']);

  app.post('/internal/checkout', async (req, reply) => {
    const userId = req.caller?.userId;
    if (!userId) throw badRequest('user context missing');
    const key = String(req.headers['idempotency-key'] ?? '').trim();
    if (!key) throw badRequest('Idempotency-Key header is required');
    if (key.length > 200) throw badRequest('Idempotency-Key too long');
    const body = req.body as any;
    const reservationId = String(body?.reservation_id ?? '');
    if (!/^[0-9a-f-]{36}$/i.test(reservationId)) throw badRequest('reservation_id must be a UUID');
    const hash = requestHash({ reservation_id: reservationId });

    // Claim the key. Exactly one request per (user, key) proceeds; the rest replay or wait.
    const claim = await pool.query(
      `INSERT INTO checkout.idempotency_keys (user_id, key, request_hash) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING key`,
      [userId, key, hash],
    );
    if (!claim.rowCount) {
      for (let i = 0; i < 40; i++) {
        const { rows } = await pool.query(`SELECT request_hash, status_code, response FROM checkout.idempotency_keys WHERE user_id = $1 AND key = $2`, [userId, key]);
        const row = rows[0];
        if (!row) break; // previous attempt failed transiently and released the key: fall through and retry as new
        if (row.request_hash !== hash) {
          idem.inc({ result: 'mismatch' });
          throw new AppError(422, 'idempotency_key_reused', 'Idempotency-Key was already used with a different request');
        }
        if (row.status_code) {
          idem.inc({ result: 'replayed' });
          reply.header('idempotent-replayed', 'true');
          // A replayed order is refreshed so the client sees its current status.
          const resp = row.response;
          if (resp?.id) {
            const fresh = await saga.getOrder(resp.id, userId);
            if (fresh) return reply.status(row.status_code).send(orderView(fresh));
          }
          return reply.status(row.status_code).send(resp);
        }
        await sleep(100);
      }
      const again = await pool.query(
        `INSERT INTO checkout.idempotency_keys (user_id, key, request_hash) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING key`,
        [userId, key, hash],
      );
      if (!again.rowCount) {
        idem.inc({ result: 'in_progress' });
        throw new AppError(409, 'request_in_progress', 'a request with this Idempotency-Key is still in progress', { 'Retry-After': '1' });
      }
    }
    idem.inc({ result: 'new' });

    try {
      const { status, order } = await saga.start(userId, reservationId);
      const view = orderView(order);
      await pool.query(`UPDATE checkout.idempotency_keys SET status_code = $3, response = $4 WHERE user_id = $1 AND key = $2`, [userId, key, status, JSON.stringify(view)]);
      log.info({ event: 'checkout_started', order_id: order.id, reservation_id: reservationId, status: order.status }, 'checkout accepted');
      return reply.status(status).send(view);
    } catch (e: any) {
      const st = e instanceof AppError ? e.status : 500;
      if (st >= 400 && st < 500 && st !== 429) {
        // Deterministic client errors are remembered (replaying them is correct).
        await pool.query(`UPDATE checkout.idempotency_keys SET status_code = $3, response = $4 WHERE user_id = $1 AND key = $2`, [userId, key, st, JSON.stringify({ error: e.code, message: e.message })]);
      } else {
        // Transient failures release the key so the client can safely retry with the same key.
        await pool.query(`DELETE FROM checkout.idempotency_keys WHERE user_id = $1 AND key = $2 AND status_code IS NULL`, [userId, key]);
      }
      if (st >= 500) log.error({ event: 'checkout_failed', reservation_id: reservationId, err: `${e.code ?? 'error'}: ${e.message}` }, 'checkout failed');
      throw e;
    }
  });

  app.get('/internal/orders/:id', async (req) => {
    const { id } = req.params as any;
    if (!/^[0-9a-f-]{36}$/i.test(id)) throw notFound('order not found');
    const isAdmin = req.caller?.caller === 'ops-copilot' || req.caller?.caller === 'eval';
    const o = await saga.getOrder(id, isAdmin ? undefined : req.caller?.userId);
    if (!o) throw notFound('order not found');
    const view: any = orderView(o);
    if ((req.query as any).include === 'saga') view.saga = await saga.sagaSteps(id);
    return view;
  });

  /** Signed payment webhook, forwarded verbatim (raw body) by the gateway. */
  app.post('/internal/payments/webhook', async (req, reply) => {
    const raw = req.rawBody ?? '';
    const sig = req.headers['x-signature'] as string | undefined;
    const v = verifyWebhook(config.webhookSecret, raw, sig);
    if (!v.ok) {
      webhooks.inc({ result: `rejected_${v.reason}` });
      log.warn({ event: 'webhook_rejected', reason: v.reason }, 'payment webhook signature rejected');
      throw new AppError(400, 'invalid_signature', v.reason);
    }
    const b = (req.body ?? {}) as any;
    const data = b.data?.object ?? b.data ?? b;
    let type: string = b.type ?? '';
    if (!type && (data.status || b.status)) {
      const s = String(data.status ?? b.status).toLowerCase();
      type = ['succeeded', 'success', 'paid', 'captured'].includes(s) ? 'payment.succeeded' : ['failed', 'declined', 'failure'].includes(s) ? 'payment.failed' : `payment.${s}`;
    }
    if (type === 'payment.success' || type === 'payment.captured' || type === 'payment_intent.succeeded') type = 'payment.succeeded';
    if (type === 'payment_intent.payment_failed') type = 'payment.failed';
    const evt = {
      event_id: String(b.id ?? b.event_id ?? createHash('sha256').update(raw).digest('hex')),
      type,
      order_id: data.order_id ?? data.metadata?.order_id ?? b.order_id,
      payment_id: data.payment_id ?? (String(data.id ?? '').startsWith('pay_') ? data.id : undefined),
      amount_paise: data.amount_paise !== undefined ? Number(data.amount_paise) : undefined,
      failure_reason: data.failure_reason,
    };
    const r = await saga.onWebhook(evt);
    webhooks.inc({ result: r.outcome });
    log.info({ event: 'webhook_processed', type: evt.type, event_id: evt.event_id, order_id: evt.order_id, outcome: r.outcome }, 'payment webhook processed');
    return reply.status(200).send({ received: true, outcome: r.outcome, order: r.order });
  });

  // ---- background: saga recovery + outbox relay
  let running = true;
  (async () => {
    while (running) {
      try {
        const n = await saga.recoverOnce();
        if (n) log.info({ event: 'saga_recovered', count: n }, 'saga recovery progressed orders');
      } catch (e: any) {
        log.error({ event: 'saga_recovery_error', err: e.message }, 'saga recovery loop error');
      }
      await sleep(config.checkout.recoveryIntervalMs);
    }
  })();
  const relay = startOutboxRelay({ pool, schema: 'checkout', log, metrics });

  await app.listen({ port: config.ports.checkout, host: '0.0.0.0' });
  log.info({ port: config.ports.checkout }, 'checkout service listening');
  return {
    kit,
    saga,
    stop: async () => {
      running = false;
      await relay.stop();
      await app.close();
    },
  };
}
