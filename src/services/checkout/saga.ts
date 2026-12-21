import pg from 'pg';
import { createHash } from 'node:crypto';
import { tx, Tx } from '../../lib/db.js';
import { appendOutbox, makeEvent } from '../../lib/events.js';
import { callService, UpstreamError } from '../../lib/http.js';
import { AppError, conflict, notFound, unavailable } from '../../lib/errors.js';
import { newId } from '../../lib/context.js';
import { config } from '../../lib/config.js';
import type { Logger } from '../../lib/logger.js';
import type { Metrics } from '../../lib/metrics.js';
import { payment, ProviderPayment } from './payment-client.js';

export type OrderStatus = 'PENDING_PAYMENT' | 'CONFIRMED' | 'FAILED' | 'EXPIRED' | 'REFUNDED';

export interface Order {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_paise: number;
  currency: string;
  status: OrderStatus;
  payment_id: string | null;
  failure_reason: string | null;
  payment_deadline: Date;
  version: number;
  created_at: Date;
  updated_at: Date;
}

export const orderView = (o: Order) => ({
  id: o.id,
  status: o.status,
  reservation_id: o.reservation_id,
  store_id: o.store_id,
  product_id: o.product_id,
  qty: o.qty,
  amount_paise: o.amount_paise,
  currency: o.currency,
  payment_id: o.payment_id,
  failure_reason: o.failure_reason,
  payment_deadline: o.payment_deadline,
  created_at: o.created_at,
  updated_at: o.updated_at,
});

/**
 * Orchestrated saga:
 *
 *   reserve (inventory, before checkout)
 *     -> HOLD reservation for this order        (compensation: release)
 *     -> create order PENDING_PAYMENT           (+ outbox order.created)
 *     -> create payment at provider             (idempotency key = order id; retried by recovery worker)
 *     -> webhook payment.succeeded  -> CONFIRM reservation -> CONFIRMED   (+ outbox order.confirmed)
 *                                      confirm refused (reservation lost) -> REFUND -> REFUNDED
 *        webhook payment.failed     -> RELEASE reservation -> FAILED
 *        no webhook by deadline     -> query provider; cancel if pending -> RELEASE -> EXPIRED
 *        success after we gave up   -> REFUND -> REFUNDED (never charge without delivering)
 *
 * Every step is idempotent and every terminal transition happens under SELECT … FOR UPDATE on the
 * order row, so a duplicated/late webhook racing the timeout worker cannot double-confirm or double-refund.
 */
export class CheckoutSaga {
  readonly outcomes;
  readonly compensations;
  readonly stepTime;
  /**
   * @param pool   API pool (POST /checkout, reads)
   * @param wpool  settlement pool (webhooks + recovery). Separate pools = bulkhead: a webhook storm that holds
   *               order locks while it talks to inventory cannot starve new checkouts of connections.
   */
  constructor(private pool: pg.Pool, private log: Logger, metrics: Metrics, private wpool: pg.Pool = pool) {
    this.stepTime = metrics.histogram('saga_step_seconds', 'Latency of each saga step', ['step'], [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]);
    this.outcomes = metrics.counter('checkout_orders_total', 'Orders reaching a status', ['status']);
    this.compensations = metrics.counter('saga_compensations_total', 'Saga compensations executed', ['kind']);
  }

  private async step(c: Tx | pg.Pool, orderId: string, step: string, outcome: string, detail?: unknown) {
    await c.query(`INSERT INTO checkout.saga_steps (order_id, step, outcome, detail) VALUES ($1,$2,$3,$4)`, [orderId, step, outcome, detail ? JSON.stringify(detail) : null]);
  }

  private async emit(c: Tx, o: Order, type: string, extra: Record<string, unknown> = {}) {
    await appendOutbox(c, 'checkout', 'orders', makeEvent({
      type,
      producer: 'checkout',
      aggregate_type: 'order',
      aggregate_id: o.id,
      partition_key: o.id,
      sequence: o.version,
      payload: { order_id: o.id, user_id: o.user_id, reservation_id: o.reservation_id, store_id: o.store_id, product_id: o.product_id, qty: o.qty, amount_paise: o.amount_paise, status: o.status, failure_reason: o.failure_reason, payment_id: o.payment_id, ...extra },
    }));
  }

  private async transition(c: Tx, o: Order, status: OrderStatus, reason: string | null, paymentId?: string | null): Promise<Order> {
    const { rows } = await c.query(
      `UPDATE checkout.orders SET status = $2, failure_reason = $3, payment_id = COALESCE($4, payment_id), version = version + 1, updated_at = now()
        WHERE id = $1 RETURNING *`,
      [o.id, status, reason, paymentId ?? null],
    );
    const n: Order = rows[0];
    await this.emit(c, n, `checkout.order.${status.toLowerCase()}`);
    this.outcomes.inc({ status });
    return n;
  }

  async getOrder(id: string, userId?: string): Promise<Order | undefined> {
    const { rows } = await this.pool.query(`SELECT * FROM checkout.orders WHERE id = $1`, [id]);
    const o = rows[0];
    if (!o || (userId && o.user_id !== userId)) return undefined;
    return o;
  }

  async sagaSteps(id: string) {
    const { rows } = await this.pool.query(`SELECT step, outcome, detail, at FROM checkout.saga_steps WHERE order_id = $1 ORDER BY id`, [id]);
    return rows;
  }

  /* ------------------------------------------------------------ start (POST /checkout) */

  async start(userId: string, reservationId: string): Promise<{ status: number; order: Order }> {
    const existing = await this.pool.query(`SELECT * FROM checkout.orders WHERE reservation_id = $1`, [reservationId]);
    if (existing.rows[0]) {
      if (existing.rows[0].user_id !== userId) throw notFound('reservation not found');
      return { status: 200, order: existing.rows[0] };
    }

    const orderId = newId();
    const tHold = this.stepTime.startTimer({ step: 'hold' });
    const holdSec = config.checkout.paymentTimeoutSec + config.inventory.holdGraceSec;
    let held: any;
    try {
      const r = await callService('checkout', 'inventory', 'POST', `/internal/reservations/${reservationId}/hold`, { order_id: orderId, hold_sec: holdSec }, { userId, timeoutMs: 2000, log: this.log });
      if (r.status === 404) throw notFound('reservation not found');
      if (r.status === 409) {
        // Another checkout (different idempotency key) won the race for this reservation: return its order.
        const again = await this.pool.query(`SELECT * FROM checkout.orders WHERE reservation_id = $1`, [reservationId]);
        if (again.rows[0] && again.rows[0].user_id === userId) return { status: 200, order: again.rows[0] };
        throw conflict(r.body?.error ?? 'reservation_unavailable', r.body?.message ?? 'reservation can no longer be checked out', r.body?.details);
      }
      if (r.status >= 400) throw new AppError(r.status >= 500 ? 503 : r.status, r.body?.error ?? 'inventory_error', r.body?.message);
      held = r.body;
    } catch (e) {
      if (e instanceof UpstreamError) {
        this.log.warn({ event: 'upstream_failure', target: 'inventory', op: 'hold', reason: e.reason, reservation_id: reservationId }, `inventory hold ${e.reason}`);
        throw unavailable('inventory_unavailable', 1);
      }
      throw e;
    }

    tHold();
    const amount = Number(held.price_paise) * Number(held.qty);
    const tOrder = this.stepTime.startTimer({ step: 'create_order' });
    const order = await tx(this.pool, async (c) => {
      const { rows } = await c.query(
        `INSERT INTO checkout.orders (id, user_id, reservation_id, store_id, product_id, qty, amount_paise, status, payment_deadline)
         VALUES ($1,$2,$3,$4,$5,$6,$7,'PENDING_PAYMENT', now() + make_interval(secs => $8))
         ON CONFLICT (reservation_id) DO NOTHING RETURNING *`,
        [orderId, userId, reservationId, held.store_id, held.product_id, held.qty, amount, config.checkout.paymentTimeoutSec],
      );
      if (!rows[0]) return undefined;
      await this.emit(c, rows[0], 'checkout.order.created');
      await this.step(c, orderId, 'hold_reservation', 'ok', { reservation_id: reservationId, hold_sec: holdSec });
      return rows[0] as Order;
    });
    tOrder();
    if (!order) {
      const again = await this.pool.query(`SELECT * FROM checkout.orders WHERE reservation_id = $1`, [reservationId]);
      return { status: 200, order: again.rows[0] };
    }
    this.outcomes.inc({ status: 'PENDING_PAYMENT' });
    // Payment initiation is asynchronous: the client already polls the order, so we don't make it wait for the
    // provider round-trip. If this attempt fails (or the process dies), the recovery worker retries it.
    this.initiatePayment(order).catch((e) => {
      this.log.warn({ event: 'payment_initiation_deferred', order_id: order.id, err: e.message }, 'payment initiation failed; recovery worker will retry');
    });
    return { status: 201, order };
  }

  async initiatePayment(o: Order): Promise<Order> {
    const t = this.stepTime.startTimer({ step: 'create_payment' });
    const r = await payment('POST', '/v1/payments', { order_id: o.id, amount_paise: o.amount_paise, currency: o.currency, callback_url: config.urls.publicWebhook }, `order-${o.id}`);
    if (r.status >= 400) throw new Error(`payment create rejected: ${r.status} ${r.body?.error}`);
    const { rows } = await this.pool.query(`UPDATE checkout.orders SET payment_id = $2, updated_at = now() WHERE id = $1 AND payment_id IS NULL RETURNING *`, [o.id, r.body.id]);
    await this.step(this.pool, o.id, 'create_payment', 'ok', { payment_id: r.body.id });
    t();
    return rows[0] ?? (await this.getOrder(o.id))!;
  }

  /* ------------------------------------------------------------ webhook */

  async onWebhook(evt: { event_id: string; type: string; order_id?: string; payment_id?: string; amount_paise?: number; failure_reason?: string }): Promise<{ outcome: string; order?: ReturnType<typeof orderView> }> {
    return tx(this.wpool, async (c) => {
      const ins = await c.query(`INSERT INTO checkout.webhook_events (event_id, order_id, type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [evt.event_id, isUuid(evt.order_id) ? evt.order_id : null, evt.type]);
      if (ins.rowCount === 0) return { outcome: 'duplicate' };
      const { rows } = evt.order_id && isUuid(evt.order_id)
        ? await c.query(`SELECT * FROM checkout.orders WHERE id = $1 FOR UPDATE`, [evt.order_id])
        : await c.query(`SELECT * FROM checkout.orders WHERE payment_id = $1 FOR UPDATE`, [evt.payment_id ?? '']);
      const o: Order | undefined = rows[0];
      if (!o) {
        this.log.warn({ event: 'webhook_unknown_order', type: evt.type, order_id: evt.order_id, payment_id: evt.payment_id }, 'webhook for unknown order ignored');
        return { outcome: 'unknown_order' };
      }
      if (evt.type === 'payment.succeeded') return this.settleSuccess(c, o, evt.payment_id ?? o.payment_id, 'webhook', evt.amount_paise);
      if (evt.type === 'payment.failed') return this.settleFailure(c, o, evt.failure_reason ?? 'payment_failed', 'FAILED', 'webhook');
      await this.step(c, o.id, `webhook_${evt.type}`, 'noted');
      return { outcome: 'noted', order: orderView(o) };
    });
  }

  /** Payment captured. Confirm stock, or refund if the reservation was lost. Never double-confirms. */
  async settleSuccess(c: Tx, o: Order, paymentId: string | null, source: string, amount?: number) {
    if (o.status === 'CONFIRMED' || o.status === 'REFUNDED') {
      await this.step(c, o.id, `payment_succeeded_${source}`, 'ignored_terminal', { status: o.status });
      return { outcome: 'already_terminal', order: orderView(o) };
    }
    if (amount !== undefined && amount !== o.amount_paise) {
      this.log.error({ event: 'payment_amount_mismatch', order_id: o.id, expected: o.amount_paise, got: amount }, 'payment amount mismatch; refunding');
      return this.refund(c, o, paymentId, 'amount_mismatch');
    }
    if (o.status === 'PENDING_PAYMENT') {
      const r = await this.inventory('confirm', o, {});
      if (r === 'ok') {
        await this.step(c, o.id, 'confirm_reservation', 'ok', { source });
        const n = await this.transition(c, o, 'CONFIRMED', null, paymentId);
        return { outcome: 'confirmed', order: orderView(n) };
      }
      await this.step(c, o.id, 'confirm_reservation', 'refused', { source, reason: r });
      return this.refund(c, o, paymentId, 'reservation_lost');
    }
    // FAILED / EXPIRED: we already released the stock, but the money arrived — give it back.
    return this.refund(c, o, paymentId, `paid_after_${o.status.toLowerCase()}`);
  }

  private async refund(c: Tx, o: Order, paymentId: string | null, reason: string) {
    const pid = paymentId ?? o.payment_id;
    if (pid) {
      const r = await payment('POST', `/v1/payments/${pid}/refund`, {}, `refund-${o.id}`).catch((e) => {
        throw unavailable(`refund_failed:${e.message}`, 2); // rollback => webhook retried => refund retried
      });
      if (r.status >= 400 && r.body?.error !== 'payment_not_refundable') throw unavailable('refund_rejected', 2);
    }
    if (o.status === 'PENDING_PAYMENT') await this.inventory('release', o, { reason }).catch(() => undefined);
    this.compensations.inc({ kind: 'refund' });
    await this.step(c, o.id, 'refund_payment', 'ok', { reason, payment_id: pid });
    const n = await this.transition(c, o, 'REFUNDED', reason, pid);
    this.log.warn({ event: 'order_refunded', order_id: o.id, reason }, 'payment refunded (compensation)');
    return { outcome: 'refunded', order: orderView(n) };
  }

  /** Payment failed / timed out: release the reservation (compensation). */
  async settleFailure(c: Tx, o: Order, reason: string, status: 'FAILED' | 'EXPIRED', source: string) {
    if (o.status !== 'PENDING_PAYMENT') {
      await this.step(c, o.id, `payment_failed_${source}`, 'ignored_terminal', { status: o.status });
      return { outcome: 'already_terminal', order: orderView(o) };
    }
    const r = await this.inventory('release', o, { reason });
    if (r !== 'ok') this.log.warn({ event: 'release_refused', order_id: o.id, reason: r }, 'reservation release refused');
    this.compensations.inc({ kind: 'release' });
    await this.step(c, o.id, 'release_reservation', r === 'ok' ? 'ok' : `refused:${r}`, { reason, source });
    const n = await this.transition(c, o, status, reason);
    return { outcome: status.toLowerCase(), order: orderView(n) };
  }

  /** Inventory call that throws 503 (=> tx rollback => retry later) when inventory is unreachable. */
  private async inventory(op: 'confirm' | 'release', o: Order, extra: Record<string, unknown>): Promise<string> {
    try {
      const r = await callService('checkout', 'inventory', 'POST', `/internal/reservations/${o.reservation_id}/${op}`, { order_id: o.id, ...extra }, { userId: o.user_id, timeoutMs: 2500, log: this.log });
      if (r.status === 200) return 'ok';
      if (r.status === 409 || r.status === 404) return r.body?.error ?? `http_${r.status}`;
      throw unavailable(`inventory_${op}_failed`, 1);
    } catch (e) {
      if (e instanceof UpstreamError) {
        this.log.warn({ event: 'upstream_failure', target: 'inventory', op, reason: e.reason, order_id: o.id }, `inventory ${op} ${e.reason}`);
        throw unavailable(`inventory_${op}_unavailable`, 1);
      }
      throw e;
    }
  }

  /* ------------------------------------------------------------ recovery worker */

  /** Drives stuck sagas forward: retries payment creation and resolves orders past their payment deadline. */
  async recoverOnce(): Promise<number> {
    let handled = 0;
    // 1) orders whose payment was never created (provider was down at checkout time)
    const noPay = await this.pool.query(
      `SELECT * FROM checkout.orders WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL AND created_at < now() - interval '3 seconds' AND payment_deadline > now() LIMIT 100`,
    );
    for (const o of noPay.rows) {
      await this.initiatePayment(o).then(() => handled++).catch(() => undefined);
    }
    // 2) orders past their deadline
    for (;;) {
      const n = await tx(this.wpool, async (c) => {
        const { rows } = await c.query(
          `SELECT * FROM checkout.orders WHERE status = 'PENDING_PAYMENT' AND payment_deadline < now() ORDER BY payment_deadline LIMIT 1 FOR UPDATE SKIP LOCKED`,
        );
        const o: Order | undefined = rows[0];
        if (!o) return 0;
        await this.resolveTimedOut(c, o);
        return 1;
      }).catch((e) => {
        this.log.error({ event: 'saga_recovery_error', err: e.message }, 'saga recovery step failed; will retry');
        return 0;
      });
      if (!n) break;
      handled += n;
    }
    return handled;
  }

  private async resolveTimedOut(c: Tx, o: Order) {
    await this.step(c, o.id, 'payment_timeout', 'detected', { deadline: o.payment_deadline });
    if (!o.payment_id) return this.settleFailure(c, o, 'payment_not_initiated', 'EXPIRED', 'timeout');
    const p = await payment('GET', `/v1/payments/${o.payment_id}`);
    const pay = p.body as ProviderPayment;
    if (pay.status === 'succeeded') return this.settleSuccess(c, o, pay.id, 'timeout_query');
    if (pay.status === 'failed' || pay.status === 'cancelled') return this.settleFailure(c, o, pay.failure_reason ?? `payment_${pay.status}`, 'FAILED', 'timeout_query');
    // still pending: cancel at the provider; if it slipped to succeeded meanwhile, take the success path.
    const cancel = await payment('POST', `/v1/payments/${o.payment_id}/cancel`, {}, `cancel-${o.id}`);
    if (cancel.status === 200) return this.settleFailure(c, o, 'payment_timeout', 'EXPIRED', 'timeout_cancel');
    if (cancel.body?.details?.status === 'succeeded') return this.settleSuccess(c, o, o.payment_id, 'timeout_race');
    throw new Error(`could not resolve timed-out payment ${o.payment_id}: ${cancel.status}`);
  }
}

const isUuid = (s?: string) => !!s && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(s);

export const requestHash = (body: unknown) => createHash('sha256').update(JSON.stringify(body ?? {})).digest('hex');
