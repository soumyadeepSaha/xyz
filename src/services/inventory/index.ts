import { createService } from '../../lib/http.js';
import { getPool } from '../../lib/db.js';
import { config } from '../../lib/config.js';
import { badRequest, conflict, notFound } from '../../lib/errors.js';
import { startOutboxRelay } from '../../lib/events.js';
import { KeyedBulkhead } from '../../lib/bulkhead.js';
import * as repo from './repo.js';

/**
 * Inventory service — the source of truth for stock per (store, product).
 * Internal only: every route requires a gateway/service-issued internal JWT.
 */
export async function startInventory() {
  const kit = createService('inventory', { internalAuth: true });
  const { app, log, metrics } = kit;
  const pool = getPool('inventory', config.inventory.dbPool);
  const bulkhead = new KeyedBulkhead(config.inventory.perSkuConcurrency, config.inventory.perSkuQueue);
  const reservations = metrics.counter('inventory_reservations_total', 'Reservation attempts', ['result']);
  const transitions = metrics.counter('inventory_transitions_total', 'Reservation state transitions', ['op', 'result']);
  const reserveLatency = metrics.histogram('inventory_reserve_db_seconds', 'Reserve statement latency', [], [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1]);
  const expired = metrics.counter('inventory_expired_total', 'Reservations expired by TTL sweeper');
  const bulkheadGauge = metrics.gauge('inventory_bulkhead_queued', 'Requests queued in per-SKU bulkheads');

  // Short-lived negative cache: under a sold-out stampede we answer 409 without touching the row.
  const soldOutUntil = new Map<string, number>();
  const SOLD_OUT_CACHE_MS = Number(process.env.SOLD_OUT_CACHE_MS ?? 150);

  // Fault injection (chaos drills / AI-ops demos): extra latency or errors on the saga endpoints.
  const chaos = { latencyMs: 0, errorRate: 0, until: 0 };
  const injectFault = async () => {
    if (!chaos.until || Date.now() > chaos.until) return;
    if (chaos.latencyMs) await new Promise((r) => setTimeout(r, chaos.latencyMs));
    if (Math.random() < chaos.errorRate) throw new Error('injected fault: inventory dependency error');
  };
  app.post('/internal/admin/chaos', async (req) => {
    if (process.env.CHAOS_ENABLED === 'false') throw notFound();
    const b = (req.body ?? {}) as any;
    chaos.latencyMs = Number(b.latency_ms ?? 0);
    chaos.errorRate = Number(b.error_rate ?? 0);
    chaos.until = Date.now() + Number(b.duration_sec ?? 60) * 1000;
    log.warn({ event: 'chaos_injected', ...chaos, ship: true }, 'fault injection enabled on inventory saga endpoints');
    return chaos;
  });

  const userOf = (req: any): string => {
    const u = req.caller?.userId ?? req.body?.user_id;
    if (!u) throw badRequest('user context missing');
    return String(u);
  };

  app.post('/internal/reservations', async (req, reply) => {
    const b = req.body as any;
    const storeId = String(b?.store_id ?? ''), productId = String(b?.product_id ?? '');
    const qty = Number(b?.qty ?? 1);
    if (!storeId || !productId) throw badRequest('store_id and product_id are required');
    if (!Number.isInteger(qty) || qty < 1 || qty > 10) throw badRequest('qty must be an integer 1..10');
    const key = `${storeId}:${productId}`;
    const until = soldOutUntil.get(key);
    if (until && until > Date.now()) {
      reservations.inc({ result: 'sold_out_cached' });
      throw conflict('sold_out', 'product is sold out at this store', { store_id: storeId, product_id: productId, available: 0 });
    }
    const userId = userOf(req);
    const r = await bulkhead.run(key, async () => {
      const end = reserveLatency.startTimer();
      try {
        return await repo.reserve(pool, { storeId, productId, qty, userId, ttlSec: config.inventory.reservationTtlSec, idemKey: (req.headers['idempotency-key'] as string) || undefined });
      } finally {
        end();
      }
    });
    if (r.kind === 'unknown_sku') {
      reservations.inc({ result: 'unknown' });
      throw notFound('unknown store/product');
    }
    if (r.kind === 'sold_out') {
      reservations.inc({ result: 'sold_out' });
      if (r.available === 0) soldOutUntil.set(key, Date.now() + SOLD_OUT_CACHE_MS);
      throw conflict('sold_out', 'insufficient stock', { store_id: storeId, product_id: productId, available: r.available });
    }
    reservations.inc({ result: r.replayed ? 'replayed' : 'ok' });
    return reply.status(r.replayed ? 200 : 201).send({
      reservation_id: r.reservation.id,
      store_id: storeId,
      product_id: productId,
      qty,
      status: 'ACTIVE',
      expires_at: r.reservation.expires_at,
      remaining: r.stock.available,
    });
  });

  app.post('/internal/reservations/nearest', async (req, reply) => {
    const b = req.body as any;
    const productId = String(b?.product_id ?? '');
    const qty = Number(b?.qty ?? 1);
    const lat = Number(b?.lat), lng = Number(b?.lng);
    if (!productId || !Number.isFinite(lat) || !Number.isFinite(lng)) throw badRequest('product_id, lat, lng required');
    const userId = userOf(req);
    const candidates = await repo.nearestStores(pool, { productId, qty, lat, lng, limit: 5 });
    for (const c of candidates) {
      // The candidate list is a hint; the conditional UPDATE is the arbiter, so we just try in distance order.
      const r = await bulkhead.run(`${c.store_id}:${productId}`, () =>
        repo.reserve(pool, { storeId: c.store_id, productId, qty, userId, ttlSec: config.inventory.reservationTtlSec }),
      );
      if (r.kind === 'ok') {
        reservations.inc({ result: 'ok_nearest' });
        return reply.status(201).send({ reservation_id: r.reservation.id, store_id: c.store_id, product_id: productId, qty, distance_km: Number(c.distance_km.toFixed(2)), expires_at: r.reservation.expires_at, remaining: r.stock.available });
      }
    }
    reservations.inc({ result: 'sold_out_nearest' });
    throw conflict('sold_out', 'no nearby store has stock');
  });

  const transitionReply = (op: string, r: repo.TransitionResult) => {
    transitions.inc({ op, result: r.kind === 'ok' ? (r.idempotent ? 'idempotent' : 'ok') : r.kind });
    if (r.kind === 'not_found') throw notFound('reservation not found');
    if (r.kind === 'conflict') throw conflict(r.reason, `cannot ${op}: reservation is ${r.status}`, { status: r.status });
    return { ...r.reservation, price_paise: r.price_paise, idempotent: !!r.idempotent };
  };

  app.post('/internal/reservations/:id/hold', async (req) => {
    await injectFault();
    const { id } = req.params as any;
    const b = req.body as any;
    if (!b?.order_id) throw badRequest('order_id required');
    const holdSec = Number(b.hold_sec ?? config.checkout.paymentTimeoutSec + config.inventory.holdGraceSec);
    return transitionReply('hold', await repo.hold(pool, { id, orderId: b.order_id, userId: req.caller?.userId, holdSec }));
  });

  app.post('/internal/reservations/:id/confirm', async (req) => {
    await injectFault();
    const { id } = req.params as any;
    const b = req.body as any;
    if (!b?.order_id) throw badRequest('order_id required');
    return transitionReply('confirm', await repo.confirm(pool, { id, orderId: b.order_id }));
  });

  app.post('/internal/reservations/:id/release', async (req) => {
    const { id } = req.params as any;
    const b = req.body as any;
    const r = transitionReply('release', await repo.release(pool, { id, reason: String(b?.reason ?? 'released'), orderId: b?.order_id }));
    soldOutUntil.delete(`${r.store_id}:${r.product_id}`);
    return r;
  });

  app.get('/internal/reservations/:id', async (req) => {
    const r = await repo.getReservation(pool, (req.params as any).id);
    if (!r) throw notFound('reservation not found');
    return r;
  });

  app.post('/internal/seed', async (req) => {
    const b = req.body as any;
    const stock = Number(b?.stock);
    if (!b?.store_id || !b?.product_id || !Number.isInteger(stock) || stock < 0) throw badRequest('store_id, product_id, stock required');
    const row = await repo.seed(pool, {
      storeId: String(b.store_id),
      productId: String(b.product_id),
      stock,
      pricePaise: Number(b.price_paise ?? 49900),
      name: String(b.name ?? `Festival item ${b.product_id}`),
      isFlash: b.is_flash !== false,
      lat: b.lat !== undefined ? Number(b.lat) : undefined,
      lng: b.lng !== undefined ? Number(b.lng) : undefined,
    });
    soldOutUntil.delete(`${row.store_id}:${row.product_id}`);
    log.info({ event: 'stock_seeded', store_id: row.store_id, product_id: row.product_id, stock }, 'stock seeded');
    return row;
  });

  app.get('/internal/stock/:storeId/:productId', async (req) => {
    const { storeId, productId } = req.params as any;
    const a = await repo.audit(pool, storeId, productId);
    if (!a) throw notFound('unknown store/product');
    return { store_id: storeId, product_id: productId, ...a };
  });

  app.get('/internal/events', async (req) => {
    const q = req.query as any;
    const rows = await repo.eventsAfter(pool, Number(q.after_id ?? 0), Math.min(5000, Number(q.limit ?? 1000)));
    return { events: rows.map((r) => ({ log_id: r.id, ...r.envelope })), next_after_id: rows.length ? rows[rows.length - 1].id : Number(q.after_id ?? 0) };
  });

  // ---- background: TTL sweeper + outbox relay
  let sweeping = true;
  const sweep = async () => {
    while (sweeping) {
      try {
        const n = await repo.sweepExpired(pool);
        if (n) {
          expired.inc(n);
          log.info({ event: 'reservations_expired', count: n }, 'expired reservations released');
          soldOutUntil.clear();
        }
        bulkheadGauge.set(bulkhead.stats().queued);
        if (n === 200) continue;
      } catch (e: any) {
        log.error({ event: 'sweeper_error', err: e.message }, 'ttl sweeper failed');
      }
      await new Promise((r) => setTimeout(r, config.inventory.sweepIntervalMs));
    }
  };
  sweep();
  const relay = startOutboxRelay({ pool, schema: 'inventory', log, metrics });

  await app.listen({ port: config.ports.inventory, host: '0.0.0.0' });
  log.info({ port: config.ports.inventory }, 'inventory service listening');
  return {
    kit,
    stop: async () => {
      sweeping = false;
      await relay.stop();
      await app.close();
    },
  };
}
