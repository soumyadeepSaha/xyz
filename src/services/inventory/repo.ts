import pg from 'pg';
import { newId, correlationId } from '../../lib/context.js';
import { appendOutbox, makeEvent, EventEnvelope } from '../../lib/events.js';
import { tx, Tx } from '../../lib/db.js';

export interface StockRow {
  store_id: string;
  product_id: string;
  total: number;
  available: number;
  reserved: number;
  sold: number;
  version: number;
  price_paise: number;
  is_flash: boolean;
}

export interface Reservation {
  id: string;
  store_id: string;
  product_id: string;
  user_id: string;
  qty: number;
  status: 'ACTIVE' | 'HELD' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
  order_id: string | null;
  expires_at: Date;
}

const PRODUCER = 'inventory';
const skuKey = (s: string, p: string) => `${s}:${p}`;

function stockEvent(type: string, row: StockRow, extra: Record<string, unknown> = {}): EventEnvelope {
  return makeEvent({
    type,
    producer: PRODUCER,
    aggregate_type: 'stock',
    aggregate_id: skuKey(row.store_id, row.product_id),
    partition_key: skuKey(row.store_id, row.product_id),
    sequence: Number(row.version),
    payload: {
      store_id: row.store_id,
      product_id: row.product_id,
      total: row.total,
      available: row.available,
      reserved: row.reserved,
      sold: row.sold,
      version: Number(row.version),
      ...extra,
    },
  });
}

export type ReserveResult =
  | { kind: 'ok'; reservation: { id: string; expires_at: Date }; stock: StockRow; replayed?: boolean }
  | { kind: 'sold_out'; available: number }
  | { kind: 'unknown_sku' };

/**
 * THE hot path. One SQL statement, one round-trip, atomic:
 *   1. conditional decrement (row lock held only for this statement),
 *   2. reservation insert,
 *   3. outbox insert (event payload carries the post-image + version).
 * If stock is insufficient the UPDATE matches 0 rows and nothing else happens.
 * Concurrent reservers serialize on the row lock and each re-evaluates `available >= qty`
 * against the latest committed value (READ COMMITTED re-check) — this is what makes oversell impossible.
 */
export async function reserve(pool: pg.Pool, a: { storeId: string; productId: string; qty: number; userId: string; ttlSec: number; idemKey?: string }): Promise<ReserveResult> {
  const reservationId = newId();
  const ev = makeEvent({
    type: 'inventory.stock.reserved',
    producer: PRODUCER,
    aggregate_type: 'stock',
    aggregate_id: skuKey(a.storeId, a.productId),
    partition_key: skuKey(a.storeId, a.productId),
    sequence: 0,
    payload: { reservation_id: reservationId, qty: a.qty, user_id: a.userId, store_id: a.storeId, product_id: a.productId },
  });
  try {
    const { rows } = await pool.query(
      `WITH s AS (
         UPDATE inventory.stock
            SET available = available - $3, reserved = reserved + $3, version = version + 1, updated_at = now()
          WHERE store_id = $1 AND product_id = $2 AND available >= $3
          RETURNING store_id, product_id, total, available, reserved, sold, version, price_paise, is_flash
       ), r AS (
         INSERT INTO inventory.reservations (id, store_id, product_id, user_id, qty, status, expires_at, idempotency_key)
         SELECT $4, store_id, product_id, $5, $3, 'ACTIVE', now() + make_interval(secs => $6), $7 FROM s
         RETURNING id, expires_at
       ), o AS (
         INSERT INTO inventory.outbox (event_id, topic, partition_key, envelope)
         SELECT $8, 'inventory', $9,
                $10::jsonb || jsonb_build_object('sequence', s.version,
                  'payload', ($11::jsonb || jsonb_build_object('total', s.total, 'available', s.available, 'reserved', s.reserved,
                                                               'sold', s.sold, 'version', s.version, 'expires_at', r.expires_at)))
           FROM s, r
         RETURNING id
       )
       SELECT s.*, r.id AS reservation_id, r.expires_at FROM s, r, o`,
      [a.storeId, a.productId, a.qty, reservationId, a.userId, a.ttlSec, a.idemKey ?? null, ev.event_id, ev.partition_key, JSON.stringify({ ...ev, payload: undefined }), JSON.stringify(ev.payload)],
    );
    if (rows.length) {
      const row = rows[0];
      return { kind: 'ok', reservation: { id: row.reservation_id, expires_at: row.expires_at }, stock: row };
    }
  } catch (e: any) {
    // Same (user, Idempotency-Key) retried: the whole statement rolled back; return the original reservation.
    if (e.code === '23505' && a.idemKey) {
      const { rows } = await pool.query(`SELECT * FROM inventory.reservations WHERE user_id = $1 AND idempotency_key = $2`, [a.userId, a.idemKey]);
      if (rows[0]) {
        const st = await getStock(pool, rows[0].store_id, rows[0].product_id);
        return { kind: 'ok', reservation: { id: rows[0].id, expires_at: rows[0].expires_at }, stock: st!, replayed: true };
      }
    }
    throw e;
  }
  const st = await pool.query(`SELECT available FROM inventory.stock WHERE store_id = $1 AND product_id = $2`, [a.storeId, a.productId]);
  if (!st.rows.length) return { kind: 'unknown_sku' };
  return { kind: 'sold_out', available: st.rows[0].available };
}

export async function getStock(pool: pg.Pool | Tx, storeId: string, productId: string): Promise<StockRow | undefined> {
  const { rows } = await pool.query(`SELECT * FROM inventory.stock WHERE store_id = $1 AND product_id = $2`, [storeId, productId]);
  return rows[0];
}

export async function getReservation(pool: pg.Pool | Tx, id: string): Promise<Reservation | undefined> {
  const { rows } = await pool.query(`SELECT * FROM inventory.reservations WHERE id = $1`, [id]);
  return rows[0];
}

export type TransitionResult = { kind: 'ok'; reservation: Reservation; price_paise: number; idempotent?: boolean } | { kind: 'not_found' } | { kind: 'conflict'; status: string; reason: string };

/** ACTIVE -> HELD for the payment window. Extends expiry so the sweeper cannot pull stock mid-payment. */
export async function hold(pool: pg.Pool, a: { id: string; orderId: string; userId?: string; holdSec: number }): Promise<TransitionResult> {
  const { rows } = await pool.query(
    `UPDATE inventory.reservations r
        SET status = 'HELD', order_id = $2, expires_at = GREATEST(r.expires_at, now() + make_interval(secs => $4)), updated_at = now()
      WHERE r.id = $1 AND ($3::text IS NULL OR r.user_id = $3)
        AND ((r.status = 'ACTIVE' AND r.expires_at > now()) OR (r.status = 'HELD' AND r.order_id = $2))
      RETURNING r.*, (SELECT price_paise FROM inventory.stock s WHERE s.store_id = r.store_id AND s.product_id = r.product_id) AS price_paise`,
    [a.id, a.orderId, a.userId ?? null, a.holdSec],
  );
  if (rows[0]) return { kind: 'ok', reservation: rows[0], price_paise: rows[0].price_paise };
  const r = await getReservation(pool, a.id);
  if (!r || (a.userId && r.user_id !== a.userId)) return { kind: 'not_found' };
  if (r.status === 'CONFIRMED' && r.order_id === a.orderId) {
    const st = await getStock(pool, r.store_id, r.product_id);
    return { kind: 'ok', reservation: r, price_paise: st?.price_paise ?? 0, idempotent: true };
  }
  const reason = r.status === 'ACTIVE' ? 'reservation_expired' : r.status === 'HELD' ? 'reservation_held_by_other_order' : `reservation_${r.status.toLowerCase()}`;
  return { kind: 'conflict', status: r.status, reason };
}

/**
 * Reservation transition + stock move + outbox event in ONE statement (data-modifying CTE).
 * The hot stock row is locked only for the duration of this statement — not across client round-trips —
 * which is what keeps confirm/release from serialising behind each other on a flash SKU.
 */
async function transitionStmt(q: pg.Pool | Tx, a: { id: string; orderId?: string | null; to: 'CONFIRMED' | 'RELEASED' | 'EXPIRED'; reason?: string }) {
  const sell = a.to === 'CONFIRMED';
  const ev = makeEvent({
    type: sell ? 'inventory.stock.sold' : a.to === 'EXPIRED' ? 'inventory.stock.expired' : 'inventory.stock.released',
    producer: PRODUCER, aggregate_type: 'stock', aggregate_id: '', partition_key: '', sequence: 0, payload: {},
  });
  const { rows } = await q.query(
    `WITH r AS (
       UPDATE inventory.reservations
          SET status = $2, order_id = CASE WHEN $2 = 'CONFIRMED' THEN COALESCE(order_id, $3::uuid) ELSE order_id END, updated_at = now()
        WHERE id = $1 AND status IN ('ACTIVE','HELD') AND ($3::uuid IS NULL OR order_id IS NULL OR order_id = $3::uuid)
        RETURNING id, store_id, product_id, qty, user_id, order_id
     ), s AS (
       UPDATE inventory.stock st
          SET available = st.available + CASE WHEN $2 = 'CONFIRMED' THEN 0 ELSE r.qty END,
              reserved  = st.reserved - r.qty,
              sold      = st.sold + CASE WHEN $2 = 'CONFIRMED' THEN r.qty ELSE 0 END,
              version   = st.version + 1, updated_at = now()
         FROM r WHERE st.store_id = r.store_id AND st.product_id = r.product_id
        RETURNING st.store_id, st.product_id, st.total, st.available, st.reserved, st.sold, st.version, st.price_paise
     ), o AS (
       INSERT INTO inventory.outbox (event_id, topic, partition_key, envelope)
       SELECT $4, 'inventory', s.store_id || ':' || s.product_id,
              $5::jsonb || jsonb_build_object(
                'aggregate_id', s.store_id || ':' || s.product_id, 'partition_key', s.store_id || ':' || s.product_id, 'sequence', s.version,
                'payload', jsonb_build_object('store_id', s.store_id, 'product_id', s.product_id, 'total', s.total, 'available', s.available,
                  'reserved', s.reserved, 'sold', s.sold, 'version', s.version, 'reservation_id', r.id, 'order_id', r.order_id,
                  'qty', r.qty, 'user_id', r.user_id, 'reason', $6::text))
         FROM s, r
       RETURNING id
     )
     SELECT r.*, s.price_paise FROM r, s, o`,
    [a.id, a.to, a.orderId ?? null, ev.event_id, JSON.stringify({ ...ev, payload: undefined, aggregate_id: undefined, partition_key: undefined, sequence: undefined }), a.reason ?? null],
  );
  return rows[0] as (Reservation & { price_paise: number }) | undefined;
}

/**
 * HELD/ACTIVE -> CONFIRMED: reserved units become sold. Allowed even if the clock passed expires_at,
 * as long as the sweeper has not released the units yet — correctness is defined by state, not wall clock.
 */
export async function confirm(pool: pg.Pool, a: { id: string; orderId: string }): Promise<TransitionResult> {
  const r = await transitionStmt(pool, { id: a.id, orderId: a.orderId, to: 'CONFIRMED' });
  if (r) return { kind: 'ok', reservation: r, price_paise: r.price_paise };
  const cur = await getReservation(pool, a.id);
  if (!cur) return { kind: 'not_found' };
  if (cur.status === 'CONFIRMED' && cur.order_id === a.orderId) return { kind: 'ok', reservation: cur, price_paise: 0, idempotent: true };
  return { kind: 'conflict', status: cur.status, reason: `reservation_${cur.status.toLowerCase()}` };
}

/** ACTIVE/HELD -> RELEASED|EXPIRED: units go back to available. Idempotent. */
export async function release(pool: pg.Pool, a: { id: string; reason: string; expired?: boolean; orderId?: string }): Promise<TransitionResult> {
  return releaseIn(pool, a);
}

async function releaseIn(c: pg.Pool | Tx, a: { id: string; reason: string; expired?: boolean; orderId?: string }): Promise<TransitionResult> {
  const r = await transitionStmt(c, { id: a.id, orderId: a.orderId, to: a.expired ? 'EXPIRED' : 'RELEASED', reason: a.reason });
  if (r) return { kind: 'ok', reservation: r, price_paise: r.price_paise };
  const cur = await getReservation(c, a.id);
  if (!cur) return { kind: 'not_found' };
  if (cur.status === 'RELEASED' || cur.status === 'EXPIRED') return { kind: 'ok', reservation: cur, price_paise: 0, idempotent: true };
  return { kind: 'conflict', status: cur.status, reason: `reservation_${cur.status.toLowerCase()}` };
}

/** TTL sweeper: expires overdue reservations in small batches; SKIP LOCKED lets N replicas sweep concurrently. */
export async function sweepExpired(pool: pg.Pool, batch = 200): Promise<number> {
  return tx(pool, async (c) => {
    const { rows } = await c.query(
      `SELECT id FROM inventory.reservations WHERE status IN ('ACTIVE','HELD') AND expires_at < now()
        ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED`,
      [batch],
    );
    for (const r of rows) await releaseIn(c, { id: r.id, reason: 'ttl_expired', expired: true });
    return rows.length;
  });
}

export async function seed(pool: pg.Pool, a: { storeId: string; productId: string; stock: number; pricePaise: number; name: string; isFlash: boolean; lat?: number; lng?: number }) {
  return tx(pool, async (c) => {
    await c.query(
      `INSERT INTO inventory.stores (id, name, lat, lng) VALUES ($1, $1, $2, $3)
       ON CONFLICT (id) DO UPDATE SET lat = COALESCE($4, inventory.stores.lat), lng = COALESCE($5, inventory.stores.lng)`,
      [a.storeId, a.lat ?? 0, a.lng ?? 0, a.lat ?? null, a.lng ?? null],
    );
    // Releasing old holds keeps the conservation invariant true across a reseed.
    await c.query(`UPDATE inventory.reservations SET status = 'RELEASED', updated_at = now() WHERE store_id = $1 AND product_id = $2 AND status IN ('ACTIVE','HELD')`, [a.storeId, a.productId]);
    const { rows } = await c.query(
      `INSERT INTO inventory.stock (store_id, product_id, total, available, reserved, sold, version, price_paise, is_flash)
       VALUES ($1,$2,$3,$3,0,0,1,$4,$5)
       ON CONFLICT (store_id, product_id) DO UPDATE
         SET total = $3, available = $3, reserved = 0, sold = 0, version = inventory.stock.version + 1,
             price_paise = $4, is_flash = $5, updated_at = now()
       RETURNING *`,
      [a.storeId, a.productId, a.stock, a.pricePaise, a.isFlash],
    );
    await appendOutbox(c, 'inventory', 'inventory', stockEvent('inventory.stock.seeded', rows[0], { name: a.name, price_paise: a.pricePaise, is_flash: a.isFlash }));
    return rows[0] as StockRow;
  });
}

/** Invariant audit used by tests, the load test and /api/eval/stats. */
export async function audit(pool: pg.Pool, storeId: string, productId: string) {
  const { rows } = await pool.query(
    `SELECT s.total, s.available, s.reserved, s.sold, s.version,
            COALESCE(SUM(r.qty) FILTER (WHERE r.status IN ('ACTIVE','HELD')), 0)::int AS open_qty,
            COALESCE(SUM(r.qty) FILTER (WHERE r.status = 'CONFIRMED'), 0)::int AS confirmed_qty,
            COUNT(r.*) FILTER (WHERE r.status = 'CONFIRMED')::int AS confirmed_reservations
       FROM inventory.stock s
       LEFT JOIN inventory.reservations r ON r.store_id = s.store_id AND r.product_id = s.product_id
      WHERE s.store_id = $1 AND s.product_id = $2
      GROUP BY s.store_id, s.product_id`,
    [storeId, productId],
  );
  const a = rows[0];
  if (!a) return undefined;
  return {
    ...a,
    oversold: Math.max(0, a.sold - a.total, a.confirmed_qty - a.total),
    invariant_ok: a.available + a.reserved + a.sold === a.total && a.reserved === a.open_qty && a.sold === a.confirmed_qty && a.available >= 0,
  };
}

export async function nearestStores(pool: pg.Pool, a: { productId: string; qty: number; lat: number; lng: number; limit?: number }) {
  // Haversine distance in km; fine for 500 stores (index on product_id where available > 0 keeps it cheap).
  const { rows } = await pool.query(
    `SELECT s.store_id, s.available, st.lat, st.lng,
            6371 * 2 * asin(sqrt(power(sin(radians(st.lat - $3) / 2), 2) + cos(radians($3)) * cos(radians(st.lat)) * power(sin(radians(st.lng - $4) / 2), 2))) AS distance_km
       FROM inventory.stock s JOIN inventory.stores st ON st.id = s.store_id
      WHERE s.product_id = $1 AND s.available >= $2
      ORDER BY distance_km ASC
      LIMIT $5`,
    [a.productId, a.qty, a.lat, a.lng, a.limit ?? 5],
  );
  return rows as { store_id: string; available: number; distance_km: number }[];
}

export async function eventsAfter(pool: pg.Pool, afterId: number, limit: number) {
  const { rows } = await pool.query(`SELECT id, envelope FROM inventory.outbox WHERE id > $1 ORDER BY id LIMIT $2`, [afterId, limit]);
  return rows as { id: number; envelope: EventEnvelope }[];
}

export { correlationId };
