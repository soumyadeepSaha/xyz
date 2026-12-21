import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { getPool, closePools, tx } from '../src/lib/db.js';
import { migrate } from '../src/db/migrate.js';
import { applyInventoryEvent } from '../src/services/catalog/projector.js';
import { makeEvent } from '../src/lib/events.js';
import { randomUUID } from 'node:crypto';

const pool = getPool('projector-test', 10);
beforeAll(async () => { await migrate(pool); });
afterAll(async () => { await closePools(); });

const ev = (store: string, version: number, available: number, type = 'inventory.stock.reserved') =>
  makeEvent({ type, producer: 'inventory', aggregate_type: 'stock', aggregate_id: `${store}:p`, partition_key: `${store}:p`, sequence: version,
    payload: { store_id: store, product_id: 'p', total: 10, available, reserved: 10 - available, sold: 0, version, qty: 1, name: 'P', price_paise: 10 } });

describe('catalog projector', () => {
  it('is idempotent and order-safe (duplicates + out-of-order never move the view backwards)', async () => {
    const store = `s-${randomUUID().slice(0, 6)}`;
    const e1 = ev(store, 1, 10, 'inventory.stock.seeded');
    const e2 = ev(store, 2, 9), e3 = ev(store, 3, 8), e4 = ev(store, 4, 7);
    for (const e of [e1, e3, e2, e2, e4, e3, e1]) await tx(pool, (c) => applyInventoryEvent(c, e));
    const { rows } = await pool.query(`SELECT available, version FROM catalog.product_view WHERE store_id = $1`, [store]);
    expect(rows[0]).toEqual({ available: 7, version: 4 });
  });

  it('sales buckets are not double counted on redelivery', async () => {
    const store = `s-${randomUUID().slice(0, 6)}`;
    await tx(pool, (c) => applyInventoryEvent(c, ev(store, 1, 10, 'inventory.stock.seeded')));
    const sold = ev(store, 2, 9, 'inventory.stock.sold');
    for (let i = 0; i < 3; i++) await tx(pool, (c) => applyInventoryEvent(c, sold));
    const { rows } = await pool.query(`SELECT sum(units)::int AS u FROM catalog.sales_buckets WHERE store_id = $1`, [store]);
    expect(rows[0].u).toBe(1);
  });
});
