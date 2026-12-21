import type { Tx } from '../../lib/db.js';
import { firstTime, EventEnvelope } from '../../lib/events.js';

export const CONSUMER = 'catalog';

/**
 * Applies one inventory event to the read model. Safe under duplicates and reordering:
 *  - `processed_events` dedupes by event_id (needed for non-idempotent side effects like sales buckets);
 *  - every row update is guarded by `version < new_version`, so an older event can never overwrite a newer image.
 * Returns the (store, product, available) touched, or undefined when it was a duplicate.
 */
export async function applyInventoryEvent(c: Tx, ev: EventEnvelope): Promise<{ store_id: string; product_id: string; available: number } | undefined> {
  if (!ev.type.startsWith('inventory.stock.')) return undefined;
  if (!(await firstTime(c, 'catalog', CONSUMER, ev.event_id))) return undefined;
  const p = ev.payload;

  if (ev.type === 'inventory.stock.seeded') {
    await c.query(
      `INSERT INTO catalog.products (product_id, name, price_paise, is_flash) VALUES ($1,$2,$3,$4)
       ON CONFLICT (product_id) DO UPDATE SET name = EXCLUDED.name, price_paise = EXCLUDED.price_paise, is_flash = EXCLUDED.is_flash`,
      [p.product_id, p.name ?? p.product_id, p.price_paise ?? 0, p.is_flash ?? true],
    );
  }

  await c.query(
    `INSERT INTO catalog.product_view AS v (store_id, product_id, name, price_paise, is_flash, total, available, reserved, sold, version, updated_at)
     SELECT $1, $2, COALESCE(pr.name, $2), COALESCE(pr.price_paise, 0), COALESCE(pr.is_flash, true), $3, $4, $5, $6, $7, now()
       FROM (SELECT 1) one LEFT JOIN catalog.products pr ON pr.product_id = $2
     ON CONFLICT (store_id, product_id) DO UPDATE
        SET total = EXCLUDED.total, available = EXCLUDED.available, reserved = EXCLUDED.reserved, sold = EXCLUDED.sold,
            version = EXCLUDED.version, updated_at = now(),
            name = EXCLUDED.name, price_paise = EXCLUDED.price_paise, is_flash = EXCLUDED.is_flash
      WHERE v.version < EXCLUDED.version`,
    [p.store_id, p.product_id, p.total, p.available, p.reserved, p.sold, p.version],
  );

  if (ev.type === 'inventory.stock.sold') {
    await c.query(
      `INSERT INTO catalog.sales_buckets (store_id, product_id, minute, units) VALUES ($1,$2,date_trunc('minute', $3::timestamptz),$4)
       ON CONFLICT (store_id, product_id, minute) DO UPDATE SET units = catalog.sales_buckets.units + EXCLUDED.units`,
      [p.store_id, p.product_id, ev.occurred_at, p.qty ?? 1],
    );
  }
  return { store_id: p.store_id, product_id: p.product_id, available: p.available };
}
