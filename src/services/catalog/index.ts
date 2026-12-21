import { createService, callService } from '../../lib/http.js';
import { getPool, tx } from '../../lib/db.js';
import { getRedis } from '../../lib/redis.js';
import { config } from '../../lib/config.js';
import { badRequest } from '../../lib/errors.js';
import { startConsumer, EventEnvelope, allStreams } from '../../lib/events.js';
import { applyInventoryEvent, CONSUMER } from './projector.js';

const CACHE_TTL_SEC = 30;
const L1_TTL_MS = Number(process.env.CATALOG_L1_TTL_MS ?? 250);
const STALE_MAX_MS = 5 * 60_000;
const INVALIDATION_CHANNEL = 'catalog:invalidate';
export const soldOutKey = (s: string, p: string) => `soldout:${s}:${p}`;
const cacheKey = (store: string) => `catalog:v1:store:${store}`;

/**
 * Catalog / read service (CQRS read side).
 *  - Projection: consumes inventory events into catalog.product_view (ordered per product, idempotent).
 *  - Reads: L1 in-process (250 ms, single-flight) -> L2 Redis (invalidated by events) -> Postgres read model.
 *  - Never calls inventory on the read path, so a slow/down inventory cannot take the catalog down;
 *    if its own DB is slow it serves the last good copy (stale-if-error) and says so in `x-cache`.
 */
export async function startCatalog(opts: { consumer?: boolean } = {}) {
  const kit = createService('catalog', { internalAuth: true });
  const { app, log, metrics } = kit;
  const pool = getPool('catalog', 20);
  const redis = getRedis('catalog');
  const sub = getRedis('catalog-sub');
  const cacheHits = metrics.counter('catalog_cache_total', 'Catalog cache lookups', ['layer', 'result']);
  const projectionLag = metrics.gauge('catalog_projection_version_lag', 'Last applied event age (s)');

  const l1 = new Map<string, { at: number; body: any }>();
  const inflight = new Map<string, Promise<any>>();

  // Cross-replica L1 invalidation.
  sub.subscribe(INVALIDATION_CHANNEL).catch(() => undefined);
  sub.on('message', (_ch, store) => l1.delete(store));

  const loadFromDb = async (storeId: string) => {
    const { rows } = await pool.query(
      `SELECT product_id, name, price_paise, is_flash, total, available, reserved, sold, version, updated_at
         FROM catalog.product_view WHERE store_id = $1 ORDER BY product_id`,
      [storeId],
    );
    return {
      store_id: storeId,
      products: rows.map((r) => ({
        product_id: r.product_id,
        name: r.name,
        price_paise: r.price_paise,
        is_flash: r.is_flash,
        available: r.available,
        in_stock: r.available > 0,
        stock_version: r.version,
        updated_at: r.updated_at,
      })),
      as_of: new Date().toISOString(),
    };
  };

  const getStoreProducts = async (storeId: string): Promise<{ body: any; layer: string }> => {
    const hit = l1.get(storeId);
    if (hit && Date.now() - hit.at < L1_TTL_MS) {
      cacheHits.inc({ layer: 'l1', result: 'hit' });
      return { body: hit.body, layer: 'l1' };
    }
    let p = inflight.get(storeId);
    if (!p) {
      p = (async () => {
        try {
          const cached = await redis.get(cacheKey(storeId));
          if (cached) {
            cacheHits.inc({ layer: 'l2', result: 'hit' });
            const body = JSON.parse(cached);
            l1.set(storeId, { at: Date.now(), body });
            return { body, layer: 'l2' };
          }
        } catch {
          cacheHits.inc({ layer: 'l2', result: 'error' });
        }
        cacheHits.inc({ layer: 'l2', result: 'miss' });
        const body = await Promise.race([
          loadFromDb(storeId),
          new Promise<never>((_, rej) => setTimeout(() => rej(new Error('read model timeout')), 800)),
        ]);
        l1.set(storeId, { at: Date.now(), body });
        redis.set(cacheKey(storeId), JSON.stringify(body), 'EX', CACHE_TTL_SEC).catch(() => undefined);
        return { body, layer: 'db' };
      })().finally(() => inflight.delete(storeId));
      inflight.set(storeId, p);
    }
    try {
      return await p;
    } catch (e: any) {
      if (hit && Date.now() - hit.at < STALE_MAX_MS) {
        cacheHits.inc({ layer: 'stale', result: 'hit' });
        log.warn({ event: 'catalog_stale_served', store_id: storeId, err: e.message }, 'serving stale catalog');
        return { body: hit.body, layer: 'stale' };
      }
      throw e;
    }
  };

  app.get('/internal/stores/:storeId/products', async (req, reply) => {
    const { storeId } = req.params as any;
    if (!storeId) throw badRequest('storeId required');
    const r = await getStoreProducts(storeId);
    reply.header('x-cache', r.layer);
    reply.header('cache-control', 'public, max-age=1');
    return r.body;
  });

  app.get('/internal/stores/:storeId/restock-suggestions', async (req) => {
    const { storeId } = req.params as any;
    const windowMin = Math.max(1, Math.min(240, Number((req.query as any).window_min ?? 15)));
    const coverMin = Math.max(5, Math.min(24 * 60, Number((req.query as any).cover_min ?? 60)));
    const { rows } = await pool.query(
      `SELECT v.product_id, v.name, v.available, v.total, v.sold,
              COALESCE(SUM(b.units) FILTER (WHERE b.minute >= now() - make_interval(mins => $2)), 0)::int AS sold_window
         FROM catalog.product_view v
         LEFT JOIN catalog.sales_buckets b ON b.store_id = v.store_id AND b.product_id = v.product_id
        WHERE v.store_id = $1
        GROUP BY v.product_id, v.name, v.available, v.total, v.sold`,
      [storeId, windowMin],
    );
    const suggestions = rows.map((r) => {
      const velocity = r.sold_window / windowMin; // units per minute
      const minutesToStockout = velocity > 0 ? r.available / velocity : null;
      const restockQty = Math.max(0, Math.ceil(velocity * coverMin - r.available));
      const urgency = minutesToStockout === null ? 'none' : minutesToStockout < 10 ? 'critical' : minutesToStockout < 30 ? 'high' : minutesToStockout < coverMin ? 'medium' : 'low';
      return { product_id: r.product_id, name: r.name, available: r.available, velocity_per_min: Number(velocity.toFixed(2)), minutes_to_stockout: minutesToStockout === null ? null : Number(minutesToStockout.toFixed(1)), suggested_restock_qty: restockQty, urgency };
    }).sort((a, b) => (a.minutes_to_stockout ?? Infinity) - (b.minutes_to_stockout ?? Infinity));
    return { store_id: storeId, window_min: windowMin, cover_min: coverMin, suggestions };
  });

  const afterApply = async (t: { store_id: string; product_id: string; available: number }) => {
    // Cache invalidation is driven by the same events that change the read model.
    const p = redis.pipeline();
    p.del(cacheKey(t.store_id));
    if (t.available <= 0) p.set(soldOutKey(t.store_id, t.product_id), '1', 'PX', 2000);
    else p.del(soldOutKey(t.store_id, t.product_id));
    p.publish(INVALIDATION_CHANNEL, t.store_id);
    await p.exec();
    l1.delete(t.store_id);
  };

  const handle = async (ev: EventEnvelope) => {
    const touched = await tx(pool, (c) => applyInventoryEvent(c, ev));
    if (touched) await afterApply(touched);
    projectionLag.set((Date.now() - Date.parse(ev.occurred_at)) / 1000);
  };

  /**
   * Replay: rebuild the read model from the inventory event log in ONE transaction.
   * Readers keep seeing the old model (MVCC) until the rebuilt one commits atomically.
   */
  app.post('/internal/admin/rebuild', async () => {
    const started = Date.now();
    let applied = 0;
    const touchedStores = new Set<string>();
    await tx(pool, async (c) => {
      await c.query(`DELETE FROM catalog.product_view`);
      await c.query(`DELETE FROM catalog.sales_buckets`);
      await c.query(`DELETE FROM catalog.processed_events WHERE consumer = $1`, [CONSUMER]);
      let after = 0;
      for (;;) {
        const r = await callService<any>('catalog', 'inventory', 'GET', `/internal/events?after_id=${after}&limit=2000`, undefined, { timeoutMs: 15_000 });
        if (r.status !== 200) throw new Error(`event log read failed: ${r.status}`);
        for (const ev of r.body.events) {
          const t = await applyInventoryEvent(c, ev);
          if (t) touchedStores.add(t.store_id);
          applied++;
        }
        if (r.body.events.length < 2000) break;
        after = r.body.next_after_id;
      }
    });
    for (const s of touchedStores) await redis.del(cacheKey(s));
    l1.clear();
    log.info({ event: 'read_model_rebuilt', applied, ms: Date.now() - started }, 'catalog read model rebuilt from event log');
    return { applied, stores: touchedStores.size, ms: Date.now() - started };
  });

  /** Replay from the broker: rewind this consumer group to the start of every retained stream. */
  app.post('/internal/admin/rewind', async () => {
    for (const s of allStreams('inventory')) await redis.xgroup('SETID', s, CONSUMER, '0').catch(() => undefined);
    return { rewound: true };
  });

  const consumer = opts.consumer === false ? undefined : startConsumer({ group: CONSUMER, topic: 'inventory', log, metrics, handler: handle });

  await app.listen({ port: config.ports.catalog, host: '0.0.0.0' });
  log.info({ port: config.ports.catalog }, 'catalog service listening');
  return {
    kit,
    consumer,
    stop: async () => {
      await consumer?.stop();
      await app.close();
    },
  };
}
