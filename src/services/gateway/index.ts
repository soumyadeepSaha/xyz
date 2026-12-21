import { readFileSync, existsSync } from 'node:fs';
import { createService, callService, sendResult, UpstreamError, breaker, trackUpstream } from '../../lib/http.js';
import { getRedis } from '../../lib/redis.js';
import { config } from '../../lib/config.js';
import { issueUserToken, verifyUserToken, UserClaims } from '../../lib/auth.js';
import { AppError, badRequest, forbidden, notFound, tooMany, unauthorized } from '../../lib/errors.js';
import { als, newId } from '../../lib/context.js';
import { Limiter } from './limits.js';

declare module 'fastify' {
  interface FastifyRequest {
    user?: UserClaims;
  }
}

/**
 * Edge/API gateway: the only public entry point.
 * Order of defences on the hot path (cheapest first):
 *   in-flight cap (local) -> JWT -> per-user token bucket (Redis) -> sold-out fast path (Redis)
 *   -> waiting room for flash SKUs (Redis, FIFO) -> circuit breaker -> inventory (per-SKU bulkhead, then the DB).
 * Every shed returns 429 + Retry-After so well-behaved clients back off instead of hammering.
 */
export async function startGateway() {
  const kit = createService('gateway', { bodyLimit: 128 * 1024 });
  const { app, log, metrics } = kit;
  const redis = getRedis('gateway');
  const limiter = new Limiter(redis);
  trackUpstream(metrics);
  const shed = metrics.counter('gateway_shed_total', 'Requests shed by the gateway', ['reason']);
  const inflightGauge = metrics.gauge('gateway_inflight', 'In-flight requests');
  const wrGauge = metrics.counter('waiting_room_total', 'Waiting room decisions', ['result']);
  let inflight = 0;

  const lastGoodCatalog = new Map<string, any>();

  // ---- global backpressure: cap concurrent work in this gateway process
  app.addHook('onRequest', async (req) => {
    if (req.url.startsWith('/health') || req.url.startsWith('/metrics')) return;
    if (inflight >= config.gateway.maxInFlight) {
      shed.inc({ reason: 'inflight_cap' });
      throw tooMany(1, 'overloaded', { reason: 'gateway in-flight cap reached' });
    }
    inflight++;
    inflightGauge.set(inflight);
  });
  app.addHook('onResponse', async (req) => {
    if (req.url.startsWith('/health') || req.url.startsWith('/metrics')) return;
    inflight = Math.max(0, inflight - 1);
  });

  const authenticate = async (req: any) => {
    const h = req.headers.authorization as string | undefined;
    if (!h?.startsWith('Bearer ')) throw unauthorized('missing bearer token');
    try {
      req.user = await verifyUserToken(h.slice(7));
    } catch {
      throw unauthorized('invalid or expired token');
    }
    const store = als.getStore();
    if (store) store.userId = req.user.sub;
  };

  const rateLimit = async (key: string, rate: number, burst: number, reason: string) => {
    try {
      const r = await limiter.take(key, rate, burst);
      if (!r.allowed) {
        shed.inc({ reason });
        throw tooMany(r.retryAfter, 'rate_limited', { scope: reason });
      }
    } catch (e) {
      if (e instanceof AppError) throw e;
      log.warn({ event: 'rate_limiter_unavailable', err: (e as Error).message }, 'rate limiter fail-open');
    }
  };

  const upstream = async (fn: () => Promise<any>, target: string) => {
    try {
      return await fn();
    } catch (e) {
      if (e instanceof UpstreamError) {
        shed.inc({ reason: `${target}_${e.reason}` });
        log.error({ event: 'upstream_failure', target, reason: e.reason, err: e.message }, `upstream ${target} ${e.reason}`);
        // Shed with Retry-After rather than surfacing 5xx: the client should back off and retry.
        throw e.reason === 'circuit_open' ? tooMany(2, 'shedding_load', { upstream: target }) : new AppError(503, `${target}_unavailable`, `${target} unavailable`, { 'Retry-After': '1' });
      }
      throw e;
    }
  };

  // ------------------------------------------------------------ catalog (public browse)
  app.get('/api/stores/:storeId/products', async (req, reply) => {
    await rateLimit(`ip:${req.ip}`, config.gateway.ipRps, config.gateway.ipBurst, 'ip');
    const { storeId } = req.params as any;
    try {
      const r = await callService('gateway', 'catalog', 'GET', `/internal/stores/${encodeURIComponent(storeId)}/products`, undefined, { timeoutMs: 1500, log });
      if (r.status === 200) lastGoodCatalog.set(storeId, r.body);
      if (r.headers['x-cache']) reply.header('x-cache', r.headers['x-cache'] as string);
      return sendResult(reply, r);
    } catch (e) {
      const stale = lastGoodCatalog.get(storeId);
      if (stale) {
        reply.header('x-cache', 'gateway-stale');
        shed.inc({ reason: 'catalog_stale' });
        return stale;
      }
      throw e instanceof UpstreamError ? new AppError(503, 'catalog_unavailable', 'catalog unavailable', { 'Retry-After': '1' }) : e;
    }
  });

  app.get('/api/stores/:storeId/restock-suggestions', async (req, reply) => {
    await authenticate(req);
    const { storeId } = req.params as any;
    const q = new URLSearchParams(req.query as any).toString();
    return sendResult(reply, await upstream(() => callService('gateway', 'catalog', 'GET', `/internal/stores/${encodeURIComponent(storeId)}/restock-suggestions${q ? `?${q}` : ''}`, undefined, { log }), 'catalog'));
  });

  // ------------------------------------------------------------ reserve
  const flashCache = new Map<string, { flash: boolean; at: number }>();
  const isFlash = async (productId: string) => {
    const c = flashCache.get(productId);
    if (c && Date.now() - c.at < 5000) return c.flash;
    let flash = true;
    try {
      flash = (await redis.sismember('flash:products:off', productId)) === 0;
    } catch {
      /* default: treat as flash (safer) */
    }
    flashCache.set(productId, { flash, at: Date.now() });
    return flash;
  };

  app.post('/api/cart/reserve', async (req, reply) => {
    await authenticate(req);
    const user = req.user!.sub;
    const b = (req.body ?? {}) as any;
    const storeId = b.store_id !== undefined ? String(b.store_id) : '';
    const productId = b.product_id !== undefined ? String(b.product_id) : '';
    const qty = b.qty === undefined ? 1 : Number(b.qty);
    if (!storeId || !productId) throw badRequest('store_id and product_id are required');
    if (!Number.isInteger(qty) || qty < 1 || qty > 10) throw badRequest('qty must be an integer between 1 and 10');
    const sku = `${storeId}:${productId}`;

    // One Redis round-trip: sold-out fast path -> per-user rate limit -> FIFO waiting room (flash SKUs).
    try {
      const d = await limiter.edge(sku, user, await isFlash(productId), config.gateway.userRps, config.gateway.userBurst, config.gateway.flashAdmitPerSec, config.gateway.flashAdmitBurst);
      if (d.kind === 'soldout') {
        shed.inc({ reason: 'sold_out_fast_path' });
        throw new AppError(409, 'sold_out', 'product is sold out at this store', {}, { store_id: storeId, product_id: productId, available: 0 });
      }
      if (d.kind === 'rate') {
        shed.inc({ reason: 'user' });
        throw tooMany(d.retryAfter, 'rate_limited', { scope: 'user' });
      }
      if (d.kind === 'queue') {
        wrGauge.inc({ result: 'queued' });
        shed.inc({ reason: 'waiting_room' });
        reply.header('x-waiting-room-position', String(d.position));
        throw tooMany(Math.max(1, d.retryAfter), 'waiting_room', { position: d.position, ticket: d.ticket, eta_sec: Math.ceil(d.retryAfter) });
      }
      wrGauge.inc({ result: 'admitted' });
    } catch (e) {
      if (e instanceof AppError) throw e;
      log.warn({ event: 'edge_admission_unavailable', err: (e as Error).message }, 'edge admission fail-open (inventory bulkhead still protects the DB)');
    }
    if (breaker('inventory').isOpen()) {
      shed.inc({ reason: 'inventory_circuit_open' });
      throw tooMany(2, 'shedding_load', { upstream: 'inventory' });
    }
    const idem = req.headers['idempotency-key'] as string | undefined;
    const r = await upstream(() => callService('gateway', 'inventory', 'POST', '/internal/reservations', { store_id: storeId, product_id: productId, qty }, { userId: user, log, headers: idem ? { 'idempotency-key': idem } : {} }), 'inventory');
    if (r.status === 201) r.status = 200;
    return sendResult(reply, r);
  });

  app.post('/api/cart/reserve-nearest', async (req, reply) => {
    await authenticate(req);
    const user = req.user!.sub;
    await rateLimit(`user:${user}:reserve`, config.gateway.userRps, config.gateway.userBurst, 'user');
    const b = (req.body ?? {}) as any;
    if (!b.product_id || b.lat === undefined || b.lng === undefined) throw badRequest('product_id, lat, lng required');
    const r = await upstream(() => callService('gateway', 'inventory', 'POST', '/internal/reservations/nearest', { product_id: String(b.product_id), qty: Number(b.qty ?? 1), lat: Number(b.lat), lng: Number(b.lng) }, { userId: user, log }), 'inventory');
    if (r.status === 201) r.status = 200;
    return sendResult(reply, r);
  });

  app.get('/api/waiting-room/:storeId/:productId', async (req) => {
    await authenticate(req);
    const { storeId, productId } = req.params as any;
    const a = await limiter.admit(`${storeId}:${productId}`, req.user!.sub, config.gateway.flashAdmitPerSec, config.gateway.flashAdmitBurst, true);
    return { store_id: storeId, product_id: productId, in_queue: a.ticket > 0, position: a.position, eta_sec: Math.ceil(a.retryAfter), admitted: a.admitted };
  });

  // ------------------------------------------------------------ checkout + orders
  app.post('/api/checkout', async (req, reply) => {
    await authenticate(req);
    const user = req.user!.sub;
    await rateLimit(`user:${user}:checkout`, config.gateway.userRps, config.gateway.userBurst, 'user');
    const key = req.headers['idempotency-key'] as string | undefined;
    if (!key) throw badRequest('Idempotency-Key header is required');
    const r = await upstream(() => callService('gateway', 'checkout', 'POST', '/internal/checkout', req.body ?? {}, { userId: user, log, timeoutMs: 8000, headers: { 'idempotency-key': key } }), 'checkout');
    if (r.status === 201) r.status = 200;
    if (r.headers['idempotent-replayed']) reply.header('idempotent-replayed', 'true');
    return sendResult(reply, r);
  });

  app.get('/api/orders/:id', async (req, reply) => {
    await authenticate(req);
    const q = (req.query as any)?.include === 'saga' ? '?include=saga' : '';
    const r = await upstream(() => callService('gateway', 'checkout', 'GET', `/internal/orders/${encodeURIComponent((req.params as any).id)}${q}`, undefined, { userId: req.user!.sub, log }), 'checkout');
    return sendResult(reply, r);
  });

  // ------------------------------------------------------------ payment webhook (provider -> us)
  app.post('/api/payments/webhook', async (req, reply) => {
    await rateLimit(`ip:${req.ip}:webhook`, 2000, 4000, 'webhook_ip');
    const sig = req.headers['x-signature'] as string | undefined;
    if (!sig) throw new AppError(400, 'invalid_signature', 'missing X-Signature');
    const r = await upstream(() => callService('gateway', 'checkout', 'POST', '/internal/payments/webhook', undefined, { rawBody: req.rawBody ?? '', headers: { 'x-signature': sig }, log, timeoutMs: 10_000, lane: 'webhook' }), 'checkout');
    return sendResult(reply, r);
  });

  // ------------------------------------------------------------ auth (demo) + eval hooks
  app.post('/api/auth/token', async (req) => {
    if (!config.evalEnabled && process.env.DEMO_LOGIN !== 'true') throw notFound();
    const b = (req.body ?? {}) as any;
    const userId = String(b.user_id ?? `user_${newId().slice(0, 8)}`);
    return { user_id: userId, token: await issueUserToken(userId, b.role === 'admin' ? 'admin' : 'customer') };
  });

  app.post('/api/eval/setup', async (req) => {
    if (!config.evalEnabled) throw notFound();
    const b = (req.body ?? {}) as any;
    const storeId = b.store_id !== undefined ? String(b.store_id) : '';
    const productId = b.product_id !== undefined ? String(b.product_id) : '';
    const stock = Number(b.stock);
    const users = Math.min(20_000, Math.max(0, Number(b.users ?? 0)));
    if (!storeId || !productId || !Number.isInteger(stock) || stock < 0) throw badRequest('store_id, product_id, stock required');
    const r = await callService('eval', 'inventory', 'POST', '/internal/seed', { store_id: storeId, product_id: productId, stock, price_paise: b.price_paise, name: b.name, is_flash: b.is_flash, lat: b.lat, lng: b.lng }, { log, timeoutMs: 10_000 });
    if (r.status !== 200) throw new AppError(r.status, 'seed_failed', JSON.stringify(r.body));
    // Fresh test run: clear fast-path/sold-out hints and the SKU's waiting room.
    const sku = `${storeId}:${productId}`;
    await redis.del(`soldout:${sku}`, `wr:${sku}:seq`, `wr:${sku}:served`, `wr:${sku}:ts`).catch(() => undefined);
    if (b.is_flash === false) await redis.sadd('flash:products:off', productId).catch(() => undefined);
    else await redis.srem('flash:products:off', productId).catch(() => undefined);
    flashCache.delete(productId);
    const run = newId().slice(0, 8);
    const out = await Promise.all(Array.from({ length: users }, async (_, i) => {
      const id = `u_${run}_${i + 1}`;
      return { id, token: await issueUserToken(id) };
    }));
    log.info({ event: 'eval_setup', store_id: storeId, product_id: productId, stock, users, ship: true }, 'eval setup complete');
    return { store_id: storeId, product_id: productId, stock, users: out };
  });

  app.get('/api/eval/stats', async (req, reply) => {
    if (!config.evalEnabled) throw notFound();
    const q = req.query as any;
    if (!q.store_id || !q.product_id) throw badRequest('store_id and product_id required');
    const r = await callService('eval', 'inventory', 'GET', `/internal/stock/${encodeURIComponent(q.store_id)}/${encodeURIComponent(q.product_id)}`, undefined, { log });
    return sendResult(reply, r);
  });

  // ------------------------------------------------------------ ops copilot (proxied)
  const opsGuard = (req: any) => {
    const tok = process.env.OPS_TOKEN;
    if (tok && req.headers['x-ops-token'] !== tok && (req.query as any)?.token !== tok) throw forbidden('ops token required');
  };
  app.post('/api/ops/ask', async (req, reply) => {
    opsGuard(req);
    return sendResult(reply, await upstream(() => callService('gateway', 'ops-copilot', 'POST', '/internal/ask', req.body ?? {}, { log, timeoutMs: 60_000 }), 'ops-copilot'));
  });
  app.get('/api/ops/summary', async (req, reply) => {
    opsGuard(req);
    const q = new URLSearchParams(req.query as any).toString();
    return sendResult(reply, await upstream(() => callService('gateway', 'ops-copilot', 'GET', `/internal/summary${q ? `?${q}` : ''}`, undefined, { log }), 'ops-copilot'));
  });

  // ------------------------------------------------------------ docs
  const spec = ['contracts/openapi.yaml', '../contracts/openapi.yaml'].find((p) => existsSync(p));
  app.get('/api/openapi.yaml', async (_req, reply) => {
    if (!spec) throw notFound();
    reply.header('content-type', 'text/yaml');
    return readFileSync(spec, 'utf8');
  });
  app.get('/docs', async (_req, reply) => {
    reply.header('content-type', 'text/html');
    return `<!doctype html><html><head><title>Blinkut API</title><link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"></head><body><div id="ui"></div><script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script><script>SwaggerUIBundle({url:'/api/openapi.yaml',dom_id:'#ui'})</script></body></html>`;
  });
  app.get('/', async () => ({ service: 'blinkut-flash-sale', docs: '/docs', openapi: '/api/openapi.yaml', dashboard: `${config.urls.ops.replace('127.0.0.1', 'localhost')}/dashboard` }));

  await app.listen({ port: config.ports.gateway, host: '0.0.0.0' });
  log.info({ port: config.ports.gateway, eval_enabled: config.evalEnabled }, 'gateway listening');
  return { kit, stop: () => app.close() };
}
