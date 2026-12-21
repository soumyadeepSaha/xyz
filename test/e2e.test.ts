/**
 * End-to-end: boots every service in-process on test ports against real Postgres + Redis and exercises
 * the public contract: zero oversell through the gateway, saga happy path, decline -> compensation,
 * provider outage -> timeout -> compensation, late success -> refund, idempotency, webhook security.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createHmac, randomUUID } from 'node:crypto';

Object.assign(process.env, {
  EVAL_ENABLED: 'true', PORT_GATEWAY: '18080', PORT_CATALOG: '18081', PORT_INVENTORY: '18082', PORT_CHECKOUT: '18083', PORT_PAYMENT: '18084', PORT_OPS: '18085', PORT_NOTIFICATION: '18086',
  INVENTORY_URL: 'http://127.0.0.1:18082', CHECKOUT_URL: 'http://127.0.0.1:18083', CATALOG_URL: 'http://127.0.0.1:18081', PAYMENT_URL: 'http://127.0.0.1:18084', OPS_URL: 'http://127.0.0.1:18085',
  PUBLIC_WEBHOOK_URL: 'http://127.0.0.1:18080/api/payments/webhook', PAYMENT_TIMEOUT_SEC: '3', RECOVERY_INTERVAL_MS: '300', PAYMENT_DECLINE_RATE: '0', PAYMENT_DROP_RATE: '0.3', PAYMENT_DUPLICATE_RATE: '0.5',
  PAYMENT_MIN_DELAY_MS: '50', PAYMENT_MAX_DELAY_MS: '300', USER_RATE_PER_SEC: '1000', USER_BURST: '1000',
});

const B = 'http://127.0.0.1:18080';
const stops: Array<() => Promise<unknown>> = [];
const json = { 'content-type': 'application/json' };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function post(path: string, body: unknown, headers: Record<string, string> = {}) {
  const r = await fetch(B + path, { method: 'POST', headers: { ...json, ...headers }, body: JSON.stringify(body) });
  return { status: r.status, body: (await r.json().catch(() => ({}))) as any, headers: r.headers };
}
async function setup(stock: number, users: number) {
  const store = `e2e-${randomUUID().slice(0, 6)}`;
  const r = await post('/api/eval/setup', { store_id: store, product_id: 'p', stock, users });
  expect(r.status).toBe(200);
  return { store, users: r.body.users as { id: string; token: string }[] };
}
const auth = (t: string) => ({ authorization: `Bearer ${t}` });
async function waitOrder(id: string, token: string, until: (s: string) => boolean, ms = 15_000) {
  const end = Date.now() + ms;
  let last: any;
  while (Date.now() < end) {
    last = await (await fetch(`${B}/api/orders/${id}?include=saga`, { headers: auth(token) })).json();
    if (until(last.status)) return last;
    await sleep(150);
  }
  return last;
}
async function payKnobs(k: Record<string, unknown>) {
  await fetch('http://127.0.0.1:18084/v1/admin/config', { method: 'POST', headers: { ...json, authorization: 'Bearer sk_test_blinkut' }, body: JSON.stringify(k) });
}
const stats = async (store: string) => (await (await fetch(`${B}/api/eval/stats?store_id=${store}&product_id=p`)).json()) as any;

beforeAll(async () => {
  const { migrate } = await import('../src/db/migrate.js');
  const { getPool } = await import('../src/lib/db.js');
  await migrate(getPool('migrate', 2));
  for (const m of [
    async () => (await import('../src/services/payment-mock/index.js')).startPaymentMock(),
    async () => (await import('../src/services/inventory/index.js')).startInventory(),
    async () => (await import('../src/services/catalog/index.js')).startCatalog(),
    async () => (await import('../src/services/checkout/index.js')).startCheckout(),
    async () => (await import('../src/services/notification/index.js')).startNotification(),
    async () => (await import('../src/services/gateway/index.js')).startGateway(),
  ]) stops.push((await m()).stop);
});
afterAll(async () => {
  for (const s of stops.reverse()) await s().catch(() => undefined);
  const { closePools } = await import('../src/lib/db.js');
  const { closeRedis } = await import('../src/lib/redis.js');
  await closePools();
  await closeRedis();
});

describe('contract + zero oversell through the gateway', () => {
  it('600 concurrent reserves from 600 users for 40 units: exactly 40 x 200, the rest 409/429, no oversell', async () => {
    const { store, users } = await setup(40, 600);
    const res = await Promise.all(users.map((u) => post('/api/cart/reserve', { store_id: store, product_id: 'p', qty: 1 }, auth(u.token))));
    const ok = res.filter((r) => r.status === 200);
    expect(ok.length).toBe(40);
    expect(ok.every((r) => typeof r.body.reservation_id === 'string')).toBe(true);
    expect(res.every((r) => [200, 409, 429].includes(r.status))).toBe(true);
    for (const r of res.filter((x) => x.status === 429)) expect(r.headers.get('retry-after')).toBeTruthy();
    const s = await stats(store);
    expect(s.oversold).toBe(0);
    expect(s.invariant_ok).toBe(true);
  });

  it('rejects unauthenticated reserve and unknown products', async () => {
    expect((await post('/api/cart/reserve', { store_id: 'x', product_id: 'y', qty: 1 })).status).toBe(401);
    const { users } = await setup(1, 1);
    expect((await post('/api/cart/reserve', { store_id: 'nope', product_id: 'nope', qty: 1 }, auth(users[0].token))).status).toBe(404);
  });

  it('catalog read model reflects stock within seconds', async () => {
    const { store, users } = await setup(5, 2);
    await post('/api/cart/reserve', { store_id: store, product_id: 'p', qty: 2 }, auth(users[0].token));
    let available = -1;
    for (let i = 0; i < 40 && available !== 3; i++) {
      await sleep(100);
      const c = (await (await fetch(`${B}/api/stores/${store}/products`)).json()) as any;
      available = c.products?.[0]?.available ?? -1;
    }
    expect(available).toBe(3);
  });
});

describe('checkout saga', () => {
  it('happy path: reserve -> checkout -> CONFIRMED; same key replays the same order; concurrent dup keys -> one order', async () => {
    await payKnobs({ declineRate: 0, outage: false });
    const { store, users } = await setup(5, 1);
    const t = users[0].token;
    const rid = (await post('/api/cart/reserve', { store_id: store, product_id: 'p', qty: 1 }, auth(t))).body.reservation_id;
    const key = randomUUID();
    const [a, b, c] = await Promise.all([1, 2, 3].map(() => post('/api/checkout', { reservation_id: rid }, { ...auth(t), 'idempotency-key': key })));
    expect([a, b, c].filter((x) => x.status === 200).length).toBeGreaterThanOrEqual(1);
    const ids = new Set([a, b, c].filter((x) => x.status === 200).map((x) => x.body.id));
    expect(ids.size).toBe(1);
    const other = await post('/api/checkout', { reservation_id: rid }, { ...auth(t), 'idempotency-key': randomUUID() });
    expect(other.body.id).toBe([...ids][0]);
    const o = await waitOrder([...ids][0], t, (s) => s === 'CONFIRMED');
    expect(o.status).toBe('CONFIRMED');
    const s = await stats(store);
    expect(s.sold).toBe(1);
    expect(s.invariant_ok).toBe(true);
  });

  it('declined payment -> FAILED and the reservation is released (compensation)', async () => {
    await payKnobs({ declineRate: 1 });
    const { store, users } = await setup(3, 1);
    const t = users[0].token;
    const rid = (await post('/api/cart/reserve', { store_id: store, product_id: 'p', qty: 2 }, auth(t))).body.reservation_id;
    const o = await post('/api/checkout', { reservation_id: rid }, { ...auth(t), 'idempotency-key': randomUUID() });
    const done = await waitOrder(o.body.id, t, (s) => s !== 'PENDING_PAYMENT');
    await payKnobs({ declineRate: 0 });
    expect(done.status).toBe('FAILED');
    expect(done.saga.some((x: any) => x.step === 'release_reservation')).toBe(true);
    const s = await stats(store);
    expect(s.available).toBe(3);
    expect(s.sold).toBe(0);
  });

  it('provider outage -> payment never completes -> timeout -> EXPIRED + stock released; late success -> REFUNDED', async () => {
    await payKnobs({ outage: true });
    const { store, users } = await setup(2, 1);
    const t = users[0].token;
    const rid = (await post('/api/cart/reserve', { store_id: store, product_id: 'p', qty: 1 }, auth(t))).body.reservation_id;
    const o = await post('/api/checkout', { reservation_id: rid }, { ...auth(t), 'idempotency-key': randomUUID() });
    expect(o.status).toBe(200);
    expect(o.body.status).toBe('PENDING_PAYMENT');
    const done = await waitOrder(o.body.id, t, (s) => s !== 'PENDING_PAYMENT', 20_000);
    await payKnobs({ outage: false });
    expect(done.status).toBe('EXPIRED');
    expect((await stats(store)).available).toBe(2);

    // a late, validly signed success for the expired order must not confirm it: it is refunded instead
    const body = JSON.stringify({ id: `evt_${randomUUID()}`, type: 'payment.succeeded', data: { order_id: o.body.id, amount_paise: o.body.amount_paise } });
    const ts = Math.floor(Date.now() / 1000);
    const sig = createHmac('sha256', 'whsec_aiopen_r2_test').update(`${ts}.${body}`).digest('hex');
    const w = await fetch(`${B}/api/payments/webhook`, { method: 'POST', headers: { ...json, 'x-signature': `t=${ts},v1=${sig}` }, body });
    const wb = (await w.json()) as any;
    expect(w.status).toBe(200);
    expect(wb.outcome).toBe('refunded');
    expect((await stats(store)).sold).toBe(0);
  });

  it('webhook security: bad signature 400, stale timestamp 400, duplicate event id is a no-op', async () => {
    const body = JSON.stringify({ id: 'evt_dupe_test_' + randomUUID(), type: 'payment.failed', data: { order_id: randomUUID() } });
    const ts = Math.floor(Date.now() / 1000);
    const good = createHmac('sha256', 'whsec_aiopen_r2_test').update(`${ts}.${body}`).digest('hex');
    const send = (sig: string) => fetch(`${B}/api/payments/webhook`, { method: 'POST', headers: { ...json, 'x-signature': sig }, body });
    expect((await send(`t=${ts},v1=${'0'.repeat(64)}`)).status).toBe(400);
    const old = ts - 3600;
    expect((await send(`t=${old},v1=${createHmac('sha256', 'whsec_aiopen_r2_test').update(`${old}.${body}`).digest('hex')}`)).status).toBe(400);
    expect((await send(`t=${ts},v1=${good}`)).status).toBe(200);
    const dup = (await (await send(`t=${ts},v1=${good}`)).json()) as any;
    expect(dup.outcome).toBe('duplicate');
  });
});
