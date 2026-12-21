import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { getPool, closePools } from '../src/lib/db.js';
import { migrate } from '../src/db/migrate.js';
import * as repo from '../src/services/inventory/repo.js';
import { randomUUID } from 'node:crypto';

const pool = getPool('inventory-test', 50);
const store = `test-store-${randomUUID().slice(0, 8)}`;

beforeAll(async () => { await migrate(pool); });
afterAll(async () => { await closePools(); });

describe('inventory: zero oversell under concurrency', () => {
  it('3000 concurrent reserves against 250 units => exactly 250 succeed, invariants hold', async () => {
    const product = 'hot-1';
    await repo.seed(pool, { storeId: store, productId: product, stock: 250, pricePaise: 100, name: 'Hot', isFlash: true });
    const results = await Promise.all(
      Array.from({ length: 3000 }, (_, i) => repo.reserve(pool, { storeId: store, productId: product, qty: 1, userId: `u${i}`, ttlSec: 60 })),
    );
    const ok = results.filter((r) => r.kind === 'ok').length;
    const soldOut = results.filter((r) => r.kind === 'sold_out').length;
    expect(ok).toBe(250);
    expect(soldOut).toBe(2750);
    const a = await repo.audit(pool, store, product);
    expect(a!.available).toBe(0);
    expect(a!.reserved).toBe(250);
    expect(a!.oversold).toBe(0);
    expect(a!.invariant_ok).toBe(true);
  });

  it('multi-unit reservations never exceed stock (qty 1..3 mixed)', async () => {
    const product = 'hot-2';
    await repo.seed(pool, { storeId: store, productId: product, stock: 100, pricePaise: 100, name: 'Hot2', isFlash: true });
    const results = await Promise.all(
      Array.from({ length: 1000 }, (_, i) => repo.reserve(pool, { storeId: store, productId: product, qty: (i % 3) + 1, userId: `u${i}`, ttlSec: 60 })),
    );
    const units = results.reduce((s, r, i) => s + (r.kind === 'ok' ? (i % 3) + 1 : 0), 0);
    expect(units).toBeLessThanOrEqual(100);
    const a = await repo.audit(pool, store, product);
    expect(a!.reserved).toBe(units);
    expect(a!.invariant_ok).toBe(true);
  });

  it('confirm/release races: each reservation ends in exactly one terminal state', async () => {
    const product = 'hot-3';
    await repo.seed(pool, { storeId: store, productId: product, stock: 50, pricePaise: 100, name: 'Hot3', isFlash: true });
    const res = await Promise.all(Array.from({ length: 50 }, (_, i) => repo.reserve(pool, { storeId: store, productId: product, qty: 1, userId: `u${i}`, ttlSec: 60 })));
    const ids = res.map((r) => (r as any).reservation.id as string);
    // Fire confirm and release concurrently for every reservation, twice each (duplicates).
    await Promise.all(ids.flatMap((id) => {
      const order = randomUUID();
      return [
        repo.confirm(pool, { id, orderId: order }), repo.confirm(pool, { id, orderId: order }),
        repo.release(pool, { id, reason: 'race' }), repo.release(pool, { id, reason: 'race' }),
      ];
    }));
    const a = await repo.audit(pool, store, product);
    expect(a!.invariant_ok).toBe(true);
    expect(a!.reserved).toBe(0);
    expect(a!.sold + a!.available).toBe(50);
  });

  it('idempotent reserve: same (user, key) returns the same reservation and decrements once', async () => {
    const product = 'hot-4';
    await repo.seed(pool, { storeId: store, productId: product, stock: 10, pricePaise: 100, name: 'Hot4', isFlash: true });
    const key = `k-${randomUUID()}`;
    const rs = await Promise.all(Array.from({ length: 5 }, () => repo.reserve(pool, { storeId: store, productId: product, qty: 1, userId: 'same', ttlSec: 60, idemKey: key }).catch((e) => e)));
    const ids = new Set(rs.filter((r: any) => r.kind === 'ok').map((r: any) => r.reservation.id));
    expect(ids.size).toBe(1);
    const a = await repo.audit(pool, store, product);
    expect(a!.reserved).toBe(1);
  });

  it('TTL sweeper expires overdue reservations and returns stock; expired cannot be confirmed', async () => {
    const product = 'hot-5';
    await repo.seed(pool, { storeId: store, productId: product, stock: 5, pricePaise: 100, name: 'Hot5', isFlash: true });
    const r = await repo.reserve(pool, { storeId: store, productId: product, qty: 2, userId: 'x', ttlSec: 0.2 });
    expect(r.kind).toBe('ok');
    await new Promise((res) => setTimeout(res, 400));
    while ((await repo.sweepExpired(pool)) > 0);
    const a = await repo.audit(pool, store, product);
    expect(a!.available).toBe(5);
    const c = await repo.confirm(pool, { id: (r as any).reservation.id, orderId: randomUUID() });
    expect(c.kind).toBe('conflict');
  });

  it('hold extends the TTL and binds the reservation to one order', async () => {
    const product = 'hot-6';
    await repo.seed(pool, { storeId: store, productId: product, stock: 5, pricePaise: 100, name: 'Hot6', isFlash: true });
    const r: any = await repo.reserve(pool, { storeId: store, productId: product, qty: 1, userId: 'h', ttlSec: 60 });
    const o1 = randomUUID();
    expect((await repo.hold(pool, { id: r.reservation.id, orderId: o1, userId: 'h', holdSec: 120 })).kind).toBe('ok');
    expect((await repo.hold(pool, { id: r.reservation.id, orderId: o1, userId: 'h', holdSec: 120 })).kind).toBe('ok');
    expect((await repo.hold(pool, { id: r.reservation.id, orderId: randomUUID(), userId: 'h', holdSec: 120 })).kind).toBe('conflict');
    expect((await repo.hold(pool, { id: r.reservation.id, orderId: o1, userId: 'someone-else', holdSec: 120 })).kind).toBe('not_found');
  });
});
