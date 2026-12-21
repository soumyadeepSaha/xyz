import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { readFileSync, readdirSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import Ajv2020 from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';
import { getPool, closePools } from '../src/lib/db.js';
import { migrate } from '../src/db/migrate.js';
import * as repo from '../src/services/inventory/repo.js';

const pool = getPool('contracts-test', 5);
const ajv = new (Ajv2020 as any)({ strict: false, allErrors: true });
(addFormats as any)(ajv);
for (const f of readdirSync('contracts/events')) ajv.addSchema(JSON.parse(readFileSync(`contracts/events/${f}`, 'utf8')), f);

beforeAll(async () => { await migrate(pool); });
afterAll(async () => { await closePools(); });

describe('event contracts', () => {
  it('every inventory event actually emitted validates against its documented JSON schema', async () => {
    const store = `contract-${randomUUID().slice(0, 6)}`;
    await repo.seed(pool, { storeId: store, productId: 'p', stock: 5, pricePaise: 100, name: 'P', isFlash: true });
    const a: any = await repo.reserve(pool, { storeId: store, productId: 'p', qty: 1, userId: 'u', ttlSec: 60 });
    const b: any = await repo.reserve(pool, { storeId: store, productId: 'p', qty: 1, userId: 'u', ttlSec: 0.01 });
    await repo.confirm(pool, { id: a.reservation.id, orderId: randomUUID() });
    const c: any = await repo.reserve(pool, { storeId: store, productId: 'p', qty: 1, userId: 'u', ttlSec: 60 });
    await repo.release(pool, { id: c.reservation.id, reason: 'payment_failed' });
    for (let i = 0; i < 20 && (await repo.getReservation(pool, b.reservation.id))!.status !== 'EXPIRED'; i++) {
      await new Promise((r) => setTimeout(r, 100));
      await repo.sweepExpired(pool);
    }
    const { rows } = await pool.query(`SELECT envelope FROM inventory.outbox WHERE partition_key = $1 ORDER BY id`, [`${store}:p`]);
    const types = rows.map((r) => r.envelope.type);
    expect(types).toEqual(expect.arrayContaining(['inventory.stock.seeded', 'inventory.stock.reserved', 'inventory.stock.sold', 'inventory.stock.released', 'inventory.stock.expired']));
    for (const { envelope } of rows) {
      const validate = ajv.getSchema(`${envelope.type}.schema.json`);
      expect(validate, envelope.type).toBeTruthy();
      const ok = validate(envelope);
      expect(ok, `${envelope.type}: ${JSON.stringify(validate.errors)}`).toBe(true);
    }
    // sequences are strictly increasing per aggregate
    const seq = rows.map((r) => r.envelope.sequence);
    expect([...seq].sort((x, y) => x - y)).toEqual(seq);
    expect(new Set(seq).size).toBe(seq.length);
  });
});
