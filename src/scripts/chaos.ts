/**
 * G1 chaos test: kill a consumer mid-flow and show recovery.
 *
 *   npm run chaos            (needs Postgres + Redis; the app may or may not be running)
 *
 * 1. seeds a fresh SKU and starts producing inventory events (reserve/release) through the real outbox + relay;
 * 2. consumer worker A (separate process, its own consumer group) processes them slowly;
 * 3. A is SIGKILLed mid-flow -> its in-flight messages stay un-acked in the stream's PEL;
 * 4. worker B starts, acquires the expired partition leases, XAUTOCLAIMs A's pending messages, continues;
 * 5. verifies every produced event was applied (0 lost) and reports duplicates (at-least-once) and recovery time.
 */
import { spawn, ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { getPool, closePools } from '../lib/db.js';
import { getRedis, closeRedis } from '../lib/redis.js';
import { migrate } from '../db/migrate.js';
import { startOutboxRelay, allStreams } from '../lib/events.js';
import { createLogger } from '../lib/logger.js';
import { Metrics } from '../lib/metrics.js';
import * as inv from '../services/inventory/repo.js';

const run = randomUUID().slice(0, 8);
const group = `chaos-${run}`;
const store = `chaos-${run}`;
const product = 'lamp';
const pool = getPool('chaos', 30);
const r = getRedis('chaos');
const log = createLogger('chaos');
const say = (m: string) => console.log(`[chaos ${new Date().toISOString().slice(11, 23)}] ${m}`);

const spawnWorker = (name: string): ChildProcess => {
  const c = spawn(process.execPath, ['--import', 'tsx', 'src/scripts/consumer-worker.ts'], {
    env: { ...process.env, GROUP: group, RUN: run, SLOW_MS: '8', OPS_LOG_SHIP: 'false', LOG_LEVEL: 'warn', PARTITION_LEASE_MS: process.env.PARTITION_LEASE_MS ?? '3000' },
    stdio: 'inherit',
  });
  say(`worker ${name} started (pid ${c.pid})`);
  return c;
};
const applied = async () => Number(await r.scard(`chaos:${run}:applied`));
const pending = async () => {
  let n = 0;
  for (const s of allStreams('inventory')) {
    const x = (await r.xpending(s, group).catch(() => [0])) as any[];
    n += Number(x[0] ?? 0);
  }
  return n;
};

async function main() {
  await migrate(pool);
  // Create the group at the current tail so the workers only see this run's events.
  for (const s of allStreams('inventory')) await r.xgroup('CREATE', s, group, '$', 'MKSTREAM').catch(() => undefined);
  const relay = startOutboxRelay({ pool, schema: 'inventory', log, metrics: new Metrics('chaos') });
  await inv.seed(pool, { storeId: store, productId: product, stock: 400, pricePaise: 100, name: 'Chaos lamp', isFlash: true });

  const a = spawnWorker('A');
  // produce ~1200 events over a few seconds
  const producing = (async () => {
    for (let wave = 0; wave < 10; wave++) {
      const res = await Promise.all(Array.from({ length: 80 }, (_, i) => inv.reserve(pool, { storeId: store, productId: product, qty: 1, userId: `c${wave}-${i}`, ttlSec: 60 })));
      await Promise.all(res.filter((x) => x.kind === 'ok').slice(0, 40).map((x: any) => inv.release(pool, { id: x.reservation.id, reason: 'chaos' })));
      await new Promise((res2) => setTimeout(res2, 300));
    }
  })();

  // wait until A is mid-flow, then kill -9
  while ((await applied()) < 250) await new Promise((res) => setTimeout(res, 50));
  const appliedAtKill = await applied();
  a.kill('SIGKILL');
  const killedAt = Date.now();
  await new Promise((res) => setTimeout(res, 200));
  say(`SIGKILLed worker A after it applied ${appliedAtKill} events; un-acked in PEL: ${await pending()}`);

  await producing;
  const { rows } = await pool.query(`SELECT count(*)::int AS n FROM inventory.outbox WHERE partition_key = $1`, [`${store}:${product}`]);
  const produced = rows[0].n;
  say(`producer finished: ${produced} events committed to the outbox`);

  const b = spawnWorker('B');
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    if ((await applied()) >= produced && (await pending()) === 0) break;
    await new Promise((res) => setTimeout(res, 200));
  }
  const final = await applied();
  const deliveries = Number(await r.get(`chaos:${run}:deliveries`));
  const byPid = await r.hgetall(`chaos:${run}:by_pid`);
  const audit = await inv.audit(pool, store, product);
  const ok = final === produced && (await pending()) === 0;
  say(`RESULT ${ok ? 'PASS' : 'FAIL'}: produced=${produced} applied=${final} lost=${produced - final} duplicates(redelivered)=${deliveries - final} pending=${await pending()} recovery_ms=${Date.now() - killedAt} by_pid=${JSON.stringify(byPid)} inventory_invariant_ok=${audit?.invariant_ok}`);
  b.kill('SIGTERM');
  await relay.stop();
  for (const s of allStreams('inventory')) await r.xgroup('DESTROY', s, group).catch(() => undefined);
  await r.del(`chaos:${run}:applied`, `chaos:${run}:deliveries`, `chaos:${run}:by_pid`);
  await closePools();
  await closeRedis();
  process.exit(ok ? 0 : 1);
}
main();
