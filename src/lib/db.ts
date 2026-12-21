import pg from 'pg';
import { config } from './config.js';

const pools = new Map<string, pg.Pool>();

// bigint -> number (counts/ids are well within 2^53 for this domain)
pg.types.setTypeParser(20, (v) => Number(v));
pg.types.setTypeParser(1700, (v) => Number(v));

/** One pool per service; each service owns its own schema (database-per-service, logically). */
export function getPool(service: string, max = 20): pg.Pool {
  let p = pools.get(service);
  if (!p) {
    p = new pg.Pool({
      connectionString: config.databaseUrl,
      max,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
      statement_timeout: 5_000,
      application_name: service,
    });
    p.on('error', () => undefined);
    pools.set(service, p);
  }
  return p;
}

export type Tx = pg.PoolClient;

export async function tx<T>(pool: pg.Pool, fn: (c: Tx) => Promise<T>, isolation = 'READ COMMITTED'): Promise<T> {
  const c = await pool.connect();
  try {
    await c.query(`BEGIN ISOLATION LEVEL ${isolation}`);
    const r = await fn(c);
    await c.query('COMMIT');
    return r;
  } catch (e) {
    await c.query('ROLLBACK').catch(() => undefined);
    throw e;
  } finally {
    c.release();
  }
}

export async function closePools() {
  await Promise.all([...pools.values()].map((p) => p.end().catch(() => undefined)));
  pools.clear();
}
