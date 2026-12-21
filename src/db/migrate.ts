import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import pg from 'pg';

const here = path.dirname(fileURLToPath(import.meta.url));

/** Applies schema.sql under a cluster-wide advisory lock (safe with N replicas booting at once). */
export async function migrate(pool: pg.Pool) {
  const candidates = [path.join(here, 'schema.sql'), path.join(here, '../../src/db/schema.sql')];
  const file = candidates.find((f) => { try { readFileSync(f); return true; } catch { return false; } })!;
  const sql = readFileSync(file, 'utf8');
  const c = await pool.connect();
  try {
    await c.query('SELECT pg_advisory_lock(424242)');
    await c.query(sql);
  } finally {
    await c.query('SELECT pg_advisory_unlock(424242)').catch(() => undefined);
    c.release();
  }
}
