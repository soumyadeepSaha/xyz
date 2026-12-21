import pg from 'pg';

/** Tests run against an isolated database (blinkut_test) and Redis DB 1, so a running dev stack can't interfere. */
export default async function () {
  const url = new URL(process.env.TEST_DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/blinkut_test');
  const admin = new pg.Client({ connectionString: url.toString().replace(url.pathname, '/postgres') });
  await admin.connect();
  const exists = await admin.query('SELECT 1 FROM pg_database WHERE datname = $1', [url.pathname.slice(1)]);
  if (!exists.rowCount) await admin.query(`CREATE DATABASE ${url.pathname.slice(1)}`);
  await admin.end();
}
