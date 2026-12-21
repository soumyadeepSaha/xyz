import { config } from './lib/config.js';
import { getPool, closePools } from './lib/db.js';
import { closeRedis } from './lib/redis.js';
import { migrate } from './db/migrate.js';
import { createLogger, flushLogs } from './lib/logger.js';

/**
 * One image, many services. SERVICE selects which one this process runs:
 *   gateway | inventory | checkout | catalog | payment-mock | notification | ops-copilot | all
 * `all` runs every service in one process on separate ports (cheap single-box deploys and local dev);
 * in Kubernetes/compose each service is its own deployment with SERVICE set.
 */
const log = createLogger('main');
const wanted = (process.env.SERVICE ?? 'all').split(',').map((s) => s.trim());
const has = (s: string) => wanted.includes('all') || wanted.includes(s);

async function main() {
  await migrate(getPool('migrate', 2));
  const started: { stop: () => Promise<unknown> }[] = [];
  if (has('payment-mock')) started.push(await (await import('./services/payment-mock/index.js')).startPaymentMock());
  if (has('inventory')) started.push(await (await import('./services/inventory/index.js')).startInventory());
  if (has('catalog')) started.push(await (await import('./services/catalog/index.js')).startCatalog());
  if (has('checkout')) started.push(await (await import('./services/checkout/index.js')).startCheckout());
  if (has('notification')) started.push(await (await import('./services/notification/index.js')).startNotification());
  if (has('ops-copilot')) started.push(await (await import('./services/ops-copilot/index.js')).startOpsCopilot());
  if (has('gateway')) started.push(await (await import('./services/gateway/index.js')).startGateway());
  log.info({ services: wanted, eval_enabled: config.evalEnabled }, 'blinkut services started');

  let stopping = false;
  const shutdown = async (sig: string) => {
    if (stopping) return;
    stopping = true;
    log.info({ sig }, 'graceful shutdown');
    for (const s of started.reverse()) await s.stop().catch(() => undefined);
    flushLogs();
    await closePools();
    await closeRedis();
    process.exit(0);
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch((e) => {
  log.fatal({ err: e.message, stack: e.stack }, 'failed to start');
  process.exit(1);
});
