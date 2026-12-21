const env = process.env;

const num = (k: string, d: number) => (env[k] !== undefined && env[k] !== '' ? Number(env[k]) : d);
const str = (k: string, d: string) => (env[k] !== undefined && env[k] !== '' ? String(env[k]) : d);
const bool = (k: string, d: boolean) => (env[k] === undefined || env[k] === '' ? d : ['1', 'true', 'yes'].includes(String(env[k]).toLowerCase()));

export const config = {
  env: str('NODE_ENV', 'development'),
  databaseUrl: str('DATABASE_URL', 'postgres://postgres:postgres@localhost:5432/blinkut'),
  redisUrl: str('REDIS_URL', 'redis://localhost:6379'),
  jwtSecret: str('JWT_SECRET', 'dev-user-jwt-secret-change-me'),
  internalJwtSecret: str('INTERNAL_JWT_SECRET', 'dev-internal-secret-change-me'),
  webhookSecret: str('PAYMENT_WEBHOOK_SECRET', 'whsec_aiopen_r2_test'),
  evalEnabled: bool('EVAL_ENABLED', false),
  logLevel: str('LOG_LEVEL', 'info'),

  ports: {
    gateway: num('PORT_GATEWAY', num('PORT', 8080)),
    catalog: num('PORT_CATALOG', 8081),
    inventory: num('PORT_INVENTORY', 8082),
    checkout: num('PORT_CHECKOUT', 8083),
    payment: num('PORT_PAYMENT', 8084),
    ops: num('PORT_OPS', 8085),
    notification: num('PORT_NOTIFICATION', 8086),
  },
  urls: {
    inventory: str('INVENTORY_URL', 'http://127.0.0.1:8082'),
    checkout: str('CHECKOUT_URL', 'http://127.0.0.1:8083'),
    catalog: str('CATALOG_URL', 'http://127.0.0.1:8081'),
    payment: str('PAYMENT_URL', 'http://127.0.0.1:8084'),
    ops: str('OPS_URL', 'http://127.0.0.1:8085'),
    publicWebhook: str('PUBLIC_WEBHOOK_URL', 'http://127.0.0.1:8080/api/payments/webhook'),
  },

  events: {
    partitions: num('EVENT_PARTITIONS', 16),
    streamMaxLen: num('STREAM_MAXLEN', 500_000),
    maxDeliveries: num('CONSUMER_MAX_DELIVERIES', 5),
    leaseMs: num('PARTITION_LEASE_MS', 5000),
  },

  inventory: {
    reservationTtlSec: num('RESERVATION_TTL_SEC', 120),
    holdGraceSec: num('HOLD_GRACE_SEC', 60),
    perSkuConcurrency: num('PER_SKU_CONCURRENCY', 24),
    perSkuQueue: num('PER_SKU_QUEUE', 400),
    sweepIntervalMs: num('SWEEP_INTERVAL_MS', 1000),
    dbPool: num('INVENTORY_DB_POOL', 40),
  },
  checkout: {
    paymentTimeoutSec: num('PAYMENT_TIMEOUT_SEC', 45),
    recoveryIntervalMs: num('RECOVERY_INTERVAL_MS', 2000),
    dbPool: num('CHECKOUT_DB_POOL', 30),
  },
  payment: {
    apiKey: str('PAYMENT_API_KEY', 'sk_test_blinkut'),
    declineRate: num('PAYMENT_DECLINE_RATE', 0.05),
    dropRate: num('PAYMENT_DROP_RATE', 0.1),
    duplicateRate: num('PAYMENT_DUPLICATE_RATE', 0.1),
    minDelayMs: num('PAYMENT_MIN_DELAY_MS', 200),
    maxDelayMs: num('PAYMENT_MAX_DELAY_MS', 2500),
  },
  gateway: {
    userRps: num('USER_RATE_PER_SEC', 10),
    userBurst: num('USER_BURST', 20),
    ipRps: num('IP_RATE_PER_SEC', 2000),
    ipBurst: num('IP_BURST', 4000),
    flashAdmitPerSec: num('FLASH_ADMIT_PER_SEC', 800),
    flashAdmitBurst: num('FLASH_ADMIT_BURST', 1600),
    maxInFlight: num('GATEWAY_MAX_INFLIGHT', 2000),
    upstreamTimeoutMs: num('UPSTREAM_TIMEOUT_MS', 3000),
  },
  ops: {
    anthropicKey: str('ANTHROPIC_API_KEY', ''),
    anthropicModel: str('ANTHROPIC_MODEL', 'claude-sonnet-5-5'),
    scrapeIntervalMs: num('OPS_SCRAPE_INTERVAL_MS', 5000),
    logSampleRate: num('OPS_LOG_SAMPLE_RATE', 0.05),
    timezone: str('OPS_TIMEZONE', 'Asia/Kolkata'),
  },
};

export type ServiceName = 'gateway' | 'inventory' | 'checkout' | 'catalog' | 'payment-mock' | 'notification' | 'ops-copilot';
