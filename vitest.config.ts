import { defineConfig } from 'vitest/config';
export default defineConfig({
  test: { testTimeout: 120_000, hookTimeout: 60_000, fileParallelism: false, include: ['test/**/*.test.ts'], env: { OPS_LOG_SHIP: 'false', LOG_LEVEL: 'warn', METRICS_DEFAULTS: 'false' } },
});
