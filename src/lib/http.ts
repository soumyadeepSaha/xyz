import Fastify, { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import { Agent, request as undiciRequest } from 'undici';
import { als, newId, correlationId } from './context.js';
import { createLogger, Logger } from './logger.js';
import { Metrics } from './metrics.js';
import { AppError } from './errors.js';
import { issueServiceToken, verifyServiceToken } from './auth.js';
import { config } from './config.js';

declare module 'fastify' {
  interface FastifyRequest {
    rawBody?: string;
    caller?: { caller: string; userId?: string };
    startNs?: bigint;
  }
  interface FastifyContextConfig {
    public?: boolean;
  }
}

export interface ServiceKit {
  name: string;
  app: FastifyInstance;
  log: Logger;
  metrics: Metrics;
}

const HTTP_LOG_SAMPLE = Number(process.env.LOG_HTTP_SAMPLE ?? 0.02);

/**
 * Builds a Fastify app with the cross-cutting concerns every service shares:
 * correlation IDs (x-correlation-id, propagated via AsyncLocalStorage), RED metrics,
 * structured access logs, uniform error envelope, raw body capture (for signed webhooks),
 * health/metrics endpoints and (optionally) mandatory internal service-to-service auth.
 */
export function createService(name: string, opts: { internalAuth?: boolean; bodyLimit?: number } = {}): ServiceKit {
  const log = createLogger(name);
  const metrics = new Metrics(name);
  const app = Fastify({
    logger: false,
    bodyLimit: opts.bodyLimit ?? 256 * 1024,
    genReqId: (req) => (req.headers['x-correlation-id'] as string) || newId(),
    trustProxy: true,
    keepAliveTimeout: 65_000,
  });

  app.addContentTypeParser('application/json', { parseAs: 'string' }, (req, body, done) => {
    const raw = body as string;
    (req as FastifyRequest).rawBody = raw;
    if (!raw) return done(null, {});
    try {
      done(null, JSON.parse(raw));
    } catch {
      done(new AppError(400, 'invalid_json', 'body is not valid JSON'), undefined);
    }
  });

  app.addHook('onRequest', async (req, reply) => {
    req.startNs = process.hrtime.bigint();
    als.enterWith({ correlationId: String(req.id), service: name });
    reply.header('x-correlation-id', String(req.id));
    if (opts.internalAuth && !req.routeOptions.config?.public && !isOpsPath(req.url)) {
      const tok = req.headers['x-internal-token'] as string | undefined;
      if (!tok) throw new AppError(401, 'missing_internal_token', 'service token required');
      try {
        req.caller = await verifyServiceToken(tok, name);
      } catch {
        throw new AppError(401, 'invalid_internal_token', 'service token invalid');
      }
      const store = als.getStore();
      if (store) store.userId = req.caller.userId;
    }
  });

  app.addHook('onResponse', async (req, reply) => {
    const route = req.routeOptions.url ?? 'unmatched';
    if (route === '/metrics' || route === '/health') return;
    const status = reply.statusCode;
    const dur = Number(process.hrtime.bigint() - (req.startNs ?? process.hrtime.bigint())) / 1e9;
    metrics.httpRequests.inc({ method: req.method, route, status: String(status) });
    metrics.httpDuration.observe({ method: req.method, route, code_class: `${Math.floor(status / 100)}xx` }, dur);
    // 5xx and unexpected 4xx are always logged; expected outcomes (2xx, 404 / 409 sold-out / 429 shed)
    // are sampled — at peak they are thousands per second and RED metrics already count them.
    const expected = status < 400 || status === 404 || status === 409 || status === 429;
    if (!expected || Math.random() < HTTP_LOG_SAMPLE) {
      const lvl = status >= 500 ? 'error' : !expected ? 'warn' : 'info';
      log[lvl]({ kind: 'http', method: req.method, route, status, duration_ms: Math.round(dur * 1000) }, 'request completed');
    }
  });

  app.setErrorHandler((err: any, req, reply) => {
    if (err instanceof AppError) {
      for (const [k, v] of Object.entries(err.headers)) reply.header(k, v);
      return reply.status(err.status).send({ error: err.code, message: err.message, details: err.details, correlation_id: req.id });
    }
    if (err?.validation) return reply.status(400).send({ error: 'validation_failed', message: err.message, correlation_id: req.id });
    const status = err?.statusCode && err.statusCode < 500 ? err.statusCode : 500;
    if (status >= 500) log.error({ err: { message: err?.message, stack: err?.stack, code: err?.code }, kind: 'unhandled' }, 'unhandled error');
    return reply.status(status).send({ error: status >= 500 ? 'internal_error' : err?.code ?? 'error', message: err?.message, correlation_id: req.id });
  });

  app.get('/health', { config: { public: true } }, async () => ({ status: 'ok', service: name }));
  app.get('/metrics', { config: { public: true } }, async (_req, reply) => {
    reply.header('content-type', metrics.registry.contentType);
    return metrics.registry.metrics();
  });

  return { name, app, log, metrics };
}

const isOpsPath = (url: string) => url === '/health' || url === '/metrics' || url.startsWith('/health?');

// ---------------------------------------------------------------- internal client

/**
 * Connection pools per (target, lane). Lanes are a bulkhead: slow payment webhooks (which hold order locks while
 * settling) get their own sockets, so they can never exhaust the connections that new checkouts need.
 */
const agents = new Map<string, Agent>();
const agentFor = (target: string, lane: string) => {
  const k = `${target}:${lane}`;
  let a = agents.get(k);
  if (!a) agents.set(k, (a = new Agent({ connections: lane === 'default' ? 512 : 128, keepAliveTimeout: 30_000, pipelining: 1 })));
  return a;
};

/** Simple rolling circuit breaker per downstream. */
class Breaker {
  private failures: number[] = [];
  private openUntil = 0;
  constructor(readonly name: string, private threshold = 20, private windowMs = 5_000, private coolMs = 3_000) {}
  canPass() {
    return Date.now() >= this.openUntil;
  }
  isOpen() {
    return !this.canPass();
  }
  success() {
    if (this.failures.length) this.failures = [];
  }
  failure(onOpen?: () => void) {
    const now = Date.now();
    this.failures.push(now);
    this.failures = this.failures.filter((t) => now - t < this.windowMs);
    if (this.failures.length >= this.threshold && this.canPass()) {
      this.openUntil = now + this.coolMs;
      this.failures = [];
      onOpen?.();
    }
  }
}

const breakers = new Map<string, Breaker>();
export const breaker = (target: string) => {
  let b = breakers.get(target);
  if (!b) breakers.set(target, (b = new Breaker(target)));
  return b;
};

export interface CallResult<T = any> {
  status: number;
  body: T;
  headers: Record<string, string | string[] | undefined>;
}

export class UpstreamError extends Error {
  constructor(readonly target: string, readonly reason: 'timeout' | 'circuit_open' | 'connect' | 'upstream_5xx', message?: string) {
    super(message ?? `${target}: ${reason}`);
  }
}

/**
 * Service-to-service call: mints an internal JWT for the target audience, propagates the
 * correlation id, enforces a timeout and feeds a circuit breaker.
 */
const upstreamHist = new Map<Metrics, ReturnType<Metrics['histogram']>>();
export function trackUpstream(m: Metrics) {
  upstreamHist.set(m, m.histogram('upstream_request_seconds', 'Service-to-service call latency (client side)', ['target', 'code_class'], [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]));
}

export async function callService<T = any>(
  caller: string,
  target: 'inventory' | 'checkout' | 'catalog' | 'payment-mock' | 'ops-copilot',
  method: 'GET' | 'POST' | 'PUT' | 'DELETE',
  path: string,
  body?: unknown,
  o: { userId?: string; timeoutMs?: number; headers?: Record<string, string>; log?: Logger; rawBody?: string; lane?: string } = {},
): Promise<CallResult<T>> {
  const base = { inventory: config.urls.inventory, checkout: config.urls.checkout, catalog: config.urls.catalog, 'payment-mock': config.urls.payment, 'ops-copilot': config.urls.ops }[target];
  const b = breaker(target);
  if (!b.canPass()) throw new UpstreamError(target, 'circuit_open');
  const token = await issueServiceToken(caller, target, o.userId);
  const timeout = o.timeoutMs ?? config.gateway.upstreamTimeoutMs;
  const t0 = process.hrtime.bigint();
  const observe = (code: string) => {
    for (const h of upstreamHist.values()) h.observe({ target, code_class: code }, Number(process.hrtime.bigint() - t0) / 1e9);
  };
  try {
    const res = await undiciRequest(base + path, {
      method,
      dispatcher: agentFor(target, o.lane ?? 'default'),
      headers: {
        'content-type': 'application/json',
        'x-internal-token': token,
        'x-correlation-id': correlationId() ?? newId(),
        ...o.headers,
      },
      body: o.rawBody ?? (body === undefined ? undefined : JSON.stringify(body)),
      headersTimeout: timeout,
      bodyTimeout: timeout,
    });
    const text = await res.body.text();
    let parsed: any = text;
    try {
      parsed = text ? JSON.parse(text) : undefined;
    } catch {
      /* non-json */
    }
    observe(`${Math.floor(res.statusCode / 100)}xx`);
    if (res.statusCode >= 500) b.failure(() => o.log?.error({ event: 'circuit_open', target }, `circuit opened for ${target}`));
    else b.success();
    return { status: res.statusCode, body: parsed, headers: res.headers };
  } catch (e: any) {
    observe('error');
    b.failure(() => o.log?.error({ event: 'circuit_open', target }, `circuit opened for ${target}`));
    const reason = /timeout/i.test(e?.code ?? e?.message ?? '') ? 'timeout' : 'connect';
    throw new UpstreamError(target, reason, e?.message);
  }
}

export function sendResult(reply: FastifyReply, r: CallResult) {
  for (const h of ['retry-after', 'x-waiting-room-position']) if (r.headers[h]) reply.header(h, r.headers[h] as string);
  return reply.status(r.status).send(r.body);
}
