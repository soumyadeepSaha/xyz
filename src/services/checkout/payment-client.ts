import { Agent, request } from 'undici';
import { config } from '../../lib/config.js';
import { breaker, UpstreamError } from '../../lib/http.js';
import { correlationId } from '../../lib/context.js';
const PAYMENT_API_KEY = config.payment.apiKey;

const agent = new Agent({ connections: 64, keepAliveTimeout: 30_000 });

export interface ProviderPayment {
  id: string;
  order_id: string;
  amount_paise: number;
  status: 'pending' | 'succeeded' | 'failed' | 'cancelled' | 'refunded';
  failure_reason?: string;
}

/** Thin client for the (mock) payment provider: API-key auth, idempotency keys, timeouts, circuit breaker. */
export async function payment(method: 'GET' | 'POST', path: string, body?: unknown, idemKey?: string, timeoutMs = 2500): Promise<{ status: number; body: any }> {
  const b = breaker('payment-provider');
  if (!b.canPass()) throw new UpstreamError('payment-provider', 'circuit_open');
  try {
    const res = await request(config.urls.payment + path, {
      method,
      dispatcher: agent,
      headers: {
        authorization: `Bearer ${PAYMENT_API_KEY}`,
        'content-type': 'application/json',
        ...(idemKey ? { 'idempotency-key': idemKey } : {}),
        ...(correlationId() ? { 'x-correlation-id': correlationId()! } : {}),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      headersTimeout: timeoutMs,
      bodyTimeout: timeoutMs,
    });
    const text = await res.body.text();
    const parsed = text ? JSON.parse(text) : undefined;
    if (res.statusCode >= 500) {
      b.failure();
      throw new UpstreamError('payment-provider', 'upstream_5xx', `payment provider ${res.statusCode}: ${parsed?.error ?? ''}`);
    }
    b.success();
    return { status: res.statusCode, body: parsed };
  } catch (e: any) {
    if (e instanceof UpstreamError) throw e;
    b.failure();
    throw new UpstreamError('payment-provider', /timeout/i.test(e?.code ?? e?.message ?? '') ? 'timeout' : 'connect', e?.message);
  }
}
