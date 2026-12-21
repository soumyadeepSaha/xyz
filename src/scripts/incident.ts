/**
 * AI-ops demo: generate a realistic incident and ask the copilot about it.
 *
 *   npm run incident -- [inventory|payment]     (against a running stack; default: inventory)
 *
 * 1. steady checkout traffic (~25 req/s of reserve + checkout) through the public gateway;
 * 2. at T+60s injects a fault for 45s:
 *      inventory: +2.5s latency on hold/confirm  -> checkout hold timeouts -> 503s, inventory circuit opens
 *      payment:   provider outage                -> payment creation deferred, webhooks fail, orders expire
 * 3. lets metrics settle, then asks the copilot "why did checkout errors spike at HH:MM?" (time in OPS_TIMEZONE).
 */
import { randomUUID } from 'node:crypto';
import { callService } from '../lib/http.js';
import { config } from '../lib/config.js';

const kind = process.argv[2] === 'payment' ? 'payment' : 'inventory';
const B = process.env.BASE_URL ?? `http://127.0.0.1:${config.ports.gateway}`;
const store = `incident-${randomUUID().slice(0, 6)}`;
const say = (m: string) => console.log(`[incident ${new Date().toISOString().slice(11, 19)}Z] ${m}`);
const post = async (path: string, body: unknown, headers: Record<string, string> = {}) => {
  const r = await fetch(B + path, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: JSON.stringify(body), signal: AbortSignal.timeout(10_000) }).catch(() => undefined);
  return { status: r?.status ?? 0, body: (await r?.json().catch(() => ({}))) as any };
};

const setup = await post('/api/eval/setup', { store_id: store, product_id: 'diya-set', stock: 100000, users: 400 });
const users: { token: string }[] = setup.body.users;
say(`seeded ${store} with 400 users; driving traffic`);

let running = true;
const counts: Record<string, number> = {};
const worker = async () => {
  while (running) {
    const u = users[Math.floor(Math.random() * users.length)];
    const h = { authorization: `Bearer ${u.token}` };
    const r = await post('/api/cart/reserve', { store_id: store, product_id: 'diya-set', qty: 1 }, h);
    if (r.status === 200) {
      const c = await post('/api/checkout', { reservation_id: r.body.reservation_id }, { ...h, 'idempotency-key': randomUUID() });
      counts[`checkout_${c.status}`] = (counts[`checkout_${c.status}`] ?? 0) + 1;
    }
    await new Promise((res) => setTimeout(res, 300));
  }
};
const workers = Array.from({ length: 8 }, worker);

await new Promise((r) => setTimeout(r, 60_000));
const at = new Date();
const hhmm = new Intl.DateTimeFormat('en-GB', { timeZone: config.ops.timezone, hour: '2-digit', minute: '2-digit', hour12: false }).format(at);
if (kind === 'inventory') {
  await callService('ops-cli', 'inventory', 'POST', '/internal/admin/chaos', { latency_ms: 2500, duration_sec: 45 });
} else {
  await fetch(`${config.urls.payment}/v1/admin/config`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${config.payment.apiKey}` }, body: JSON.stringify({ outage: true }) });
  setTimeout(() => fetch(`${config.urls.payment}/v1/admin/config`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${config.payment.apiKey}` }, body: JSON.stringify({ outage: false }) }), 45_000);
}
say(`>>> injected ${kind} fault at ${hhmm} ${config.ops.timezone}`);
await new Promise((r) => setTimeout(r, 75_000));
running = false;
await Promise.all(workers);
say(`traffic stopped; outcomes ${JSON.stringify(counts)}`);
await new Promise((r) => setTimeout(r, 6_000));

const question = `why did checkout errors spike at ${hhmm}?`;
say(`asking copilot: "${question}"`);
const ans = await fetch(`${config.urls.ops}/ask`, { method: 'POST', headers: { 'content-type': 'application/json', ...(process.env.OPS_TOKEN ? { 'x-ops-token': process.env.OPS_TOKEN } : {}) }, body: JSON.stringify({ question }) });
const d: any = await ans.json();
console.log(`\n===== copilot (${d.mode}) =====\n${d.answer}\n`);
process.exit(0);
