// k6 load test: the 8 PM festival drop.
//
//   k6 run -e BASE_URL=http://localhost:8080 loadtest/flash-sale.js
//   k6 run -e BASE_URL=https://your-deploy -e STOCK=500 -e USERS=2000 -e PEAK_RPS=1500 -e DURATION=60s loadtest/flash-sale.js
//   (smaller re-run)  k6 run -e PEAK_RPS=300 -e DURATION=20s -e STOCK=100 -e USERS=500 loadtest/flash-sale.js
//
// Scenarios run concurrently:
//   browse  – catalog reads (the app home screen refreshing)          BROWSE_RPS
//   flash   – everyone hammers ONE product at ONE store: reserve -> checkout (Idempotency-Key)
// At the end it audits the store/product invariants via /api/eval/stats and reports:
//   requests/s, p95, error rate (5xx + network; 409 sold-out and 429 shed are expected outcomes),
//   and the oversell count (must be 0; the run fails otherwise).
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';
const uuidv4 = () => 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => { const r = (Math.random() * 16) | 0; return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16); });

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
// NOTE: init code runs once per VU, so a generated id must come from setup() (data.store), not from here.
const STORE_ENV = __ENV.STORE_ID;
const PRODUCT = __ENV.PRODUCT_ID || 'diwali-sweets-box';
const STOCK = Number(__ENV.STOCK || 500);
const USERS = Number(__ENV.USERS || 1000); // setup data is copied into every VU: keep it modest
const PEAK = Number(__ENV.PEAK_RPS || 1500);
const BROWSE = Number(__ENV.BROWSE_RPS || 300);
const DURATION = __ENV.DURATION || '60s';

const reserveOk = new Counter('reserve_ok');
const reserveSoldOut = new Counter('reserve_sold_out');
const reserveShed = new Counter('reserve_shed_429');
const reservedUnits = new Counter('reserved_units');
const checkoutOk = new Counter('checkout_ok');
const serverErrors = new Rate('server_errors');
const oversell = new Gauge('oversell_count');
const confirmed = new Gauge('orders_confirmed_units');
const reserveLatency = new Trend('reserve_latency', true);

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409, 429));

export const options = {
  setupTimeout: '120s',
  teardownTimeout: '120s',
  discardResponseBodies: true, // keep the load generator lean; bodies are requested explicitly where needed
  scenarios: {
    browse: { executor: 'constant-arrival-rate', exec: 'browse', rate: BROWSE, timeUnit: '1s', duration: DURATION, preAllocatedVUs: 30, maxVUs: 200 },
    flash: {
      executor: 'ramping-arrival-rate', exec: 'flash', startRate: Math.ceil(PEAK / 10), timeUnit: '1s', preAllocatedVUs: 150, maxVUs: 600,
      stages: [{ target: PEAK, duration: '10s' }, { target: PEAK, duration: DURATION }, { target: 0, duration: '5s' }],
    },
  },
  thresholds: {
    oversell_count: ['value==0'],
    server_errors: ['rate<0.01'],
    'http_req_duration{scenario:browse}': ['p(95)<250'],
    'http_req_duration{scenario:flash}': ['p(95)<500'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const STORE = STORE_ENV || `store-${Date.now() % 1000000}`;
  const res = http.post(`${BASE}/api/eval/setup`, JSON.stringify({ store_id: STORE, product_id: PRODUCT, stock: STOCK, users: USERS }), { headers: { 'content-type': 'application/json' }, timeout: '120s', responseType: 'text' });
  check(res, { 'setup 200': (r) => r.status === 200 });
  return { users: res.json('users'), store: STORE };
}

export function browse(data) {
  const r = http.get(`${BASE}/api/stores/${data.store}/products`, { tags: { name: 'GET /api/stores/:id/products' } });
  serverErrors.add(r.status >= 500 || r.status === 0);
}

export function flash(data) {
  const u = data.users[Math.floor(Math.random() * data.users.length)];
  const headers = { 'content-type': 'application/json', authorization: `Bearer ${u.token}` };
  const qty = 1;
  const r = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ store_id: data.store, product_id: PRODUCT, qty }), { headers, responseType: 'text', tags: { name: 'POST /api/cart/reserve' } });
  reserveLatency.add(r.timings.duration);
  serverErrors.add(r.status >= 500 || r.status === 0);
  if (r.status === 409) return reserveSoldOut.add(1);
  if (r.status === 429) return reserveShed.add(1);
  if (r.status !== 200) return;
  reserveOk.add(1);
  reservedUnits.add(qty);
  const reservationId = r.json('reservation_id');
  const key = uuidv4();
  const c = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: reservationId }), { headers: { ...headers, 'idempotency-key': key }, responseType: 'text', tags: { name: 'POST /api/checkout' } });
  serverErrors.add(c.status >= 500 || c.status === 0);
  if (c.status === 200) checkoutOk.add(1);
  // a nervous user double-taps "Pay": same key must return the same order
  if (Math.random() < 0.1) {
    const c2 = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: reservationId }), { headers: { ...headers, 'idempotency-key': key }, responseType: 'text', tags: { name: 'POST /api/checkout (retry)' } });
    check(c2, { 'idempotent replay returns same order': (x) => x.status !== 200 || x.json('id') === c.json('id') });
  }
}

export function teardown(data) {
  sleep(Number(__ENV.SETTLE_SEC || 10)); // let delayed webhooks + saga timeouts settle
  const s = http.get(`${BASE}/api/eval/stats?store_id=${data.store}&product_id=${PRODUCT}`, { responseType: 'text' }).json();
  console.log(`AUDIT ${JSON.stringify(s)}`);
  oversell.add(Number(s.oversold ?? 999) + (s.invariant_ok === false ? 1000 : 0));
  confirmed.add(Number(s.sold ?? 0));
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (k, f = 'count') => (m[k] ? m[k].values[f] : 0);
  const totalReqs = v('http_reqs');
  const report = {
    base_url: BASE,
    product: PRODUCT,
    stock: STOCK,
    peak_target_rps: PEAK,
    requests_total: totalReqs,
    requests_per_sec: Number(v('http_reqs', 'rate').toFixed(1)),
    p95_ms_all: Number(v('http_req_duration', 'p(95)').toFixed(1)),
    p95_ms_reserve: Number(v('reserve_latency', 'p(95)').toFixed(1)),
    p99_ms_reserve: Number(v('reserve_latency', 'p(99)').toFixed(1)),
    error_rate: Number(v('server_errors', 'rate').toFixed(5)),
    reserve_ok: v('reserve_ok'),
    reserve_sold_out_409: v('reserve_sold_out'),
    reserve_shed_429: v('reserve_shed_429'),
    checkout_ok: v('checkout_ok'),
    units_reserved_by_clients: v('reserved_units'),
    units_sold_confirmed: v('orders_confirmed_units', 'value'),
    oversell_count: v('oversell_count', 'value'),
  };
  const text = `\n==== Blinkut flash-sale load test ====\n${Object.entries(report).map(([k, x]) => `${k.padEnd(28)} ${x}`).join('\n')}\n`;
  return { stdout: text, [`loadtest/results/summary-${Date.now()}.json`]: JSON.stringify({ report, k6: data.metrics }, null, 1) };
}
