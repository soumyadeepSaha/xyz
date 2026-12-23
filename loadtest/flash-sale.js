// k6 load test: the 8 PM festival drop.
//
//   k6 run -e BASE_URL=https://your-site loadtest/flash-sale.js                      small: about a minute, any server
//   k6 run -e BASE_URL=https://your-site -e PROFILE=full loadtest/flash-sale.js      the brief's 3,000 requests/s
//   k6 run -e BASE_URL=https://your-site -e PROFILE=orders loadtest/flash-sale.js    almost every buyer pays
//
// Any number below can be overridden, for example -e PEAK_RPS=1000 -e STOCK=500. -e SAVE_JSON=file keeps all metrics.
//
// Two groups run at once:
//   browse  catalog reads, like the app's home screen refreshing
//   flash   everyone goes for ONE product at ONE store: reserve, then checkout with an Idempotency-Key
// At the end it asks the server for the store's stock and reports requests/s, p95, error rate (5xx and network
// errors; 409 sold out and 429 try later are correct answers) and the oversell count. The run fails if the
// oversell count is not 0 or if 1% of the requests failed.
import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';

const PROFILES = {
  small: { PEAK_RPS: 200, BROWSE_RPS: 50, DURATION: 20, STOCK: 200, USERS: 500 },
  full: { PEAK_RPS: 3000, BROWSE_RPS: 500, DURATION: 60, STOCK: 2000, USERS: 1000 },
  orders: { PEAK_RPS: 300, BROWSE_RPS: 100, DURATION: 60, STOCK: 100000, USERS: 1000 },
};
const PROFILE = __ENV.PROFILE || 'small';
const P = PROFILES[PROFILE];
if (!P) throw new Error(`PROFILE must be one of ${Object.keys(PROFILES).join(', ')}`);
const num = (k) => (__ENV[k] === undefined ? P[k] : parseFloat(__ENV[k])); // "60" and "60s" both work

const BASE = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/$/, '');
const PRODUCT = __ENV.PRODUCT_ID || 'diwali-sweets-box';
const [PEAK, BROWSE, DURATION, STOCK, USERS] = ['PEAK_RPS', 'BROWSE_RPS', 'DURATION', 'STOCK', 'USERS'].map(num);
const RAMP = 10; // seconds to reach the peak
const MAX_P95 = Number(__ENV.MAX_P95_MS || 1500); // the small profile fails when it is slower than this
const DECLINE = Number(__ENV.DECLINE_PCT || 5) / 100; // this share of buyers uses a card that is declined

const reserveOk = new Counter('reserve_ok');
const reserveSoldOut = new Counter('reserve_sold_out');
const reserveShed = new Counter('reserve_shed_429');
const checkoutOk = new Counter('checkout_ok');
const checkoutLater = new Counter('checkout_try_later_429');
const peakReqs = new Counter('requests_at_peak');
const serverErrors = new Rate('server_errors');
const oversell = new Gauge('oversell_count');
const confirmed = new Gauge('orders_confirmed_units');
const reserveLatency = new Trend('reserve_latency', true);

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409, 429));

const vus = (rate) => ({ preAllocatedVUs: Math.min(3000, Math.max(20, Math.ceil(rate / 4))), maxVUs: Math.min(3000, Math.max(100, rate)) });
export const options = {
  setupTimeout: '120s',
  teardownTimeout: '120s',
  discardResponseBodies: true, // keep the load generator lean; bodies are requested only where they are read
  scenarios: {
    browse: { executor: 'constant-arrival-rate', exec: 'browse', rate: BROWSE, timeUnit: '1s', duration: `${RAMP + DURATION}s`, ...vus(BROWSE) },
    flash: {
      executor: 'ramping-arrival-rate', exec: 'flash', startRate: Math.ceil(PEAK / 10), timeUnit: '1s', ...vus(PEAK),
      stages: [{ target: PEAK, duration: `${RAMP}s` }, { target: PEAK, duration: `${DURATION}s` }, { target: 0, duration: '5s' }],
    },
  },
  thresholds: {
    oversell_count: ['value==0'],
    server_errors: ['rate<0.01'],
    // Seen from the caller, so this includes the network. The big profiles measure; only the small one judges speed.
    ...(PROFILE === 'small' ? { http_req_duration: [`p(95)<${MAX_P95}`] } : {}),
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

const JSON_HEADERS = { 'content-type': 'application/json' };
const uuidv4 = () => 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => { const r = (Math.random() * 16) | 0; return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16); });

export function setup() {
  const store = __ENV.STORE_ID || `store-${Date.now() % 1000000}`;
  const res = http.post(`${BASE}/api/eval/setup`, JSON.stringify({ store_id: store, product_id: PRODUCT, stock: STOCK, users: USERS }), { headers: JSON_HEADERS, timeout: '120s', responseType: 'text' });
  if (res.status !== 200) exec.test.abort(`setup answered ${res.status}: is EVAL_ENABLED=true on ${BASE}?`);
  return { tokens: res.json('users').map((u) => u.token), store };
}

// done records one answer: errors, and whether it fell into the steady stretch at full speed.
function done(r) {
  serverErrors.add(r.status >= 500 || r.status === 0);
  const t = (Date.now() - exec.scenario.startTime) / 1000;
  if (t >= RAMP && t < RAMP + DURATION) peakReqs.add(1);
  return r;
}

export function browse(data) {
  done(http.get(`${BASE}/api/stores/${data.store}/products`, { tags: { name: 'GET /api/stores/:id/products' } }));
}

export function flash(data) {
  const headers = { ...JSON_HEADERS, authorization: `Bearer ${data.tokens[Math.floor(Math.random() * data.tokens.length)]}` };
  const r = done(http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ store_id: data.store, product_id: PRODUCT, qty: 1 }), { headers, responseType: 'text', tags: { name: 'POST /api/cart/reserve' } }));
  reserveLatency.add(r.timings.duration);
  if (r.status === 409) return reserveSoldOut.add(1);
  if (r.status === 429) return reserveShed.add(1);
  if (r.status !== 200) return;
  reserveOk.add(1);
  const body = JSON.stringify({ reservation_id: r.json('reservation_id') });
  const pay = { ...headers, 'idempotency-key': uuidv4(), ...(Math.random() < DECLINE ? { 'x-simulate-payment': 'decline' } : {}) };
  let c;
  for (let tries = 0; tries < 20; tries++) { // "busy, try again in N seconds": wait like a real app, then try again
    c = done(http.post(`${BASE}/api/checkout`, body, { headers: pay, responseType: 'text', tags: { name: 'POST /api/checkout' } }));
    if (c.status !== 429) break;
    checkoutLater.add(1);
    sleep(Number(c.headers['Retry-After'] || 1) * (1 + Math.random()));
  }
  if (c.status === 200) checkoutOk.add(1);
  if (Math.random() < 0.1) { // a nervous buyer taps "Pay" twice: the same key must return the same order
    const again = done(http.post(`${BASE}/api/checkout`, body, { headers: pay, responseType: 'text', tags: { name: 'POST /api/checkout (retry)' } }));
    check(again, { 'same key returns the same order': (x) => x.status !== 200 || x.json('id') === c.json('id') });
  }
}

export function teardown(data) {
  sleep(Number(__ENV.SETTLE_SEC || 10)); // let delayed webhooks and payment timeouts finish
  const s = http.get(`${BASE}/api/eval/stats?store_id=${data.store}&product_id=${PRODUCT}`, { responseType: 'text' }).json();
  console.log(`AUDIT ${JSON.stringify(s)}`);
  oversell.add(Number(s.oversold ?? 999) + (s.invariant_ok === false ? 1000 : 0));
  confirmed.add(Number(s.sold ?? 0));
}

export function handleSummary(data) {
  const v = (k, f = 'count') => (data.metrics[k] ? data.metrics[k].values[f] : 0);
  const WHY = { oversell_count: 'units were oversold', server_errors: '1% or more of the requests failed', http_req_duration: `slow, p95 above ${MAX_P95} ms` };
  const failed = Object.entries(data.metrics).filter(([, m]) => Object.values(m.thresholds || {}).some((t) => !t.ok)).map(([k]) => WHY[k] || k);
  const report = {
    profile: PROFILE,
    base_url: BASE,
    stock: STOCK,
    requests_total: v('http_reqs'),
    requests_per_sec_at_peak: Number((v('requests_at_peak') / DURATION).toFixed(1)),
    requests_per_sec_whole_run: Number(v('http_reqs', 'rate').toFixed(1)),
    offered_per_sec_at_peak: PEAK + BROWSE,
    not_sent_generator_busy: v('dropped_iterations'),
    p95_ms_all: Number(v('http_req_duration', 'p(95)').toFixed(1)),
    p95_ms_reserve: Number(v('reserve_latency', 'p(95)').toFixed(1)),
    p99_ms_reserve: Number(v('reserve_latency', 'p(99)').toFixed(1)),
    error_rate: Number(v('server_errors', 'rate').toFixed(5)),
    reserve_ok: v('reserve_ok'),
    reserve_sold_out_409: v('reserve_sold_out'),
    reserve_try_later_429: v('reserve_shed_429'),
    checkout_ok: v('checkout_ok'),
    checkout_try_later_429: v('checkout_try_later_429'),
    units_sold_confirmed: v('orders_confirmed_units', 'value'),
    oversell_count: v('oversell_count', 'value'),
    result: failed.length ? `FAIL (${failed.join('; ')})` : 'PASS',
  };
  const text = `\n==== Dhamaka flash-sale load test ====\n${Object.entries(report).map(([k, x]) => `${k.padEnd(28)} ${x}`).join('\n')}\n`;
  return { stdout: text, ...(__ENV.SAVE_JSON ? { [__ENV.SAVE_JSON]: JSON.stringify({ report, k6: data.metrics }, null, 1) } : {}) };
}
