// The judges' page. It has no special access: every button calls the public API, like any other client. What the night
// outside the shop looks like is in scene.js; it only draws what happens here.
const { createScene } = await import(document.body.dataset.scene);
const $ = (id) => document.getElementById(id);
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
const newId = () => [...crypto.getRandomValues(new Uint8Array(16))].map((b) => b.toString(16).padStart(2, '0')).join('');
const zone = document.body.dataset.zone;
const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;
const plural = (n, one, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

// ---------------------------------------------------------------- talking to the API

async function call(method, path, { token, body, headers, trace } = {}) {
  try {
    const res = await fetch(path, {
      method,
      headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), ...(trace && { 'x-correlation-id': trace }), ...headers },
      body: body && JSON.stringify(body),
    });
    return { status: res.status, data: await res.json().catch(() => ({})), retryAfter: Number(res.headers.get('retry-after')) || 1 };
  } catch {
    return { status: 0, data: { message: 'the server did not answer' }, retryAfter: 1 };
  }
}

// open puts stock on a shelf and creates buyers, through the same setup hook the tests use.
async function open(stock, users, more = {}) {
  const shop = { store_id: `demo-${newId().slice(0, 8)}`, product_id: 'kaju-katli-box', ...more };
  const r = await call('POST', '/api/eval/setup', { body: { name: 'Kaju katli box', ...shop, stock, users } });
  if (r.status !== 200) throw new Error(`Could not set up the shelf: ${r.data.message}`);
  return { ...shop, tokens: r.data.users.map((u) => u.token) };
}

// reserve does what a polite client does with "429, try again in N seconds": wait N seconds and try again.
async function reserve(shop, token, onWait = () => {}, trace) {
  for (let attempt = 0; attempt < 30; attempt++) {
    const r = await call('POST', '/api/cart/reserve', { token, trace, body: { store_id: shop.store_id, product_id: shop.product_id, qty: 1 } });
    if (r.status !== 429) return r;
    onWait();
    await sleep(r.retryAfter * 1000);
  }
  return { status: 429, data: {} };
}

// pay retries like reserve does: a busy checkout or a lost answer is tried again with the same key, so it cannot charge twice.
async function pay(token, reservation, { key = newId(), simulate, trace } = {}) {
  let r;
  for (let attempt = 0; attempt < 15; attempt++) {
    r = await call('POST', '/api/checkout', { token, trace, body: { reservation_id: reservation }, headers: { 'idempotency-key': key, ...(simulate && { 'x-simulate-payment': simulate }) } });
    if (![0, 429, 503].includes(r.status)) break;
    await sleep(r.retryAfter * 1000);
  }
  return r;
}

// settled follows an order until it is no longer waiting for its payment.
async function settled(order, token, limit = 60000) {
  let status = order.status;
  for (const end = Date.now() + limit; status === 'PENDING_PAYMENT' && Date.now() < end; ) {
    await sleep(400);
    status = (await call('GET', `/api/orders/${order.id}`, { token })).data.status ?? status;
  }
  return status;
}

const shelfCount = async (shop) => (await call('GET', `/api/eval/stats?store_id=${shop.store_id}&product_id=${shop.product_id}`)).data;

// say writes a result line; busy blocks a button while its work runs and reports what went wrong.
function say(el, text, tone = '') {
  el.textContent = text;
  el.className = `${el.className.split(' ')[0]} ${tone}`;
}
async function busy(button, line, work) {
  button.disabled = true;
  try {
    await work();
  } catch (e) {
    say(line, e.message, 'bad');
  } finally {
    button.disabled = false;
  }
}

// ---------------------------------------------------------------- the sale

const wanted = () => ({
  boxes: Math.min(200, Math.max(1, Math.round($('boxes').value) || 1)),
  buyers: Math.min(1000, Math.max(1, Math.round($('buyers').value) || 1)),
});

function headline({ boxes, buyers }, sold) {
  const winners = sold ?? Math.min(boxes, buyers);
  const over = sold !== undefined;
  $('want').textContent = `${plural(buyers, 'person', 'people')} ${over ? 'wanted' : buyers === 1 ? 'wants' : 'want'} ${plural(boxes, 'box', 'boxes')}.`;
  $('get').textContent = `Exactly ${winners} ${over ? 'got' : 'will get'} one.`;
}

const scene = createScene($('night'), $('stage'));

// setStage fills the shelf and calls the crowd, then keeps the counts and the picture in step with the answers.
function setStage({ boxes, buyers }) {
  scene.reset(boxes, buyers);
  const states = [], counts = { bought: 0, holding: 0, waiting: 0, late: 0 };
  let left = boxes;
  const show = () => {
    for (const k in counts) $(`n-${k}`).textContent = counts[k];
    $('left-count').textContent = left;
  };
  show();
  return {
    person(i, state) {
      if (states[i] === state) return;
      if (states[i]) counts[states[i]]--;
      counts[state]++;
      states[i] = state;
      scene.person(i, state);
      if (state === 'bought') scene.launch(i);
      show();
    },
    take(i) { left--; scene.take(i); show(); },
    putBack() { left++; scene.putBack(); show(); },
  };
}

async function runSale() {
  const want = wanted();
  const line = $('sale-status');
  headline(want);
  const stage = setStage(want);
  say(line, 'Filling the shelf and calling the buyers.');
  const shop = await open(want.boxes, want.buyers);
  const holders = [], waited = new Set();
  let answered = 0, refused = 0;
  const started = performance.now();
  scene.rush();
  const counts = document.querySelector('.counts'); // on a phone the shop is below the button
  if (counts.getBoundingClientRect().bottom > innerHeight) counts.scrollIntoView({ block: 'end', behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
  await Promise.all(shop.tokens.map(async (token, i) => {
    const r = await reserve(shop, token, () => { waited.add(i); stage.person(i, 'waiting'); });
    if (r.status === 200) {
      stage.take(i);
      stage.person(i, 'holding');
      holders.push({ i, token, reservation: r.data.reservation_id });
    } else {
      if (r.status !== 409) refused++;
      stage.person(i, 'late');
    }
    say(line, `${++answered} of ${want.buyers} buyers have their answer.`);
  }));
  const took = performance.now() - started;
  scene.calm();
  say(line, `${plural(holders.length, 'buyer holds', 'buyers hold')} a box. Now they pay.`);
  await Promise.all(holders.map(async (h) => {
    const r = await pay(h.token, h.reservation);
    const status = r.status === 200 ? await settled(r.data, h.token) : 'FAILED';
    if (status !== 'CONFIRMED') stage.putBack();
    stage.person(h.i, status === 'CONFIRMED' ? 'bought' : 'late');
  }));
  const s = await shelfCount(shop);
  headline(want, s.sold);
  scene.finale(String(s.sold), `sold, ${s.oversold} oversold`); // the database's own numbers
  const polite = waited.size ? ` ${plural(waited.size, 'buyer was', 'buyers were')} asked to wait a moment first.` : '';
  const trouble = refused ? ` ${plural(refused, 'buyer')} got an error instead of an answer.` : '';
  say(line, `The database counts ${s.sold} sold, ${s.available} left and ${s.oversold} oversold. All ${want.buyers} answers took ${seconds(took)}.${polite}${trouble}`,
    s.oversold === 0 && s.invariant_ok && !refused ? 'good' : 'bad');
  lastSale = shop;
}
let lastSale;

// ---------------------------------------------------------------- try to cheat it

// Each try gets its own shelf with one box and one buyer who already holds it. It returns [passed, sentence,
// what the stamp on the packet says].
async function heldBox(trace) {
  const shop = await open(1, 1);
  const r = await reserve(shop, shop.tokens[0], undefined, trace);
  if (r.status !== 200) throw new Error(`Could not hold a box: ${r.data.message}`);
  return { shop, token: shop.tokens[0], reservation: r.data.reservation_id };
}

const tries = {
  async taps() {
    const { token, reservation } = await heldBox();
    const key = newId();
    const answers = await Promise.all(Array.from({ length: 5 }, () => pay(token, reservation, { key })));
    const orders = new Set(answers.filter((a) => a.status === 200).map((a) => a.data.id));
    return [orders.size === 1, `${plural(answers.length, 'answer')}, ${plural(orders.size, 'order')}. Every tap got the same order back.`, 'Charged once'];
  },
  async decline() {
    const { shop, token, reservation } = await heldBox();
    const started = performance.now();
    const status = await settled((await pay(token, reservation, { simulate: 'decline' })).data, token);
    const took = performance.now() - started;
    const { available } = await shelfCount(shop);
    return [status === 'FAILED' && available === 1, `The order ended as ${status} after ${seconds(took)}, and ${plural(available, 'box is', 'boxes are')} back on the shelf.`, 'Back on sale'];
  },
  async lost() {
    const { token, reservation } = await heldBox();
    const started = performance.now();
    const status = await settled((await pay(token, reservation, { simulate: 'lost_webhook' })).data, token);
    return [status === 'CONFIRMED', `The order was ${status} after ${seconds(performance.now() - started)}, because checkout asked the provider itself.`, 'Found anyway'];
  },
  async fake() {
    const { token, reservation } = await heldBox();
    const order = (await pay(token, reservation, { simulate: 'lost_webhook' })).data; // so the real message cannot interfere
    const signature = `t=${Math.floor(Date.now() / 1000)},v1=${newId()}${newId()}`;
    const r = await call('POST', '/api/payments/webhook', { body: { id: `evt_${newId()}`, type: 'payment.succeeded', data: { order_id: order.id } }, headers: { 'x-signature': signature } });
    const { status } = (await call('GET', `/api/orders/${order.id}`, { token })).data;
    return [r.status === 400 && status === 'PENDING_PAYMENT', `Refused with ${r.status}: the signature is wrong. The order is still ${status}.`, 'Refused'];
  },
};

for (const row of document.querySelectorAll('[data-try]')) {
  const button = row.querySelector('button'), line = row.querySelector('.outcome'), stamp = row.querySelector('.stamp');
  button.onclick = () => busy(button, line, async () => {
    stamp.className = 'stamp';
    say(line, 'Trying.');
    const [ok, text, mark] = await tries[row.dataset.try]();
    say(line, text, ok ? 'good' : 'bad');
    stamp.textContent = ok ? mark : 'It broke';
    stamp.classList.add('down');
  });
}

// ---------------------------------------------------------------- break payments, then ask why

// The presenter's link carries the key after "#key=". That part of an address never leaves the browser.
let demoKey = new URLSearchParams(location.hash.slice(1)).get('key') || '';
if (demoKey) {
  history.replaceState(null, '', location.pathname);
  $('key-label').hidden = true;
}

async function breakPayments() {
  const line = $('break-status');
  const r = await call('POST', '/api/eval/incident', { body: { kind: 'payment' }, headers: { 'x-demo-token': demoKey || $('key').value.trim() } });
  if (r.status !== 200) throw new Error(r.status === 403 ? 'That is not the demo key.' : `Could not break payments: ${r.data.message}`);
  $('plug').classList.add('out');
  const at = new Date().toLocaleTimeString('en-GB', { timeZone: zone, hour: '2-digit', minute: '2-digit' });
  $('question').value = `why did checkout errors spike at ${at}?`;
  const shop = await open(1000, 60);
  const orders = [], end = Date.now() + r.data.duration_sec * 1000;
  for (let i = 0; Date.now() < end; i++) { // people keep buying while payments are down
    const token = shop.tokens[i % shop.tokens.length];
    reserve(shop, token).then((h) => h.status === 200 && pay(token, h.data.reservation_id)).then((o) => o?.status === 200 && orders.push({ token, ...o.data }));
    say(line, `Payments are down. ${plural(orders.length, 'order is', 'orders are')} accepted and waiting. ${Math.ceil((end - Date.now()) / 1000)} s left.`);
    await sleep(400);
  }
  $('plug').classList.remove('out');
  say(line, 'Payments are back. The waiting orders are being finished.');
  ask();
  const ended = await Promise.all(orders.map((o) => settled(o, o.token)));
  const n = (s) => ended.filter((x) => x === s).length;
  say(line, `Payments are back. ${plural(n('CONFIRMED'), 'order')} went through late, and ${plural(ended.length - n('CONFIRMED'), 'order')} expired and gave the box back.`, 'good');
}

async function ask() {
  const box = $('answer');
  $('trace').replaceChildren();
  $('trace-title').hidden = true;
  box.textContent = 'Reading the logs and metrics.';
  const r = await call('POST', '/api/ops/ask', { body: { question: $('question').value } });
  if (r.status !== 200) {
    box.textContent = r.status === 429 ? `Too many questions at once. Ask again in ${r.retryAfter} s.` : `No answer: ${r.data.message}`;
    return;
  }
  const cause = Object.assign(document.createElement('p'), { className: 'cause' });
  cause.append(bold(r.data.headline));
  box.replaceChildren(cause, ...paragraphs(r.data.answer.replace(/\*\*Most likely cause:\*\*.*\n?/, '')));
  if (r.data.nearest_spike) {
    const again = Object.assign(document.createElement('button'), { type: 'button', textContent: `Ask about ${r.data.nearest_spike.at} instead` });
    again.onclick = () => { $('question').value = r.data.nearest_spike.question; ask(); };
    box.append(again);
  }
}

const bold = (text) => Object.assign(document.createElement('strong'), { textContent: text });

// paragraphs turns the answer's light markdown (**bold**, `id`, "- item") into elements. Text is only ever added
// as text, so nothing in a log line can become HTML.
function paragraphs(text) {
  const inline = (s) => s.split(/(\*\*.+?\*\*|`[^`]+`)/).filter(Boolean).map((part) => {
    if (part.startsWith('**')) return bold(part.slice(2, -2));
    if (!part.startsWith('`')) return document.createTextNode(part);
    const id = part.slice(1, -1);
    const button = Object.assign(document.createElement('button'), { type: 'button', className: 'id', textContent: id.slice(0, 8), title: `Follow request ${id}` });
    button.onclick = () => showRequest(id);
    return button;
  });
  const out = [];
  for (const line of text.split('\n').filter((l) => l.trim())) {
    if (line.startsWith('- ')) {
      if (out.at(-1)?.tagName !== 'UL') out.push(document.createElement('ul'));
      const li = document.createElement('li');
      li.append(...inline(line.slice(2)));
      out.at(-1).append(li);
    } else {
      const p = document.createElement('p');
      p.append(...inline(line.replace(/`, `/g, '` `').replace(' (open /api/ops/trace/<id>)', '')));
      out.push(p);
    }
  }
  return out;
}

async function showRequest(id) {
  const lines = await journey(id);
  $('trace-title').hidden = false;
  $('trace-title').textContent = lines.length ? `Request ${id.slice(0, 8)} through the services` : `No log lines are left for request ${id.slice(0, 8)}.`;
  $('trace').replaceChildren(...lines);
}

// ---------------------------------------------------------------- follow one order

// What the log lines of a purchase mean, in plain words.
const MEANING = {
  'gateway POST /api/cart/reserve': 'The buyer asks for a box',
  'inventory POST /internal/reservations': 'One box is held for this buyer',
  'gateway POST /api/checkout': 'The buyer taps Pay',
  'checkout POST /internal/checkout': 'An order is created',
  'inventory POST /internal/reservations/{id}/hold': 'The box is kept while the payment runs',
  'payment-mock POST /v1/payments': 'The provider starts the payment',
  'gateway POST /api/payments/webhook': 'The provider reports back, signed',
  'checkout POST /internal/payments/webhook': 'The signature is checked and the order settled',
  'inventory POST /internal/reservations/{id}/confirm': 'The box counts as sold',
  'catalog inventory.stock.reserved': 'The app shows one box less',
  'catalog inventory.stock.sold': 'The sale counts for reorder suggestions',
  'notification checkout.order.created': 'The new order is noted',
  'notification checkout.order.confirmed': 'The confirmation is on record',
  'checkout checkout_started': 'The order waits for its payment',
  'checkout webhook_processed': 'The result is saved with the order',
};
const ORDER = ['gateway', 'checkout', 'inventory', 'payment-mock', 'catalog', 'notification']; // callers before the called

// journey turns one request's log lines from all services into list items, in the order the work began.
async function journey(id) {
  const { data } = await call('GET', `/api/ops/trace/${encodeURIComponent(id)}`);
  const lines = (data.lines ?? []).map((l) => {
    const http = l.kind === 'http', failed = http && l.status >= 400;
    const name = http ? `${l.service} ${l.method} ${l.route}` : `${l.service} ${l.event === 'event_applied' ? l.type : l.event}`;
    const error = l.err ? `: ${l.err.replace(/:?\s*\{[\s\S]*$/, '')}` : '';
    return {
      start: Date.parse(l.time) - (http ? l.duration_ms : 0),
      service: l.service,
      text: failed ? (l.status >= 500 ? 'Fails' : 'Refuses') : MEANING[name] ?? (http ? 'Answers a call' : `${l.msg}${error}`),
      detail: http ? `${l.method} ${l.route} answered ${l.status} in ${l.duration_ms} ms` : l.event === 'event_applied' ? `event ${l.type}, applied ${l.after_ms} ms after it happened` : l.event,
    };
  }).sort((a, b) => a.start - b.start || ORDER.indexOf(a.service) - ORDER.indexOf(b.service));
  return lines.map((l) => {
    const li = document.createElement('li');
    li.append(...[`${l.start - lines[0].start} ms`, l.service, l.text, l.detail].map((t) => Object.assign(document.createElement('span'), { textContent: t })));
    return li;
  });
}

const lamps = [...document.querySelectorAll('#route li')];

// playBack shows the steps with the pauses they really had, and lights the lamp of the service that did each one.
async function playBack(steps) {
  const quick = matchMedia('(prefers-reduced-motion: reduce)').matches;
  let before = 0;
  for (const li of steps) {
    const at = parseInt(li.firstChild.textContent, 10), service = li.children[1].textContent;
    if (!quick) await sleep(Math.min(1500, Math.max(90, at - before))); // steps a few ms apart would be invisible
    before = at;
    for (const l of lamps) {
      l.classList.toggle('now', l.dataset.service === service);
      if (l.dataset.service === service) l.classList.add('on');
    }
    $('journey').append(li);
  }
  lamps.forEach((l) => l.classList.remove('now'));
}

async function followOne() {
  const line = $('follow-status'), trace = `trace-${newId()}`; // this prefix asks every service to log the whole request
  $('journey').replaceChildren();
  lamps.forEach((l) => l.classList.remove('on', 'now'));
  say(line, 'Buying a box.');
  const { token, reservation } = await heldBox(trace);
  const status = await settled((await pay(token, reservation, { trace })).data, token);
  say(line, `The order is ${status}. Collecting the logs.`);
  await sleep(1500); // log lines are shipped every half second
  const steps = await journey(trace);
  if (steps.length) say(line, 'Playing it back at the speed it happened.');
  await playBack(steps);
  say(line, steps.length ? `The order is ${status}. It took ${plural(steps.length, 'step')}, found by its correlation id ${trace}.` : 'Too many orders were followed just now. Try again in a few seconds.', steps.length ? 'good' : 'bad');
}

// ---------------------------------------------------------------- bonus features

const ME = { lat: 12.9748, lng: 77.6385 };
const km = (s) => { // great-circle distance from ME
  const rad = Math.PI / 180, half = (a, b) => Math.sin(((a - b) * rad) / 2) ** 2;
  return 12742 * Math.asin(Math.sqrt(half(s.lat, ME.lat) + Math.cos(ME.lat * rad) * Math.cos(s.lat * rad) * half(s.lng, ME.lng)));
};
const STORES = [
  { name: 'Indiranagar', lat: 12.9719, lng: 77.6412, stock: 0 },
  { name: 'Koramangala', lat: 12.9352, lng: 77.6245, stock: 5 },
  { name: 'Hebbal', lat: 13.0354, lng: 77.5988, stock: 9 },
];

// The map is drawn from the same coordinates the API gets. Rings show the distance from you.
const PX = 24; // pixels for a kilometre
const spot = (s) => [215 + (s.lng - ME.lng) * 108.5 * PX, 235 - (s.lat - ME.lat) * 111.2 * PX];
function drawMap(picked) {
  const el = (name, attrs, text) => {
    const e = document.createElementNS('http://www.w3.org/2000/svg', name);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (text) e.textContent = text;
    return e;
  };
  const [x, y] = spot(ME), out = [];
  for (const d of [2, 4, 6, 8]) out.push(el('circle', { cx: x, cy: y, r: d * PX, class: 'ring' }), el('text', { x: x + d * PX * 0.766 + 3, y: y + d * PX * 0.643 + 12, class: 'km' }, `${d} km`));
  if (picked) { const [px, py] = spot(picked); out.push(el('path', { d: `M${px} ${py}Q${(px + x) / 2 - 60} ${(py + y) / 2} ${x} ${y}`, class: 'way', pathLength: 1 })); }
  for (const s of STORES) {
    const [sx, sy] = spot(s), g = el('g', { class: `store ${s.stock ? 'full' : 'empty'} ${s === picked ? 'picked' : ''}` });
    const near = s.name === 'Indiranagar', tx = near ? sx + 22 : sx - 20;
    g.append(el('path', { d: `M${sx - 13} ${sy - 3}h26v14h-26z M${sx - 17} ${sy - 3}l5-10h24l5 10z` }), el('text', { x: tx, y: sy + 4, 'text-anchor': near ? 'start' : 'end' }, `${s.name}: ${s.stock || 'none'}`));
    out.push(g);
  }
  out.push(el('circle', { cx: x, cy: y, r: 7, class: 'me' }), el('text', { x: x - 12, y: y - 8, class: 'you', 'text-anchor': 'end' }, 'You'));
  $('map').replaceChildren(...out);
}
drawMap();

async function findNearest() {
  drawMap();
  const run = newId().slice(0, 8), product_id = `diya-set-${run}`;
  let token;
  for (const s of STORES) token = (await open(s.stock, 1, { product_id, store_id: `${s.name.toLowerCase()}-${run}`, lat: s.lat, lng: s.lng })).tokens[0];
  const r = await call('POST', '/api/cart/reserve-nearest', { token, body: { product_id, qty: 1, lat: ME.lat, lng: ME.lng } });
  $('stores').replaceChildren(...STORES.map((s) => {
    const li = document.createElement('li');
    li.classList.toggle('picked', r.data.store_id === `${s.name.toLowerCase()}-${run}`);
    li.append(s.name, ...[plural(s.stock, 'box', 'boxes'), `${km(s).toFixed(1)} km`].map((t) => Object.assign(document.createElement('span'), { textContent: t })));
    return li;
  }));
  const picked = STORES.find((s) => r.data.store_id === `${s.name.toLowerCase()}-${run}`);
  drawMap(picked);
  say($('nearest-status'), picked ? `Your box comes from ${picked.name}, ${r.data.distance_km.toFixed(1)} km away.` : `No store could help: ${r.data.message}`, picked ? 'good' : 'bad');
}

async function suggestReorder() {
  const line = $('restock-status');
  if (!lastSale) throw new Error('Nothing has sold yet. Start the sale at the top first.');
  const r = await call('GET', `/api/stores/${lastSale.store_id}/restock-suggestions`, { token: lastSale.tokens[0] });
  const s = r.data.suggestions?.find((x) => x.product_id === lastSale.product_id);
  if (!s?.velocity_per_min) throw new Error('The sales figures are still on their way. Try again in a second.');
  say(line, `${s.name}: ${plural(s.available, 'box', 'boxes')} left, selling ${s.velocity_per_min} a minute. Order ${s.suggested_restock_qty} to last the next hour.`, 'good');
}

// ---------------------------------------------------------------- wiring

const preview = () => { headline(wanted()); setStage(wanted()); };
$('boxes').oninput = $('buyers').oninput = preview;
$('sale-form').onsubmit = (e) => { e.preventDefault(); busy($('start'), $('sale-status'), runSale); };
$('break-form').onsubmit = (e) => { e.preventDefault(); busy($('break'), $('break-status'), breakPayments); };
$('ask-form').onsubmit = (e) => { e.preventDefault(); busy($('ask'), $('answer'), ask); };
$('follow').onclick = () => busy($('follow'), $('follow-status'), followOne);
$('nearest').onclick = () => busy($('nearest'), $('nearest-status'), findNearest);
$('restock').onclick = () => busy($('restock'), $('restock-status'), suggestReorder);
preview();
