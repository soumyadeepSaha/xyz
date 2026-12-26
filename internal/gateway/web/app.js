// The judges' page. It has no special access: every button calls the public API, like any other client. What the night
// outside the shop looks like is in scene.js; it only draws what happens here.
const { createScene } = await import(document.body.dataset.scene);
const $ = (id) => document.getElementById(id);
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
const newId = () => [...crypto.getRandomValues(new Uint8Array(16))].map((b) => b.toString(16).padStart(2, '0')).join('');
const zone = document.body.dataset.zone;
const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;
const calm = matchMedia('(prefers-reduced-motion: reduce)').matches;
const nth = (n) => `${n}${n % 100 > 10 && n % 100 < 14 ? 'th' : ['th', 'st', 'nd', 'rd'][n % 10] ?? 'th'}`;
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

// ---------------------------------------------------------------- sound, only when asked for

let audio = null;
function noise(seconds, volume, pan, from, to) {
  if (!audio || audio.playing > 24) return;
  const { ctx } = audio, now = ctx.currentTime, src = ctx.createBufferSource(), low = ctx.createBiquadFilter(), gain = ctx.createGain(), side = ctx.createStereoPanner();
  src.buffer = audio.hiss; src.loop = true;
  low.type = 'lowpass'; low.frequency.setValueAtTime(from, now); low.frequency.exponentialRampToValueAtTime(to, now + seconds);
  gain.gain.setValueAtTime(volume, now); gain.gain.exponentialRampToValueAtTime(0.0001, now + seconds);
  side.pan.value = Math.max(-1, Math.min(1, pan * 2 - 1));
  src.connect(low).connect(gain).connect(side).connect(audio.out);
  audio.playing++; src.onended = () => audio.playing--;
  src.start(now, Math.random()); src.stop(now + seconds);
}
const thump = (pan, big = 1) => { noise(0.7 * big, 0.5 * big, pan, 1400, 70); setTimeout(noise, 180, 0.5, 0.07, pan, 9000, 3000); };
const whistle = (pan) => noise(0.35, 0.05, pan, 900, 6000);
$('sound').onclick = async () => {
  if (!audio) {
    const ctx = new AudioContext(), hiss = ctx.createBuffer(1, ctx.sampleRate * 2, ctx.sampleRate), out = ctx.createDynamicsCompressor();
    hiss.getChannelData(0).forEach((_, i, d) => { d[i] = Math.random() * 2 - 1; });
    out.connect(ctx.destination);
    audio = { ctx, hiss, out, playing: 0 };
    thump(0.5);
  } else {
    await audio.ctx.close();
    audio = null;
  }
  $('sound').textContent = audio ? 'Turn sound off' : 'Turn sound on';
  $('sound').setAttribute('aria-pressed', Boolean(audio));
};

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

const scene = createScene($('night'), $('stage'), { burst: thump, launch: whistle });

// Everybody in the crowd is one real buyer. You are one of them, and the page remembers what happened to each.
let me = -1, stories = [], myTrace = null;
function story(i, you) {
  const s = stories[i], who = you ? 'You' : `Buyer ${i + 1}`, your = you ? 'Your' : 'The';
  if (!s) return you ? `You are buyer ${i + 1}. Tap anyone to be them instead.` : `Buyer ${i + 1}`;
  if (!s.rank) return s.waited ? `${who} ${you ? 'were' : 'was'} asked to wait a moment.` : `${who} asked for a box.`;
  const answer = `${who} ${you ? 'were' : 'was'} answered ${nth(s.rank)}, after ${seconds(s.ms)}`;
  if (s.state === 'holding') return `${answer}. A box is held, and now it is paid.`;
  if (s.state === 'bought') return `${answer}, and got a box. ${your} order ${s.order.slice(0, 8)} is paid.`;
  return s.order ? `${answer}, but the payment did not go through.` : `${answer}. The boxes were gone, and nothing was charged.`;
}
function be(i) {
  me = i;
  scene.be(i);
  tellMe();
}
function tellMe() {
  const s = stories[me];
  if ($('me').textContent !== story(me, true)) $('me').textContent = story(me, true);
  $('me-steps').hidden = !(myTrace?.i === me && s?.rank && s.state !== 'holding');
}
const stageBox = $('stage'), tip = $('tip');
stageBox.onpointermove = (e) => {
  const i = e.pointerType === 'touch' ? -1 : scene.near(e.clientX, e.clientY);
  scene.point(i);
  stageBox.classList.toggle('over', i >= 0);
  tip.hidden = i < 0 || i === me;
  if (tip.hidden) return;
  const p = scene.placed(i);
  tip.textContent = story(i);
  tip.style.left = `${Math.min(stageBox.clientWidth - 130, Math.max(130, p.x))}px`;
  tip.style.top = `${p.y}px`;
};
stageBox.onpointerleave = () => { scene.point(-1); tip.hidden = true; };
stageBox.onclick = (e) => { const i = scene.near(e.clientX, e.clientY, 30); if (i >= 0) { be(i); tip.hidden = true; } };
$('me-other').onclick = () => be(Math.floor(Math.random() * wanted().buyers));

// setStage fills the shelf and calls the crowd, then keeps the counts and the picture in step with the answers.
function setStage({ boxes, buyers }) {
  stories = [];
  myTrace = null;
  scene.reset(boxes, buyers);
  if (me < 0) me = Math.floor(Math.random() * buyers);
  be(me % buyers);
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
      if (stories[i]) stories[i].state = state;
      if (i === me) tellMe();
      show();
    },
    take(i) { left--; scene.take(i); show(); },
    putBack() { left++; scene.putBack(); show(); },
  };
}

async function runSale() {
  const want = wanted();
  const line = $('sale-status');
  $('boxes').disabled = $('buyers').disabled = $('me-other').disabled = true;
  headline(want);
  const stage = setStage(want);
  say(line, 'Filling the shelf and calling the buyers.');
  const shop = await open(want.boxes, want.buyers);
  const holders = [], waited = new Set();
  let answered = 0, refused = 0;
  const started = performance.now();
  stories = shop.tokens.map(() => ({}));
  myTrace = { i: me, id: `trace-${newId()}` }; // this prefix asks every service to log the whole request
  tellMe();
  scene.rush();
  const counts = document.querySelector('.me'); // on a phone the shop is below the button
  if (counts.getBoundingClientRect().bottom > innerHeight) counts.scrollIntoView({ block: 'end', behavior: calm ? 'auto' : 'smooth' });
  const lineUp = shop.tokens.map((_, i) => i).sort(() => Math.random() - 0.5); // nobody knows who gets through first
  await Promise.all(lineUp.map(async (i) => {
    const token = shop.tokens[i];
    const r = await reserve(shop, token, () => { waited.add(i); stories[i].waited = true; stage.person(i, 'waiting'); }, i === myTrace.i ? myTrace.id : undefined);
    Object.assign(stories[i], { rank: ++answered, ms: performance.now() - started });
    if (r.status === 200) {
      stage.take(i);
      stage.person(i, 'holding');
      holders.push({ i, token, reservation: r.data.reservation_id });
    } else {
      if (r.status !== 409) refused++;
      stage.person(i, 'late');
    }
    say(line, `${answered} of ${want.buyers} buyers have their answer.`);
  }));
  const took = performance.now() - started;
  scene.calm();
  say(line, `${plural(holders.length, 'buyer holds', 'buyers hold')} a box. Now they pay.`);
  await Promise.all(holders.map(async (h) => {
    const r = await pay(h.token, h.reservation, { trace: h.i === myTrace.i ? myTrace.id : undefined });
    stories[h.i].order = r.data.id;
    const status = r.status === 200 ? await settled(r.data, h.token) : 'FAILED';
    if (h.i === myTrace.i) myTrace.status = status;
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
  async taps(row) {
    // Every tap in three seconds becomes a real request with the same key, sent as soon as the box is held.
    const button = row.querySelector('button'), line = row.querySelector('.outcome'), key = newId(), sent = [];
    let taps = 0, send = null;
    const tap = () => {
      if (taps >= 40) return;
      say(line, `${plural(++taps, 'tap')}. Keep tapping.`);
      if (!calm) row.querySelector('svg').animate([{ transform: 'scale(0.94)' }, { transform: 'none' }], 130);
      send?.();
    };
    button.disabled = false;
    button.onclick = tap;
    tap();
    const end = sleep(3000);
    try {
      const { token, reservation } = await heldBox();
      send = () => sent.push(pay(token, reservation, { key }));
      for (let i = 0; i < taps; i++) send();
      await end;
    } finally {
      button.disabled = true;
      button.onclick = row.start;
    }
    const answers = await Promise.all(sent);
    const orders = new Set(answers.filter((a) => a.status === 200).map((a) => a.data.id));
    return [orders.size === 1, taps === 1 ? '1 tap, 1 order. Tap faster to make it harder.' : `${taps} taps, ${plural(orders.size, 'order')}. Every tap got the same order back.`, 'Charged once'];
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

const svg = (name, attrs = {}, text) => {
  const e = document.createElementNS('http://www.w3.org/2000/svg', name);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  if (text) e.textContent = text;
  return e;
};

// A fuse burns for as long as the server really takes, so its speed is only a guess until the answer is there.
function fuseOn(row) {
  const cord = svg('path', { d: 'M150 62C148 26 176 40 190 26S214 4 232 12', pathLength: 1 }), glow = svg('circle', { r: 11, class: 'glow' }), tip = svg('circle', { r: 5 });
  const el = svg('svg', { viewBox: '0 0 240 64', class: 'fuse', 'aria-hidden': 'true' });
  el.append(cord, glow, tip);
  row.append(el);
  const long = cord.getTotalLength();
  let run = 0;
  const show = (left, lit) => {
    const p = cord.getPointAtLength(long * left);
    cord.setAttribute('stroke-dasharray', `${left} 2`);
    for (const c of [glow, tip]) { c.setAttribute('cx', p.x + (lit ? Math.random() * 2 : 0)); c.setAttribute('cy', p.y); }
    glow.setAttribute('r', lit ? 9 + Math.random() * 6 : 0); tip.setAttribute('r', lit ? 5 : 0);
  };
  show(1);
  return {
    light(guess) {
      const mine = ++run, t0 = performance.now();
      const step = (t) => { if (mine !== run) return; show(Math.max(0.05, Math.exp(-(t - t0) / guess)), true); requestAnimationFrame(step); };
      requestAnimationFrame(step);
    },
    out() { run++; show(0); },
  };
}

// crackle throws paper and sparks from the middle of an element
function crackle(el) {
  thump(0.5, 0.8);
  if (calm) return;
  for (let i = 0; i < 34; i++) {
    const bit = document.createElement('i'), a = Math.random() * 6.283, far = 70 + Math.random() * 130;
    bit.className = `bit c${i % 4}`;
    el.append(bit);
    bit.animate([{ transform: 'translate(0, 0) scale(1.3)', opacity: 1 }, { transform: `translate(${Math.cos(a) * far}px, ${Math.sin(a) * far * 0.8}px) rotate(${a * 200}deg)`, opacity: 1, offset: 0.55 }, { transform: `translate(${Math.cos(a) * far * 1.15}px, ${Math.sin(a) * far * 0.8 + 90}px) rotate(${a * 400}deg)`, opacity: 0 }],
      { duration: 700 + Math.random() * 600, easing: 'cubic-bezier(0.1, 0.7, 0.4, 1)' }).onfinish = () => bit.remove();
  }
}

const GUESS = { taps: 1300, decline: 900, lost: 4500, fake: 300 };
for (const row of document.querySelectorAll('[data-try]')) {
  const button = row.querySelector('button'), line = row.querySelector('.outcome'), stamp = row.querySelector('.stamp'), fuse = fuseOn(row);
  row.start = () => busy(button, line, async () => {
    stamp.className = 'stamp';
    say(line, 'The fuse is lit.');
    fuse.light(GUESS[row.dataset.try]);
    try {
      const [ok, text, mark] = await tries[row.dataset.try](row);
      say(line, text, ok ? 'good' : 'bad');
      stamp.textContent = ok ? mark : 'It broke';
      stamp.classList.add('down');
      crackle(row);
    } finally {
      fuse.out();
    }
  });
  button.onclick = row.start;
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
  $('ops').classList.add('dark'); // the lights go out with the payments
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
  $('ops').classList.remove('dark');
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
  box.replaceChildren(cause, ...paragraphs(r.data.answer.replace(/\*\*Most likely cause:\*\*.*\n?/, ''), r.data.sample_traces ?? []));
  const by = document.createElement('p');
  by.className = 'by';
  by.textContent = r.data.mode === 'ai' ? `Found by rules, then looked into and worded by ${r.data.model}.` : 'Worked out by rules from the logs and metrics, without an AI model.';
  box.append(by);
  if (r.data.nearest_spike) {
    const again = Object.assign(document.createElement('button'), { type: 'button', textContent: `Ask about ${r.data.nearest_spike.at} instead` });
    again.onclick = () => { $('question').value = r.data.nearest_spike.question; ask(); };
    box.append(again);
  }
}

const bold = (text) => Object.assign(document.createElement('strong'), { textContent: text });

// paragraphs turns the answer's light markdown (**bold**, `id`, "- item") into elements. Text is only ever added
// as text, so nothing in a log line can become HTML.
function paragraphs(text, ids = []) {
  const inline = (s) => s.split(/(\*\*.+?\*\*|`[^`]+`)/).filter(Boolean).map((part) => {
    if (part.startsWith('**')) return bold(part.slice(2, -2));
    if (!part.startsWith('`')) return document.createTextNode(part);
    const id = part.slice(1, -1);
    if (!ids.includes(id) && !/^(trace-[\w-]+|[0-9a-f]{8}-[0-9a-f-]{27})$/i.test(id)) return Object.assign(document.createElement('code'), { textContent: id });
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
const REFUSAL = {
  '429 /api/cart/reserve': 'The buyer is asked to wait a moment',
  '429 /internal/reservations': 'Too busy, so the buyer has to wait',
  '409 /api/cart/reserve': 'The buyer hears that the boxes are gone',
  '409 /internal/reservations': 'The shelf is empty',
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
      text: failed ? REFUSAL[`${l.status} ${l.route}`] ?? (l.status >= 500 ? 'Fails' : 'Refuses') : MEANING[name] ?? (http ? 'Answers a call' : `${l.msg}${error}`),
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
const runner = Object.assign(document.createElement('i'), { className: 'runner' });
let steps = [], playing = 0;

// showStep lights the lantern of the service that did step n, and those before it. Later steps wait in the dark.
function showStep(n) {
  const now = steps[n - 1]?.children[1].textContent, seen = new Set(steps.slice(0, n).map((li) => li.children[1].textContent));
  for (const l of lamps) {
    l.classList.toggle('on', seen.has(l.dataset.service));
    l.classList.toggle('now', l.dataset.service === now);
    if (l.dataset.service === now) { runner.style.left = `${l.offsetLeft + l.offsetWidth / 2}px`; runner.style.top = `${l.offsetTop}px`; }
  }
  $('route').classList.toggle('running', Boolean(now));
  steps.forEach((li, i) => { li.classList.toggle('later', i >= n); li.classList.toggle('at', i === n - 1); });
  $('scrub').value = n;
}

function onlyService(name) {
  lamps.forEach((l) => { const on = l.dataset.service === name && !l.classList.contains('only'); l.classList.toggle('only', on); l.firstChild.setAttribute('aria-pressed', on); });
  const picked = lamps.find((l) => l.classList.contains('only'));
  $('journey').classList.toggle('picked', Boolean(picked));
  steps.forEach((li) => li.classList.toggle('other', Boolean(picked) && li.children[1].textContent !== name));
  if (steps.length) $('scrub-text').textContent = picked ? `${picked.textContent} did ${plural(steps.filter((li) => !li.classList.contains('other')).length, 'step')} of ${steps.length}. Press it again to see all.` : HOW;
}
const HOW = $('scrub-text').textContent;
for (const l of lamps) l.firstChild.onclick = () => onlyService(l.dataset.service);
$('route').append(runner);
$('scrub').oninput = () => { playing++; showStep(Number($('scrub').value)); };

// replay collects one request's steps and shows them with the pauses they really had.
async function replay(trace, status) {
  const line = $('follow-status'), mine = ++playing;
  say(line, `${status} Collecting the logs.`);
  await sleep(1500); // log lines are shipped every half second
  steps = await journey(trace);
  if (!steps.length) { say(line, 'Too many orders were followed just now. Try again in a few seconds.', 'bad'); return; }
  $('journey').replaceChildren(...steps);
  onlyService(null);
  $('scrub').max = steps.length;
  $('scrub-label').hidden = false;
  say(line, 'Playing it back at the speed it happened.');
  for (let n = 1; n <= steps.length && mine === playing; n++) {
    const at = parseInt(steps[n - 1].firstChild.textContent, 10);
    showStep(n);
    if (!calm) await sleep(Math.min(1500, Math.max(110, (parseInt(steps[n]?.firstChild.textContent, 10) || at) - at)));
  }
  say(line, `${status} It took ${plural(steps.length, 'step')}${steps.length > 1 ? ` in ${seconds(parseInt(steps.at(-1).firstChild.textContent, 10))}` : ''}, found by its correlation id ${trace}.`, 'good');
}

function clearRoute() {
  playing++;
  steps = [];
  $('journey').replaceChildren();
  $('scrub-label').hidden = true;
  onlyService(null);
  showStep(0);
}

async function followOne() {
  const trace = `trace-${newId()}`;
  clearRoute();
  say($('follow-status'), 'Buying a box.');
  const { token, reservation } = await heldBox(trace);
  await replay(trace, `The order is ${await settled((await pay(token, reservation, { trace })).data, token)}.`);
}

// the buyer you were in the sale was followed all along
async function followMe() {
  const { id, status } = myTrace;
  clearRoute();
  $('follow-title').scrollIntoView({ behavior: calm ? 'auto' : 'smooth' });
  await replay(id, status ? `Your order is ${status}.` : 'You were too late, so there is no order.');
}

// ---------------------------------------------------------------- bonus features

const START = { lat: 12.9748, lng: 77.6385 }; // Indiranagar
let here = START;
const km = (s) => { // great-circle distance from where you are
  const rad = Math.PI / 180, half = (a, b) => Math.sin(((a - b) * rad) / 2) ** 2;
  return 12742 * Math.asin(Math.sqrt(half(s.lat, here.lat) + Math.cos(here.lat * rad) * Math.cos(s.lat * rad) * half(s.lng, here.lng)));
};
const STORES = [
  { name: 'Indiranagar', lat: 12.9719, lng: 77.6412, stock: 0, full: 5 },
  { name: 'Koramangala', lat: 12.9352, lng: 77.6245, stock: 5, full: 5 },
  { name: 'Hebbal', lat: 13.0354, lng: 77.5988, stock: 9, full: 9 },
];

// The map is drawn from the same coordinates the API gets. Rings show the distance from you.
const PX = 24; // pixels for a kilometre
const spot = (s) => [215 + (s.lng - START.lng) * 108.5 * PX, 235 - (s.lat - START.lat) * 111.2 * PX];
const unspot = (x, y) => ({ lng: START.lng + (x - 215) / (108.5 * PX), lat: START.lat - (y - 235) / (111.2 * PX) });
const map = $('map'), rings = svg('g'), way = svg('path', { class: 'way', pathLength: 1 }), you = svg('g', { class: 'you', tabindex: 0, role: 'button', 'aria-label': 'You. Move with the arrow keys, then press Enter to find a box.' });
for (const d of [2, 4, 6, 8]) rings.append(svg('circle', { r: d * PX, class: 'ring' }), svg('text', { x: d * PX * 0.766 + 3, y: d * PX * 0.643 + 12, class: 'km' }, `${d} km`));
you.append(svg('circle', { r: 26, class: 'grab' }), svg('circle', { r: 10, class: 'dot' }), svg('text', { x: 0, y: 30, 'text-anchor': 'middle' }, 'You'));
map.append(rings, way);
for (const s of STORES) {
  const [x, y] = spot(s), g = svg('g', { tabindex: 0, role: 'button' });
  g.append(svg('circle', { cx: x, cy: y, r: 24, class: 'grab' }), svg('path', { d: `M${x - 13} ${y - 3}h26v14h-26z M${x - 17} ${y - 3}l5-10h24l5 10z` }), svg('text', { x: x + 22, y: y - 1 }), svg('text', { x: x + 22, y: y + 15, class: 'far' }));
  if (x > 260) g.querySelectorAll('text').forEach((t) => { t.setAttribute('x', x - 22); t.setAttribute('text-anchor', 'end'); });
  g.onclick = () => mapWork(() => refill(s));
  g.onkeydown = (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); g.onclick(); } };
  s.el = g;
  map.append(g);
}
map.append(you);

function drawMap(picked) {
  const [x, y] = spot(here);
  rings.setAttribute('transform', `translate(${x} ${y})`);
  you.setAttribute('transform', `translate(${x} ${y})`);
  for (const s of STORES) {
    s.el.setAttribute('class', `store ${s.stock ? 'full' : 'empty'} ${s === picked ? 'picked' : ''}`);
    s.el.setAttribute('aria-label', `${s.name}, ${plural(s.stock, 'box', 'boxes')}. Press to ${s.stock ? 'empty' : 'fill'} it.`);
    const [name, far] = s.el.querySelectorAll('text');
    name.textContent = `${s.name}: ${s.stock || 'empty'}`;
    far.textContent = `${km(s).toFixed(1)} km`;
  }
  way.removeAttribute('d');
  if (!picked) return;
  const [px, py] = spot(picked), bend = Math.hypot(px - x, py - y) * 0.25;
  way.replaceWith(way); // starts its animation again
  way.setAttribute('d', `M${px} ${py}Q${(px + x) / 2 - bend} ${(py + y) / 2} ${x} ${y}`);
}
drawMap();

// The three stores are real ones on the server, opened when the map is first used. Every box you find is held for you,
// so the shelves really get emptier.
let town = null, mapBusy = false;
const buyersLeft = () => town?.tokens.length;
const shelve = (s, users = 1) => open(s.stock, users, { product_id: town.product_id, store_id: s.id, lat: s.lat, lng: s.lng });
async function openStores() {
  if (buyersLeft()) return;
  const run = newId().slice(0, 8);
  town = { product_id: `diya-set-${run}`, tokens: [] };
  for (const s of STORES) s.id = `${s.name.toLowerCase()}-${run}`;
  town.tokens = (await Promise.all(STORES.map((s, i) => shelve(s, i ? 1 : 25))))[0].tokens;
}
async function mapWork(work) {
  if (mapBusy) return;
  mapBusy = true;
  map.classList.add('wait');
  await busy($('nearest'), $('nearest-status'), work);
  map.classList.remove('wait');
  mapBusy = false;
}
async function refill(s) {
  await openStores();
  s.stock = s.stock ? 0 : s.full;
  await shelve(s);
  await findNearest();
}
async function findNearest() {
  drawMap();
  await openStores();
  const r = await call('POST', '/api/cart/reserve-nearest', { token: town.tokens.pop(), body: { product_id: town.product_id, qty: 1, ...here } });
  const picked = STORES.find((s) => r.data.store_id === s.id);
  if (picked) picked.stock--;
  drawMap(picked);
  const passed = picked && STORES.filter((s) => km(s) < km(picked)).map((s) => s.name);
  say($('nearest-status'), picked ? `Your box comes from ${picked.name}, ${r.data.distance_km.toFixed(1)} km away.${passed.length ? ` ${passed.join(' and ')} ${passed.length > 1 ? 'are' : 'is'} closer, but empty.` : ''}` : STORES.some((s) => s.stock) ? `No box was found: ${r.data.message}` : 'Every store is empty. Press one to fill it.', picked ? 'good' : 'bad');
}

you.onpointerdown = (e) => { if (mapBusy) return; you.setPointerCapture(e.pointerId); you.classList.add('held'); e.preventDefault(); };
you.onpointermove = (e) => {
  if (!you.classList.contains('held')) return;
  const p = new DOMPoint(e.clientX, e.clientY).matrixTransform(map.getScreenCTM().inverse());
  here = unspot(Math.min(400, Math.max(20, p.x)), Math.min(385, Math.max(35, p.y)));
  drawMap();
};
you.onpointerup = you.onpointercancel = () => { if (you.classList.contains('held')) { you.classList.remove('held'); mapWork(findNearest); } };
you.onkeydown = (e) => {
  const by = { ArrowLeft: [-12, 0], ArrowRight: [12, 0], ArrowUp: [0, -12], ArrowDown: [0, 12] }[e.key];
  if (e.key === 'Enter' || by) e.preventDefault();
  if (e.key === 'Enter') mapWork(findNearest);
  if (!by || mapBusy) return;
  const [x, y] = spot(here);
  here = unspot(Math.min(400, Math.max(20, x + by[0])), Math.min(385, Math.max(35, y + by[1])));
  drawMap();
};

async function suggestReorder() {
  const line = $('restock-status');
  if (!lastSale) throw new Error('Nothing has sold yet. Start the sale at the top first.');
  const r = await call('GET', `/api/stores/${lastSale.store_id}/restock-suggestions`, { token: lastSale.tokens[0] });
  const s = r.data.suggestions?.find((x) => x.product_id === lastSale.product_id);
  if (!s?.velocity_per_min) throw new Error('The sales figures are still on their way. Try again in a second.');
  say(line, `${s.name}: ${plural(s.available, 'box', 'boxes')} left, selling ${s.velocity_per_min} a minute. Order ${s.suggested_restock_qty} to last the next hour.`, 'good');
  $('pile').replaceChildren(...Array.from({ length: Math.min(400, s.suggested_restock_qty) }, (_, i) => { const box = document.createElement('i'); box.style.animationDelay = `${i * 6}ms`; return box; }));
}

// ---------------------------------------------------------------- wiring

const preview = () => { const w = wanted(); $('boxes-n').textContent = w.boxes; $('buyers-n').textContent = w.buyers; headline(w); setStage(w); };
$('boxes').oninput = $('buyers').oninput = () => { if (!$('start').disabled) preview(); };
$('me-steps').onclick = () => busy($('me-steps'), $('follow-status'), followMe);
$('sale-form').onsubmit = (e) => { e.preventDefault(); busy($('start'), $('sale-status'), runSale).then(() => { $('boxes').disabled = $('buyers').disabled = $('me-other').disabled = false; }); };
$('break-form').onsubmit = (e) => { e.preventDefault(); busy($('break'), $('break-status'), breakPayments); };
$('ask-form').onsubmit = (e) => { e.preventDefault(); busy($('ask'), $('answer'), ask); };
$('follow').onclick = () => busy($('follow'), $('follow-status'), followOne);
$('nearest').onclick = () => mapWork(findNearest);
$('restock').onclick = () => busy($('restock'), $('restock-status'), suggestReorder);
preview();
