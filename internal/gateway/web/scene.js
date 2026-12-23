// The night outside the shop. It shows the sale as it happens and nothing else: a box leaves the shelf when a buyer holds
// it, a firework goes up when an order is CONFIRMED, and the sparks at the end spell the number the database counted.
const TAU = Math.PI * 2;
const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
const FIRE = ['#ffc21a', '#ff4f9a', '#3fe0cf', '#ff7a3c', '#fff3d6', '#b58cff'];
const CLOTHES = ['#c84c7c', '#d98a2b', '#2f9c93', '#6f5fd0', '#d8cdbb', '#b8452f', '#4d78cf'];
const lerp = (a, b, t) => a + (b - a) * t;
const ease = (t) => 1 - (1 - t) ** 3;

// random numbers that are the same on every visit, so the town does not change shape when the window does
function seeded(seed) {
  return () => { seed = (seed * 1664525 + 1013904223) >>> 0; return seed / 2 ** 32; };
}

function layer(w, h, scale, draw) {
  const c = Object.assign(document.createElement('canvas'), { width: Math.max(1, w * scale), height: Math.max(1, h * scale) });
  const g = c.getContext('2d');
  g.scale(scale, scale);
  draw(g);
  return c;
}

// spark is one soft dot of light per colour, drawn once and then copied: much cheaper than a gradient per particle.
const sparks = new Map();
function spark(color) {
  if (!sparks.has(color)) sparks.set(color, layer(32, 32, 1, (g) => {
    const r = g.createRadialGradient(16, 16, 0, 16, 16, 16);
    r.addColorStop(0, '#fff'); r.addColorStop(0.16, color); r.addColorStop(0.45, `${color}55`); r.addColorStop(1, `${color}00`);
    g.fillStyle = r; g.fillRect(0, 0, 32, 32);
  }));
  return sparks.get(color);
}

function drawBox(g, x, y, s) {
  g.fillStyle = '#ff2e88'; g.fillRect(x, y + s * 0.24, s, s * 0.76);
  g.fillStyle = '#b3125c'; g.fillRect(x - s * 0.04, y, s * 1.08, s * 0.28);
  g.fillStyle = '#ffe3a0'; g.fillRect(x + s * 0.42, y, s * 0.16, s);
}

export function createScene(canvas, stage, on = {}) {
  const ctx = canvas.getContext('2d');
  let W = 0, H = 0, dpr = 1, at = null; // at: where things stand, worked out by layout()
  let town = null, want = { boxes: 50, buyers: 500 }, left = 50, rushing = false;
  let people = [], flying = [], rockets = [], parts = [], word = null, queue = [], nextLaunch = 0, flash = 0;
  let me = 0, over = -1, warm = 0; // the buyer you are, the one pointed at, and until when to draw smoothly

  // ---- where everything stands

  function layout() {
    const box = canvas.getBoundingClientRect(), s = stage.getBoundingClientRect();
    if (!box.width) return;
    dpr = Math.min(2, devicePixelRatio || 1); W = box.width; H = box.height;
    canvas.width = Math.round(W * dpr); canvas.height = Math.round(H * dpr);
    const x = s.left - box.left, y = s.top - box.top, w = s.width, h = s.height;
    const crowdH = Math.min(150, h * 0.24), ground = y + h - crowdH - 8, shopH = Math.min(250, h * 0.36), shopW = Math.min(w * 0.86, 560);
    at = { x, y, w, h, ground, crowdH, shop: { x: x + (w - shopW) / 2, y: ground - shopH, w: shopW, h: shopH }, sky: { x, y, w, h: ground - shopH - y - 26 } };
    const cols = want.boxes <= 60 ? 10 : 20, rows = Math.max(want.boxes <= 60 ? 5 : 6, Math.ceil(want.boxes / cols));
    const inside = { x: at.shop.x + 22, y: at.shop.y + at.shop.h * 0.335, w: shopW - 44, h: at.shop.h * 0.665 - 7 };
    const cw = inside.w / cols, ch = inside.h / rows, size = Math.min(cw * 0.72, ch * 0.74);
    at.slots = Array.from({ length: want.boxes }, (_, i) => ({ x: inside.x + (i % cols) * cw + (cw - size) / 2, y: inside.y + Math.floor(i / cols) * ch + ch - size - 2 }));
    at.size = size; at.shelves = Array.from({ length: rows }, (_, r) => inside.y + (r + 1) * ch); at.inside = inside;
    placePeople();
    town = layer(W, H, dpr, drawTown);
    if (word) finale(word.text, word.note, true);
  }

  function placePeople() {
    const n = want.buyers, rnd = seeded(7), rows = Math.max(4, Math.round(Math.sqrt(n / 5))), cols = Math.ceil(n / rows);
    const old = people;
    const spots = Array.from({ length: n }, (_, i) => {
      const row = Math.floor(i / cols), d = rows > 1 ? row / (rows - 1) : 1;
      return { x: at.x + ((i % cols) + 0.5 + (rnd() - 0.5) * 0.7) * (at.w / cols), y: at.ground + 16 + d * (at.crowdH - 18) + (rnd() - 0.5) * 3, s: lerp(0.72, 1.12, d) * Math.min(1.25, Math.max(0.62, 26 / Math.sqrt(n))) * Math.min(1.1, Math.max(0.8, at.w / 620)), c: CLOTHES[Math.floor(rnd() * CLOTHES.length)], beat: rnd() * TAU, order: rnd() };
    });
    const who = spots.map((_, i) => i).sort((a, b) => spots[a].order - spots[b].order); // where a buyer stands is random
    people = who.map((spot, i) => ({ ...spots[spot], state: old[i]?.state ?? 'idle', dim: old[i]?.dim ?? 0, lit: old[i]?.lit ?? 0 }));
    at.backToFront = people.map((_, i) => i).sort((a, b) => people[a].y - people[b].y);
  }

  // ---- what never moves: sky, town, ground and the empty shop

  function drawTown(g) {
    const rnd = seeded(42), { shop } = at;
    const sky = g.createLinearGradient(0, 0, 0, at.ground);
    sky.addColorStop(0, '#170d42'); sky.addColorStop(0.45, '#3a1768'); sky.addColorStop(0.78, '#8a2470'); sky.addColorStop(1, '#f0683f');
    g.fillStyle = sky; g.fillRect(0, 0, W, H);
    for (let i = 0; i < W / 9; i++) { g.globalAlpha = 0.15 + rnd() * 0.6; g.fillStyle = '#fff3d6'; const r = 0.4 + rnd() * 0.9; g.beginPath(); g.arc(rnd() * W, rnd() * at.ground * 0.62, r, 0, TAU); g.fill(); }
    g.globalAlpha = 1;
    for (const [color, tall, wide, lights] of [['#5a1b66', 0.3, 78, 0.12], ['#2d1152', 0.21, 60, 0.3]]) { // far houses, near houses
      for (let x = -20; x < W;) {
        const w = wide * (0.5 + rnd()), h = Math.min(at.ground * tall, 210) * (0.35 + rnd() * 0.65), top = at.ground - h;
        g.fillStyle = color; g.fillRect(x, top, w + 1, h + 2);
        if (rnd() > 0.55) g.fillRect(x + w * 0.3, top - 11, w * 0.28, 12); // water tank
        g.fillStyle = '#ffc968';
        for (let wy = top + 10; wy < at.ground - 12; wy += 15) for (let wx = x + 8; wx < x + w - 9; wx += 13) if (rnd() < lights) { g.globalAlpha = 0.35 + rnd() * 0.5; g.fillRect(wx, wy, 4.5, 6.5); }
        g.globalAlpha = 1; x += w + (rnd() > 0.7 ? 7 : 0);
      }
    }
    if (at.x > W * 0.3) { // darker behind the words
      const shade = g.createLinearGradient(0, 0, at.x, 0);
      shade.addColorStop(0, 'rgba(30,14,72,.72)'); shade.addColorStop(0.7, 'rgba(30,14,72,.6)'); shade.addColorStop(1, 'rgba(30,14,72,0)');
      g.fillStyle = shade; g.fillRect(0, 0, at.x, at.ground);
    }
    const street = g.createLinearGradient(0, at.ground, 0, H);
    street.addColorStop(0, '#43184f'); street.addColorStop(1, '#1f0d3d');
    g.fillStyle = street; g.fillRect(0, at.ground, W, H - at.ground);
    const spill = g.createRadialGradient(shop.x + shop.w / 2, at.ground, 10, shop.x + shop.w / 2, at.ground, shop.w * 0.75); // light from the shop
    spill.addColorStop(0, 'rgba(255,190,80,.55)'); spill.addColorStop(1, 'rgba(255,190,80,0)');
    g.fillStyle = spill; g.save(); g.beginPath(); g.rect(0, at.ground, W, H); g.clip(); g.fillRect(0, at.ground, W, H - at.ground); g.restore();
    // the shop: a lit room with shelves
    g.fillStyle = '#2a0f4a'; g.fillRect(shop.x - 8, shop.y, shop.w + 16, shop.h);
    const room = g.createLinearGradient(0, shop.y, 0, at.ground);
    room.addColorStop(0, '#ffdf8f'); room.addColorStop(1, '#ffb52e');
    g.fillStyle = room; g.fillRect(shop.x + 8, shop.y + shop.h * 0.2, shop.w - 16, shop.h * 0.8);
    g.fillStyle = '#7a3310';
    for (const y of at.shelves) g.fillRect(at.inside.x - 8, y - 2, at.inside.w + 16, 4);
    // striped awning with a scalloped edge
    const n = Math.max(9, Math.round(shop.w / 42) | 1), aw = (shop.w + 34) / n, ay = shop.y + shop.h * 0.17, ah = shop.h * 0.13;
    for (let i = 0; i < n; i++) {
      g.fillStyle = i % 2 ? '#fff3d6' : '#d81e6f';
      const ax = shop.x - 17 + i * aw;
      g.beginPath(); g.moveTo(ax + (i < n / 2 ? 6 : -2) * 0, ay); g.lineTo(ax + aw + 0.5, ay); g.lineTo(ax + aw + 0.5, ay + ah * 0.6); g.arc(ax + aw / 2, ay + ah * 0.6, aw / 2 + 0.25, 0, Math.PI); g.closePath(); g.fill();
    }
  }

  // ---- the parts that move

  function burst(x, y, color, big = 1) {
    const kind = Math.random(), n = Math.round((kind < 0.25 ? 34 : 54) * (parts.length > 2200 ? 0.45 : 1) * (word ? 0.55 : 1)), second = FIRE[Math.floor(Math.random() * FIRE.length)];
    const speed = (at.sky.h * 0.42 + 46) * big;
    for (let i = 0; i < n; i++) {
      const a = (i / n) * TAU + Math.random() * 0.12, v = kind < 0.25 ? speed : speed * Math.sqrt(Math.random()) * 1.05; // a ring, or a full ball
      parts.push({ x, y, vx: Math.cos(a) * v, vy: Math.sin(a) * v, age: 0, life: 1.1 + Math.random() * 0.8, color: kind > 0.7 && i % 2 ? second : color, r: 3.2 + Math.random() * 3 });
    }
    flash = Math.min(0.5, flash + 0.16);
    on.burst?.((x - at.x) / at.w, big);
  }

  function launch(i) { queue.push(i); }

  function finale(text, note, now = false) {
    const { sky } = at, size = Math.min(sky.h * 0.92, (sky.w * 0.86) / (0.56 * text.length)), tw = Math.ceil(size * 0.72 * text.length), th = Math.ceil(size * 1.1), step = Math.max(4.4, size / 27);
    if (!(size > 8)) return; // no sky to write in, for example while the window is being resized
    const g = layer(tw, th, 1, (c) => { c.font = `${size}px Modak, sans-serif`; c.textAlign = 'center'; c.textBaseline = 'middle'; c.fillStyle = '#000'; c.fillText(text, tw / 2, th * 0.52); }).getContext('2d');
    const px = g.getImageData(0, 0, tw, th).data, dots = [];
    for (let y = 0; y < th; y += step) for (let x = 0; x < tw; x += step) if (px[(Math.floor(y) * tw + Math.floor(x)) * 4 + 3] > 120) dots.push({ x: sky.x + (sky.w - tw) / 2 + x, y: sky.y + (sky.h - th) / 2 - 6 + y, beat: Math.random() * TAU, delay: Math.random() * 0.5 });
    word = { text, note, dots, born: now || still ? -10 : clock, cx: sky.x + sky.w / 2, cy: sky.y + sky.h / 2, color: '#ffc21a', size };
    if (!now && !still) for (const k of [0.07, 0.17, 0.83, 0.93]) burst(sky.x + sky.w * k, sky.y + sky.h * (0.25 + Math.random() * 0.45), FIRE[Math.floor(k * 6)], 0.75);
  }

  function drawPerson(p, t) {
    const s = p.s * 7, hop = p.state === 'asking' || p.state === 'waiting' ? Math.abs(Math.sin(t * (p.state === 'asking' ? 9 : 4) + p.beat)) * s * 0.9 : p.state === 'bought' ? Math.abs(Math.sin(t * 5 + p.beat)) * s * 0.7 : still ? 0 : Math.sin(t * 1.4 + p.beat) * 0.7;
    const y = p.y - hop;
    ctx.globalAlpha = 1 - p.dim * 0.62;
    ctx.fillStyle = p.dim > 0.5 ? '#54407a' : p.c;
    ctx.beginPath(); ctx.moveTo(p.x - s * 0.95, y + s * 1.7); ctx.quadraticCurveTo(p.x - s * 0.95, y + s * 0.35, p.x, y + s * 0.35); ctx.quadraticCurveTo(p.x + s * 0.95, y + s * 0.35, p.x + s * 0.95, y + s * 1.7); ctx.fill();
    ctx.fillStyle = p.dim > 0.5 ? '#3c2c60' : '#2b1330'; ctx.beginPath(); ctx.arc(p.x, y - s * 0.12, s * 0.62, 0, TAU); ctx.fill(); // seen from behind: hair
    if (p.lit > 0) {
      if (p.state === 'bought') { ctx.globalCompositeOperation = 'lighter'; ctx.globalAlpha = 0.5 * p.lit; ctx.drawImage(spark('#ffc21a'), p.x - s * 3, y - s * 3.9, s * 6, s * 6); ctx.globalCompositeOperation = 'source-over'; }
      ctx.globalAlpha = p.lit; drawBox(ctx, p.x - s * 0.75, y - s * 2.35, s * 1.5);
    }
    ctx.globalAlpha = 1;
  }

  // a light on the ground, an arrow and a name for the buyer you are; a ring for the one you point at
  function drawMarks(t) {
    const p = people[me], q = people[over];
    if (q && q !== p) { ctx.strokeStyle = '#fff3d6'; ctx.lineWidth = 2; ctx.beginPath(); ctx.arc(q.x, q.y + q.s * 3, q.s * 13, 0, TAU); ctx.stroke(); }
    if (!p) return;
    const s = p.s * 7, top = p.y - s * (p.lit > 0 ? 2.9 : 1.5) - 5 - (still ? 0 : Math.abs(Math.sin(t * 3)) * 5);
    ctx.fillStyle = '#ffc21a'; ctx.strokeStyle = '#170d42'; ctx.lineWidth = 4; ctx.lineJoin = 'round';
    ctx.beginPath(); ctx.moveTo(p.x, top); ctx.lineTo(p.x - 12, top - 16); ctx.lineTo(p.x + 12, top - 16); ctx.closePath(); ctx.stroke(); ctx.fill();
    ctx.font = '27px Modak, sans-serif'; ctx.textAlign = 'center'; ctx.textBaseline = 'alphabetic';
    ctx.lineWidth = 6; ctx.strokeText('You', p.x, top - 21); ctx.fillText('You', p.x, top - 21);
  }

  let clock = 0, last = 0, drawn = 0;
  function frame(ms) {
    if (!running) return;
    requestAnimationFrame(frame);
    const busy = clock < warm || rushing || parts.length || rockets.length || flying.length || queue.length || (word && clock - word.born < 3);
    if (ms - drawn < (busy ? 12 : 48)) return; // a quiet street needs few frames
    const dt = Math.min(0.05, (ms - last) / 1000 || 0.016);
    last = drawn = ms; clock += dt;
    if (at) paint(dt);
  }

  function paint(dt) {
    const t = clock, { shop } = at;
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.drawImage(town, 0, 0); ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    if (flash > 0) { ctx.globalAlpha = flash * 0.2; ctx.fillStyle = '#ff9ad0'; ctx.fillRect(0, 0, W, at.ground); ctx.globalAlpha = 1; flash = Math.max(0, flash - dt * 0.9); }
    for (let i = 0; i < left; i++) drawBox(ctx, at.slots[i].x, at.slots[i].y, at.size);
    // the sign, and bulbs along the roof
    ctx.fillStyle = '#ffc21a'; ctx.fillRect(shop.x + shop.w * 0.16, shop.y - 14, shop.w * 0.68, shop.h * 0.17 + 14);
    ctx.fillStyle = '#1b1d4d'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.font = `${Math.min(27, shop.w * 0.058)}px Modak, sans-serif`;
    ctx.fillText(left ? `Kaju katli: ${left} left` : 'Kaju katli: sold out', shop.x + shop.w / 2, shop.y + shop.h * 0.085 - 6);
    ctx.globalCompositeOperation = 'lighter';
    for (let i = 0, n = Math.round(shop.w / 24); i <= n; i++) {
      const on = still ? 0.8 : 0.55 + 0.45 * Math.sin(t * (rushing ? 9 : 2.2) + i * 1.9), bx = shop.x - 8 + ((shop.w + 16) * i) / n;
      ctx.globalAlpha = on; ctx.drawImage(spark(FIRE[i % 4]), bx - 9, shop.y + shop.h * 0.31 - 9 + Math.sin(i * 1.3) * 3, 18, 18);
    }
    ctx.globalAlpha = 1; ctx.globalCompositeOperation = 'source-over';

    for (const p of people) {
      p.dim = Math.max(0, Math.min(1, p.dim + (p.state === 'late' ? dt * 2.5 : -dt * 4)));
      if ((p.state === 'holding' || p.state === 'bought') && !p.coming) p.lit = Math.min(1, p.lit + dt * 6); else if (p.state !== 'holding' && p.state !== 'bought') p.lit = Math.max(0, p.lit - dt * 6);
    }
    for (const i of at.backToFront) {
      const p = people[i];
      if (i === me) { ctx.globalCompositeOperation = 'lighter'; ctx.globalAlpha = 0.8; ctx.drawImage(spark('#ffc21a'), p.x - p.s * 24, p.y - p.s * 16, p.s * 48, p.s * 42); ctx.globalCompositeOperation = 'source-over'; }
      drawPerson(p, t);
    }
    drawMarks(t);

    flying = flying.filter((f) => {
      f.t += dt / (still ? 0.01 : 0.55);
      const p = people[f.to], k = ease(Math.min(1, f.t)), s = lerp(at.size, p.s * 10.5, k);
      if (f.t >= 1) { p.coming = false; p.lit = 1; return false; }
      drawBox(ctx, lerp(f.x, p.x - p.s * 5.2, k), lerp(f.y, p.y - p.s * 16, k) - Math.sin(k * Math.PI) * 46, s);
      return true;
    });

    if (queue.length && t >= nextLaunch) {
      const who = queue.shift(), p = people[who] ?? people[0], mine = who === me;
      on.launch?.((p.x - at.x) / at.w);
      nextLaunch = t + Math.min(0.11, 2.4 / (queue.length + 1));
      if (!still) rockets.push({ x: p.x, y: p.y - 10, x0: p.x, y0: p.y - 10, tx: at.sky.x + at.sky.w * (word ? (Math.random() < 0.5 ? 0.03 : 0.79) + Math.random() * 0.18 : 0.06 + Math.random() * 0.88), ty: at.sky.y + at.sky.h * (0.12 + Math.random() * 0.7), t: 0, mine, color: mine ? '#ffc21a' : FIRE[Math.floor(Math.random() * FIRE.length)] });
    }
    ctx.globalCompositeOperation = 'lighter';
    rockets = rockets.filter((r) => {
      r.t += dt / 0.75;
      const k = ease(Math.min(1, r.t));
      r.x = lerp(r.x0, r.tx, k); r.y = lerp(r.y0, r.ty, k);
      parts.push({ x: r.x, y: r.y, vx: (Math.random() - 0.5) * 14, vy: 26, age: 0.3, life: 0.7, color: '#ffc21a', r: 2.4 });
      ctx.drawImage(spark(r.color), r.x - 8, r.y - 8, 16, 16);
      if (r.t < 1) return true;
      burst(r.x, r.y, r.color, r.mine ? 1.7 : 1); // yours is the biggest
      return false;
    });
    const drag = Math.exp(-dt * 2.1);
    parts = parts.filter((p) => {
      p.age += dt;
      if (p.age >= p.life) return false;
      p.vx *= drag; p.vy = p.vy * drag + 46 * dt; p.x += p.vx * dt; p.y += p.vy * dt;
      const k = 1 - p.age / p.life;
      ctx.globalAlpha = (k > 0.3 || Math.random() > 0.35 ? Math.min(1, k * 1.5) : 0.15) * Math.min(1, 0.12 + p.age * 3) * (word && p.y > at.sky.y && Math.abs(p.x - word.cx) < word.size * word.text.length * 0.36 ? 0.35 : 1); // faint while they are still packed together or in front of the number, and they crackle before they go out
      const s = p.r * (0.7 + k) * 2;
      ctx.drawImage(spark(p.color), p.x - s, p.y - s, s * 2, s * 2);
      return true;
    });
    if (word) {
      const age = t - word.born, s = Math.max(4.4, word.size / 30);
      for (const d of word.dots) {
        const k = ease(Math.max(0, Math.min(1, (age - d.delay) / 1.1)));
        ctx.globalAlpha = k * (still ? 0.95 : 0.8 + 0.2 * Math.sin(t * 3.4 + d.beat));
        ctx.drawImage(spark(word.color), lerp(word.cx, d.x, k) - s, lerp(word.cy + 30, d.y, k) - s, s * 2, s * 2);
      }
    }
    ctx.globalAlpha = 1; ctx.globalCompositeOperation = 'source-over';
    if (word) {
      ctx.globalAlpha = Math.max(0, Math.min(1, (t - word.born - 1) / 0.5));
      ctx.fillStyle = '#fff3d6'; ctx.textAlign = 'center'; ctx.textBaseline = 'alphabetic'; ctx.font = `800 ${Math.min(24, at.w * 0.046)}px Mukta, sans-serif`;
      ctx.shadowColor = '#170d42'; ctx.shadowBlur = 10; ctx.fillText(word.note, word.cx, at.sky.y + at.sky.h + 6); ctx.shadowBlur = 0; ctx.globalAlpha = 1;
    }
  }

  // ---- running only while somebody can see it

  let running = false, seen = true;
  const go = () => { const on = seen && !document.hidden; if (on && !running) { running = true; requestAnimationFrame(frame); } else if (!on) running = false; };
  new IntersectionObserver(([e]) => { seen = e.isIntersecting; go(); }).observe(canvas);
  document.addEventListener('visibilitychange', go);
  const sized = new ResizeObserver(layout);
  sized.observe(canvas); sized.observe(stage);
  document.fonts.ready.then(() => { layout(); });

  return {
    reset(boxes, buyers) { want = { boxes, buyers }; left = boxes; people = []; flying = []; rockets = []; parts = []; queue = []; word = null; rushing = false; if (W) layout(); },
    rush() { rushing = true; for (const p of people) p.state = 'asking'; },
    calm() { rushing = false; },
    person(i, state) { if (people[i]) people[i].state = state; },
    be(i) { me = i; warm = clock + 0.5; },
    point(i) { if (i !== over) { over = i; warm = clock + 0.3; } },
    // near finds the buyer at a place on the page, or -1; placed is the way back
    near(clientX, clientY, reach = 16) {
      const box = canvas.getBoundingClientRect(), x = clientX - box.left, y = clientY - box.top;
      let best = -1, d = reach;
      people.forEach((p, i) => { const e = Math.hypot(p.x - x, p.y + p.s * 3 - y); if (e < d) { d = e; best = i; } });
      return best;
    },
    placed(i) { const p = people[i]; return p && { x: p.x - at.x, y: p.y - at.y - p.s * (p.lit > 0 ? 20 : 11) }; },
    take(i) { left--; const s = at?.slots[left]; if (s && people[i]) { people[i].coming = true; flying.push({ x: s.x, y: s.y, to: i, t: 0 }); } },
    putBack() { left++; },
    launch, finale: (text, note) => at && finale(text, note),
  };
}
