import pg from 'pg';
import type { Redis } from 'ioredis';
import { config } from '../../lib/config.js';
import { compare, errorSignatures, changeEvents, logsInWindow, metricSeries, pipelineStatus, Window } from './telemetry.js';

/* ------------------------------------------------------------------ time parsing */

/** Wall-clock offset (minutes) of a time zone at a given instant, e.g. Asia/Kolkata => +330. */
function tzOffsetMin(tz: string, at: Date) {
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: tz, hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' }).formatToParts(at);
  const g = (t: string) => Number(parts.find((p) => p.type === t)!.value);
  return (Date.UTC(g('year'), g('month') - 1, g('day'), g('hour'), g('minute'), g('second')) - at.getTime()) / 60000;
}

/**
 * Extracts the incident window from a question: "at 20:03", "8:03 pm", "around 20:03:30",
 * "in the last 10 minutes", ISO timestamps. Clock times are read in OPS_TIMEZONE (or "UTC" if stated),
 * and resolve to the most recent occurrence. Returns a window plus a baseline just before it.
 */
export function parseWindow(question: string, now = new Date(), tz = config.ops.timezone): { window: Window; baseline: Window; focus?: Date; label: string } {
  const q = question.toLowerCase();
  const iso = /(\d{4}-\d{2}-\d{2}t\d{2}:\d{2}(:\d{2})?(\.\d+)?(z|[+-]\d{2}:?\d{2})?)/i.exec(question);
  const last = /last\s+(\d+)\s*(min|minute|minutes|m|hour|hours|h)\b/.exec(q);
  let focus: Date | undefined;
  if (iso) focus = new Date(iso[1]);
  else {
    const m = /\b(\d{1,2}):(\d{2})(?::(\d{2}))?\s*(am|pm)?/.exec(q);
    if (m) {
      let h = Number(m[1]);
      const min = Number(m[2]), s = Number(m[3] ?? 0);
      if (m[4] === 'pm' && h < 12) h += 12;
      if (m[4] === 'am' && h === 12) h = 0;
      const zone = /\butc\b/.test(q) ? 'UTC' : tz;
      const off = tzOffsetMin(zone, now);
      const localNow = new Date(now.getTime() + off * 60000);
      let cand = Date.UTC(localNow.getUTCFullYear(), localNow.getUTCMonth(), localNow.getUTCDate(), h, min, s) - off * 60000;
      if (cand > now.getTime() + 60_000) cand -= 86400_000; // most recent occurrence
      focus = new Date(cand);
    }
  }
  if (focus && !Number.isNaN(focus.getTime())) {
    const from = new Date(focus.getTime() - 60_000), to = new Date(focus.getTime() + 3 * 60_000);
    return { window: { from, to }, baseline: { from: new Date(from.getTime() - 10 * 60_000), to: from }, focus, label: focus.toISOString() };
  }
  const mins = last ? Number(last[1]) * (last[2].startsWith('h') ? 60 : 1) : 10;
  const from = new Date(now.getTime() - mins * 60_000);
  return { window: { from, to: now }, baseline: { from: new Date(from.getTime() - Math.max(10, mins) * 60_000), to: from }, label: `last ${mins} min` };
}

/* ------------------------------------------------------------------ diagnosis */

interface Finding {
  cause: string;
  confidence: number;
  evidence: string[];
  remediation: string[];
}

export interface Diagnosis {
  question: string;
  window: { from: string; to: string; baseline_from: string; label: string };
  headline: string;
  answer: string;
  findings: Finding[];
  top_error_signatures: ReturnType<typeof errorSignatures>;
  metric_anomalies: { service: string; metric: string; labels: string; avg: number; peak: number; baseline: number }[];
  pipeline: Awaited<ReturnType<typeof pipelineStatus>>;
  sample_traces: string[];
  changes: ReturnType<typeof changeEvents>;
  mode: 'rules' | 'llm';
}

const fmt = (n: number) => (n >= 100 ? n.toFixed(0) : n >= 10 ? n.toFixed(1) : n.toFixed(2));

/**
 * Rule-based root-cause analysis. Works with no LLM: it ranks error signatures from logs,
 * finds metric anomalies against a baseline, then matches known causal patterns
 * (provider outage, slow inventory/DB, pool exhaustion, load spike + shedding, consumer failures).
 */
export async function diagnose(pool: pg.Pool, r: Redis, question: string, now = new Date()): Promise<Diagnosis> {
  const { window, baseline, label } = parseWindow(question, now);
  const [lines, cmp, pipeline] = await Promise.all([logsInWindow(r, window), compare(pool, window, baseline), pipelineStatus(r)]);
  const sigs = errorSignatures(lines);
  const changes = changeEvents(lines);
  const anomalies = cmp
    .filter((c) => c.peak > 0 && (c.metric.includes('err') || c.metric.includes('shed') || c.metric.includes('p95') || c.metric.includes('route_error') || c.metric.includes('backlog') || c.metric.includes('_total') || c.metric === 'up' || c.metric === 'req_rate'))
    .map((c) => ({ ...c, ratio: c.baseline > 0 ? c.avg / c.baseline : c.avg > 0 ? Infinity : 1 }))
    .filter((c) => (c.metric === 'up' ? c.avg < 1 : c.ratio >= 1.5 || (c.baseline === 0 && c.avg > 0.05)))
    .sort((a, b) => (b.ratio === Infinity ? 1e9 : b.ratio) * (b.peak + 1) - (a.ratio === Infinity ? 1e9 : a.ratio) * (a.peak + 1))
    .slice(0, 25);

  const has = (pred: (s: (typeof sigs)[number]) => boolean) => sigs.filter(pred);
  const sum = (xs: { count: number }[]) => xs.reduce((a, b) => a + b.count, 0);
  const metric = (svc: string, m: string, labelsLike = '') => cmp.filter((c) => c.service === svc && c.metric === m && c.labels.includes(labelsLike));
  const findings: Finding[] = [];
  const focusService = /checkout|payment|order/.test(question.toLowerCase()) ? 'checkout' : /reserv|cart|inventory|stock/.test(question.toLowerCase()) ? 'inventory' : /catalog|product|browse/.test(question.toLowerCase()) ? 'catalog' : undefined;

  // 1. Payment provider outage / latency
  const payFail = has((s) => /payment-provider|provider_outage|payment_initiation_deferred|refund_failed|payment provider/.test(s.signature));
  const knob = lines.filter((l) => l.event === 'payment_knobs_changed');
  const pay5xx = metric('payment-mock', 'err5xx_rate');
  if (sum(payFail) > 0 || knob.some((k: any) => k.knobs?.outage) || pay5xx.some((p) => p.avg > 0.1)) {
    const ev = [`${sum(payFail)} payment-provider failures logged in window (${payFail.slice(0, 3).map((s) => `${s.service}: ${s.signature} x${s.count}`).join('; ') || 'none logged'})`];
    if (pay5xx[0]) ev.push(`payment provider 5xx rate ${fmt(pay5xx[0].avg)}/s (baseline ${fmt(pay5xx[0].baseline)}/s)`);
    ev.unshift(...knob.map((k) => `CHANGE at ${k.ts}: provider config ${JSON.stringify((k as any).knobs)}`));
    const exp = metric('checkout', 'checkout_orders_total', 'status=EXPIRED');
    if (exp[0]) ev.push(`orders expiring at ${fmt(exp[0].avg)}/s (saga timeout compensation releasing stock)`);
    findings.push({ cause: 'Payment provider outage/degradation: payment creation or webhooks failing, so checkouts stall in PENDING_PAYMENT and the saga times out and compensates', confidence: knob.some((k: any) => k.knobs?.outage) ? 0.95 : 0.8, evidence: ev, remediation: ['Fail over / page the payment provider; keep the circuit breaker open to shed fast', 'Saga recovery worker will retry payment creation and release holds on timeout — no stock is lost', 'After recovery, check REFUNDED/EXPIRED counts and replay any DLQ entries'] });
  }

  // 2. Inventory slow/unavailable (checkout depends on hold/confirm)
  const invUp = has((s) => /target=inventory/.test(s.signature) || (/inventory_(hold|confirm|release)_(unavailable|failed)|inventory_unavailable/.test(s.signature) && !/^HTTP/.test(s.signature)));
  const invChange = changes.filter((c) => c.service === 'inventory');
  const invP95 = metric('inventory', 'p95_ms');
  const backpressure = has((s) => /backpressure/.test(s.signature));
  if (sum(invUp) > 0 || invP95.some((p) => p.avg > 3 * Math.max(5, p.baseline) && p.avg > 50)) {
    const ev = [`${sum(invUp)} logged checkout/gateway -> inventory failures: ${invUp.slice(0, 3).map((s) => `${s.service} "${s.signature}" x${s.count}`).join('; ') || 'n/a'}`];
    ev.unshift(...invChange.map((c) => `CHANGE at ${c.ts}: ${c.msg} ${JSON.stringify(c.detail)} — errors start right after this`));
    if (invP95[0]) ev.push(`inventory p95 ${fmt(invP95[0].avg)} ms vs baseline ${fmt(invP95[0].baseline)} ms (peak ${fmt(invP95[0].peak)} ms)`);
    if (sum(backpressure)) ev.push(`${sum(backpressure)} requests shed by per-SKU bulkhead (backpressure)`);
    findings.push({ cause: 'Inventory service slow or unavailable: checkout times out holding/confirming reservations (2 s budget) and returns 503s; the gateway/circuit breaker sheds the rest', confidence: invChange.length ? 0.95 : sum(invUp) > 0 ? 0.85 : 0.65, evidence: ev, remediation: ['Check inventory DB (row-lock contention on the hot SKU, pool saturation, slow queries)', 'Scale inventory replicas / raise PER_SKU_CONCURRENCY only if DB has headroom', 'Catalog keeps serving from its read model — no customer-facing browse outage'] });
  }

  // 3. DB pool / statement timeouts
  const dbErr = has((s) => /timeout exceeded when trying to connect|statement timeout|too many clients|connection terminated|ECONNREFUSED.*5432/i.test(s.signature));
  if (sum(dbErr) > 0) {
    findings.push({ cause: 'Database connection pool exhaustion / statement timeouts', confidence: 0.85, evidence: dbErr.slice(0, 4).map((s) => `${s.service}: ${s.signature} x${s.count} (first ${s.first})`), remediation: ['Increase pool size or add a PgBouncer in transaction mode', 'Lower per-SKU concurrency so a hot row cannot monopolise connections', 'Look for long transactions holding locks (pg_stat_activity)'] });
  }

  // 4. Load spike + deliberate shedding
  const gwReq = metric('gateway', 'req_rate')[0];
  const shed = cmp.filter((c) => c.service === 'gateway' && c.metric === 'gateway_shed_total').sort((a, b) => b.avg - a.avg);
  if (gwReq && gwReq.avg > 2 * Math.max(1, gwReq.baseline) && shed.length) {
    findings.push({ cause: 'Traffic spike: request rate jumped and the gateway shed load (429 + Retry-After) by design — these are protective rejections, not failures', confidence: 0.7, evidence: [`gateway ${fmt(gwReq.avg)} req/s vs baseline ${fmt(gwReq.baseline)} req/s (peak ${fmt(gwReq.peak)})`, ...shed.slice(0, 4).map((s) => `shed ${s.labels}: ${fmt(s.avg)}/s`)], remediation: ['Raise FLASH_ADMIT_PER_SEC if inventory p95 has headroom', 'Scale gateway replicas (stateless; limits live in Redis)'] });
  }

  // 5. Consumers / pipeline
  const dlq = has((s) => /consumer_dlq|consumer_retry/.test(s.signature));
  const backlog = cmp.filter((c) => c.metric === 'outbox_backlog' && c.peak > 100);
  if (sum(dlq) || backlog.length || Object.values(pipeline.dlq).some((n) => n > 0)) {
    findings.push({ cause: 'Event pipeline degraded: consumer retries/dead-letters or outbox backlog (read model / notifications lagging)', confidence: 0.6, evidence: [...dlq.slice(0, 3).map((s) => `${s.service}: ${s.signature} x${s.count}`), ...backlog.map((b) => `${b.service} outbox backlog peak ${fmt(b.peak)}`), `DLQ depth ${JSON.stringify(pipeline.dlq)}`], remediation: ['Inspect `npm run dlq -- list <group>`, fix, then `npm run dlq -- replay <group>`', 'Consumers are idempotent: replay is safe'] });
  }

  // 6. Sold out (409s are expected business outcomes)
  const soldOut = cmp.filter((c) => c.metric === 'inventory_reservations_total' && /sold_out/.test(c.labels) && c.avg > 0);
  if (soldOut.length && !findings.length) {
    findings.push({ cause: 'Flash stock sold out: 409s are correct business responses (no oversell), not errors', confidence: 0.5, evidence: soldOut.map((s) => `${s.labels}: ${fmt(s.avg)}/s`), remediation: ['Nothing to fix; consider restock suggestions endpoint'] });
  }

  findings.sort((a, b) => b.confidence - a.confidence);
  const relevantSigs = sigs.slice(0, 8);
  const errs = focusService ? cmp.filter((c) => c.service === focusService && (c.metric === 'err5xx_rate' || c.metric === 'route_error_rate')) : [];
  const peakMinute = Object.entries(relevantSigs.reduce<Record<string, number>>((acc, s) => { for (const [m, c] of Object.entries(s.minuteCounts)) acc[m] = (acc[m] ?? 0) + c; return acc; }, {})).sort((a, b) => b[1] - a[1])[0];
  const firstErr = relevantSigs.map((s) => s.first).sort()[0];

  const top = findings[0];
  const headline = top ? top.cause : relevantSigs.length ? `Errors present but no known pattern matched; dominant signature: ${relevantSigs[0].service} ${relevantSigs[0].signature}` : 'No significant errors found in that window';
  const lines2: string[] = [];
  lines2.push(`**Window:** ${label} (${window.from.toISOString()} → ${window.to.toISOString()}), compared with the 10 min before.`);
  if (errs.length) lines2.push(`**${focusService} error rate:** ${errs.map((e) => `${e.labels || e.metric} avg ${fmt(e.avg)}/s, peak ${fmt(e.peak)}/s (baseline ${fmt(e.baseline)}/s)`).join('; ')}`);
  if (focusService === 'checkout' && errs.length && errs.every((e) => e.avg < 0.05) && top) lines2.push('_Note: checkout HTTP 5xx did not rise — checkout degraded gracefully (orders accepted, payment deferred); the failures are in payment completion._');
  if (firstErr) lines2.push(`**First error:** ${firstErr}${peakMinute ? `; **peak minute:** ${peakMinute[0]}Z (${peakMinute[1]} error lines)` : ''}`);
  lines2.push(`**Most likely cause:** ${headline}${top ? ` (confidence ${(top.confidence * 100).toFixed(0)}%)` : ''}`);
  if (top) lines2.push('**Evidence:**\n' + top.evidence.map((e) => `- ${e}`).join('\n'));
  if (changes.length) lines2.push('**What changed in the window:**\n' + changes.slice(0, 5).map((c) => `- ${c.ts} ${c.service}: ${c.msg}`).join('\n'));
  if (findings.length > 1) lines2.push('**Contributing factors:**\n' + findings.slice(1).map((f) => `- ${f.cause}`).join('\n'));
  if (relevantSigs.length) lines2.push('**Top error signatures:**\n' + relevantSigs.slice(0, 5).map((s) => `- ${s.service}: ${s.signature} ×${s.count} (${s.first.slice(11, 19)}–${s.last.slice(11, 19)})`).join('\n'));
  if (top) lines2.push('**Suggested actions:**\n' + top.remediation.map((x) => `- ${x}`).join('\n'));
  const samples = [...new Set(relevantSigs.flatMap((s) => s.samples))].slice(0, 5);
  if (samples.length) lines2.push(`**Trace a failing request:** ${samples.map((s) => `\`${s}\``).join(', ')} (GET /trace/<id>)`);

  return {
    question,
    window: { from: window.from.toISOString(), to: window.to.toISOString(), baseline_from: baseline.from.toISOString(), label },
    headline,
    answer: lines2.join('\n\n'),
    findings,
    top_error_signatures: relevantSigs,
    metric_anomalies: anomalies.map(({ ratio: _r, ...a }) => a),
    pipeline,
    sample_traces: samples,
    changes,
    mode: 'rules',
  };
}

export { metricSeries };
