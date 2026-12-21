import pg from 'pg';
import type { Redis } from 'ioredis';
import { config } from '../../lib/config.js';
import { Diagnosis } from './analyzer.js';
import { metricSeries, trace, logsInWindow, errorSignatures, pipelineStatus } from './telemetry.js';

/** Tool definitions shared by the LLM copilot and the MCP server. */
export const TOOL_DEFS = [
  {
    name: 'metric_series',
    description: 'Time series (10s buckets) of a derived metric. Metrics: req_rate, err5xx_rate, err4xx_rate, shed429_rate, p95_ms, p50_ms, route_error_rate, up, outbox_backlog, gateway_shed_total, checkout_orders_total, saga_compensations_total, inventory_reservations_total, payment_webhooks_total, events_consumed_total.',
    input_schema: { type: 'object', properties: { metric: { type: 'string' }, service: { type: 'string' }, from: { type: 'string', description: 'ISO time' }, to: { type: 'string', description: 'ISO time' } }, required: ['metric', 'from', 'to'] },
  },
  {
    name: 'error_signatures',
    description: 'Warn/error log lines in a window grouped into signatures with counts, first/last seen, per-minute counts and sample correlation ids.',
    input_schema: { type: 'object', properties: { from: { type: 'string' }, to: { type: 'string' }, service: { type: 'string' } }, required: ['from', 'to'] },
  },
  {
    name: 'trace',
    description: 'All log lines (across all services) for one correlation id, in time order: follows a request from gateway through checkout, payment webhook, inventory and notification.',
    input_schema: { type: 'object', properties: { correlation_id: { type: 'string' } }, required: ['correlation_id'] },
  },
  {
    name: 'pipeline_status',
    description: 'Consumer group pending/lag per topic and DLQ depth.',
    input_schema: { type: 'object', properties: {} },
  },
];

export async function runTool(pool: pg.Pool, r: Redis, name: string, input: any): Promise<unknown> {
  const w = () => ({ from: new Date(input.from), to: new Date(input.to) });
  switch (name) {
    case 'metric_series':
      return metricSeries(pool, w(), input.metric, input.service);
    case 'error_signatures': {
      const sigs = errorSignatures(await logsInWindow(r, w()));
      return (input.service ? sigs.filter((s) => s.service === input.service) : sigs).slice(0, 15);
    }
    case 'trace':
      return (await trace(r, input.correlation_id)).slice(0, 80);
    case 'pipeline_status':
      return pipelineStatus(r);
    default:
      return { error: `unknown tool ${name}` };
  }
}

const SYSTEM = `You are the on-call AI ops copilot for Blinkut's flash-sale platform (services: gateway, inventory, checkout, catalog, payment-mock provider, notification; Redis Streams event bus with transactional outboxes; Postgres).
Answer the engineer's question about an incident using ONLY the telemetry provided and tools. Be concrete: name the root cause, the first-error time, the peak, blast radius (which routes/orders), and evidence with numbers. Distinguish protective 429 shedding and 409 sold-out (expected) from genuine failures (5xx, timeouts). Give 2-4 actionable next steps. Times are UTC unless converted; the team is in ${config.ops.timezone}. Keep it under 250 words, markdown.`;

/** LLM-backed answer (Claude with tool use). Falls back to the rule-based diagnosis on any failure. */
export async function llmAnswer(pool: pg.Pool, r: Redis, question: string, rules: Diagnosis): Promise<{ answer: string; tool_calls: { name: string; input: unknown }[] } | undefined> {
  if (!config.ops.anthropicKey) return undefined;
  const messages: any[] = [
    {
      role: 'user',
      content: `Question: ${question}\n\nIncident window: ${JSON.stringify(rules.window)}\n\nAutomated pre-analysis (rules engine):\n${JSON.stringify({ headline: rules.headline, findings: rules.findings, top_error_signatures: rules.top_error_signatures.slice(0, 8), metric_anomalies: rules.metric_anomalies.slice(0, 15), pipeline: rules.pipeline, sample_traces: rules.sample_traces }, null, 1).slice(0, 30_000)}`,
    },
  ];
  const calls: { name: string; input: unknown }[] = [];
  for (let turn = 0; turn < 6; turn++) {
    const res = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-api-key': config.ops.anthropicKey, 'anthropic-version': '2023-06-01' },
      body: JSON.stringify({ model: config.ops.anthropicModel, max_tokens: 1200, system: SYSTEM, tools: TOOL_DEFS, messages }),
      signal: AbortSignal.timeout(45_000),
    });
    if (!res.ok) throw new Error(`anthropic ${res.status}: ${(await res.text()).slice(0, 200)}`);
    const body: any = await res.json();
    messages.push({ role: 'assistant', content: body.content });
    const uses = body.content.filter((c: any) => c.type === 'tool_use');
    if (body.stop_reason !== 'tool_use' || !uses.length) {
      return { answer: body.content.filter((c: any) => c.type === 'text').map((c: any) => c.text).join('\n'), tool_calls: calls };
    }
    const results = [];
    for (const u of uses) {
      calls.push({ name: u.name, input: u.input });
      const out = await runTool(pool, r, u.name, u.input).catch((e) => ({ error: e.message }));
      results.push({ type: 'tool_result', tool_use_id: u.id, content: JSON.stringify(out).slice(0, 20_000) });
    }
    messages.push({ role: 'user', content: results });
  }
  return undefined;
}
