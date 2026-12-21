import { createService } from '../../lib/http.js';
import { getPool } from '../../lib/db.js';
import { getRedis } from '../../lib/redis.js';
import { config } from '../../lib/config.js';
import { badRequest, forbidden } from '../../lib/errors.js';
import { Scraper, metricSeries, trace, pipelineStatus } from './telemetry.js';
import { diagnose } from './analyzer.js';
import { llmAnswer } from './llm.js';
import { DASHBOARD_HTML } from './dashboard.js';

/**
 * AI ops copilot: scrapes RED + business metrics from every service, reads the shipped structured logs,
 * and answers incident questions ("why did checkout errors spike at 20:03?").
 * Rules engine always runs (deterministic, cites evidence); Claude refines the answer when ANTHROPIC_API_KEY is set.
 * Also serves the live dashboard. The same tools are exposed over MCP (src/services/ops-copilot/mcp.ts).
 */
export async function startOpsCopilot() {
  const kit = createService('ops-copilot', { internalAuth: true });
  const { app, log } = kit;
  const pool = getPool('ops', 5);
  const redis = getRedis('ops');
  const scraper = new Scraper(pool);

  const guard = (req: any) => {
    const tok = process.env.OPS_TOKEN;
    if (tok && req.headers['x-ops-token'] !== tok && req.query?.token !== tok) throw forbidden('ops token required');
  };

  const ask = async (question: string) => {
    if (!question || question.length > 500) throw badRequest('question (<=500 chars) required');
    const rules = await diagnose(pool, redis, question);
    try {
      const llm = await llmAnswer(pool, redis, question, rules);
      if (llm?.answer) return { ...rules, answer: llm.answer, rules_answer: rules.answer, tool_calls: llm.tool_calls, mode: 'llm' as const };
    } catch (e: any) {
      log.warn({ event: 'llm_fallback', err: e.message }, 'LLM unavailable, returning rules-based diagnosis');
    }
    return rules;
  };

  app.post('/internal/ask', async (req) => ask(String((req.body as any)?.question ?? '')));
  app.post('/ask', { config: { public: true } }, async (req) => {
    guard(req);
    return ask(String((req.body as any)?.question ?? ''));
  });

  const summary = async (minutes: number) => {
    const w = { from: new Date(Date.now() - minutes * 60_000), to: new Date() };
    const series = async (m: string) => metricSeries(pool, w, m, undefined, minutes > 30 ? 60 : 10);
    const [req, e5, shed, p95, orders, pipeline] = await Promise.all([series('req_rate'), series('err5xx_rate'), series('shed429_rate'), series('p95_ms'), series('checkout_orders_total'), pipelineStatus(redis)]);
    return { window: w, req_rate: req, err5xx_rate: e5, shed429_rate: shed, p95_ms: p95, orders, pipeline };
  };
  app.get('/internal/summary', async (req) => summary(Number((req.query as any).minutes ?? 15)));
  app.get('/summary', { config: { public: true } }, async (req) => {
    guard(req);
    return summary(Math.min(24 * 60, Number((req.query as any).minutes ?? 15)));
  });
  app.get('/trace/:id', { config: { public: true } }, async (req) => {
    guard(req);
    return { correlation_id: (req.params as any).id, lines: await trace(redis, (req.params as any).id) };
  });
  app.get('/dashboard', { config: { public: true } }, async (_req, reply) => {
    reply.header('content-type', 'text/html');
    return DASHBOARD_HTML;
  });

  let running = true;
  let ticks = 0;
  (async () => {
    while (running) {
      await scraper.scrapeOnce().catch((e) => log.warn({ event: 'scrape_failed', err: e.message }, 'metrics scrape failed'));
      if (++ticks % 720 === 0) await scraper.prune().catch(() => undefined);
      await new Promise((r) => setTimeout(r, config.ops.scrapeIntervalMs));
    }
  })();

  await app.listen({ port: config.ports.ops, host: '0.0.0.0' });
  log.info({ port: config.ports.ops, llm: !!config.ops.anthropicKey }, 'ops copilot listening');
  return { kit, stop: async () => { running = false; await app.close(); } };
}
