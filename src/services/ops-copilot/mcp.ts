/**
 * MCP server (stdio) for the AI ops copilot. Add to Claude Desktop / Claude Code:
 *   { "mcpServers": { "blinkut-ops": { "command": "npx", "args": ["tsx", "src/services/ops-copilot/mcp.ts"],
 *       "env": { "DATABASE_URL": "...", "REDIS_URL": "..." } } } }
 * Then ask: "why did checkout errors spike at 20:03?"
 */
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { z } from 'zod';
import { getPool } from '../../lib/db.js';
import { getRedis } from '../../lib/redis.js';
import { diagnose } from './analyzer.js';
import { runTool } from './llm.js';

process.env.OPS_LOG_SHIP = 'false';
const pool = getPool('ops-mcp', 3);
const redis = getRedis('ops-mcp');
const server = new McpServer({ name: 'blinkut-ops-copilot', version: '1.0.0' });
const json = (x: unknown) => ({ content: [{ type: 'text' as const, text: typeof x === 'string' ? x : JSON.stringify(x, null, 2) }] });

server.tool('diagnose_incident', 'Root-cause an incident from logs + metrics. Pass the natural-language question, e.g. "why did checkout errors spike at 20:03?"', { question: z.string() }, async ({ question }) => {
  const d = await diagnose(pool, redis, question);
  return json({ answer: d.answer, findings: d.findings, top_error_signatures: d.top_error_signatures.slice(0, 8), metric_anomalies: d.metric_anomalies.slice(0, 15), sample_traces: d.sample_traces, window: d.window });
});
server.tool('metric_series', 'Derived metric time series (req_rate, err5xx_rate, shed429_rate, p95_ms, route_error_rate, checkout_orders_total, ...).', { metric: z.string(), service: z.string().optional(), from: z.string(), to: z.string() }, async (a) => json(await runTool(pool, redis, 'metric_series', a)));
server.tool('error_signatures', 'Grouped warn/error log signatures in a time window.', { from: z.string(), to: z.string(), service: z.string().optional() }, async (a) => json(await runTool(pool, redis, 'error_signatures', a)));
server.tool('trace', 'Every log line across all services for one correlation id.', { correlation_id: z.string() }, async (a) => json(await runTool(pool, redis, 'trace', a)));
server.tool('pipeline_status', 'Consumer group lag/pending and DLQ depth.', {}, async () => json(await runTool(pool, redis, 'pipeline_status', {})));

await server.connect(new StdioServerTransport());
