/**
 * Replay tooling for the catalog read model.
 *   npm run replay -- rebuild   # rebuild product_view from the inventory event log (atomic swap via one tx)
 *   npm run replay -- rewind    # rewind the catalog consumer group to offset 0 on every partition
 */
import { callService } from '../lib/http.js';

const cmd = process.argv[2] ?? 'rebuild';
const path = cmd === 'rewind' ? '/internal/admin/rewind' : '/internal/admin/rebuild';
const r = await callService('ops-cli', 'catalog', 'POST', path, {}, { timeoutMs: 120_000 });
console.log(r.status, JSON.stringify(r.body));
process.exit(r.status === 200 ? 0 : 1);
