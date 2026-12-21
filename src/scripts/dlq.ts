/**
 * Dead-letter queue tool.
 *   npm run dlq -- list   <group>            # show dead-lettered events with their errors
 *   npm run dlq -- replay <group> [ids...]   # re-publish (all or selected) to their original partition
 *   npm run dlq -- depth                     # depth per consumer group
 */
import { listDlq, replayDlq, dlqDepth } from '../lib/dlq.js';
import { closeRedis } from '../lib/redis.js';

const GROUPS = ['catalog', 'notification', 'checkout-inventory'];
const [cmd, group, ...ids] = process.argv.slice(2);

async function main() {
  if (cmd === 'list' && group) {
    const rows = await listDlq(group, 1000);
    for (const r of rows) console.log(JSON.stringify({ dlq_id: r.dlq_id, type: r.event?.type, event_id: r.event?.event_id, stream: r.stream, error: r.error, failed_at: r.failed_at }));
    console.log(`${rows.length} entries in dlq:${group}`);
  } else if (cmd === 'replay' && group) {
    console.log(await replayDlq(group, ids.length ? ids : undefined));
  } else if (cmd === 'depth') {
    console.log(await dlqDepth(GROUPS));
  } else {
    console.log('usage: dlq list <group> | dlq replay <group> [ids...] | dlq depth');
    process.exitCode = 1;
  }
  await closeRedis();
}
main();
