import { createService } from '../../lib/http.js';
import { getPool, tx } from '../../lib/db.js';
import { config } from '../../lib/config.js';
import { startConsumer, firstTime, EventEnvelope } from '../../lib/events.js';

const TEMPLATES: Record<string, (p: any) => { channel: string; template: string; body: string } | undefined> = {
  'checkout.order.confirmed': (p) => ({ channel: 'push', template: 'order_confirmed', body: `Your order ${p.order_id.slice(0, 8)} is confirmed — ${p.qty} x ${p.product_id} from store ${p.store_id}. Arriving in minutes!` }),
  'checkout.order.failed': (p) => ({ channel: 'push', template: 'payment_failed', body: `Payment for order ${p.order_id.slice(0, 8)} failed (${p.failure_reason}). Your items were released.` }),
  'checkout.order.expired': (p) => ({ channel: 'push', template: 'order_expired', body: `Order ${p.order_id.slice(0, 8)} timed out waiting for payment. No money was taken.` }),
  'checkout.order.refunded': (p) => ({ channel: 'sms', template: 'order_refunded', body: `Sorry! Order ${p.order_id.slice(0, 8)} could not be fulfilled; a full refund is on its way.` }),
};

/**
 * Notification worker: consumes order events, sends exactly one notification per event
 * (UNIQUE(event_id) + processed_events in the same transaction => idempotent under redelivery).
 */
export async function startNotification() {
  const kit = createService('notification');
  const { app, log, metrics } = kit;
  const pool = getPool('notification', 10);
  const sent = metrics.counter('notifications_sent_total', 'Notifications sent', ['template']);

  const handler = async (ev: EventEnvelope) => {
    const t = TEMPLATES[ev.type]?.(ev.payload);
    if (!t) return;
    const inserted = await tx(pool, async (c) => {
      if (!(await firstTime(c, 'notification', 'notification', ev.event_id))) return false;
      await c.query(
        `INSERT INTO notification.notifications (event_id, user_id, order_id, channel, template, body) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (event_id) DO NOTHING`,
        [ev.event_id, ev.payload.user_id, ev.payload.order_id, t.channel, t.template, t.body],
      );
      return true;
    });
    if (inserted) {
      sent.inc({ template: t.template });
      log.info({ event: 'notification_sent', template: t.template, channel: t.channel, order_id: ev.payload.order_id }, t.body);
    }
  };

  const consumer = startConsumer({ group: 'notification', topic: 'orders', log, metrics, handler });
  await app.listen({ port: config.ports.notification, host: '0.0.0.0' });
  log.info({ port: config.ports.notification }, 'notification worker running');
  return { kit, consumer, stop: async () => { await consumer.stop(); await app.close(); } };
}
