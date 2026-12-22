# Event catalogue

Machine-readable JSON Schemas live in [`contracts/events/`](../contracts/events); the
contract test in `internal/inventory` checks the events the services really send against them.

## Envelope (all events)

| Field | Type | Meaning |
|---|---|---|
| `event_id` | uuid | unique; consumers dedupe on it |
| `type` | string | e.g. `inventory.stock.reserved` |
| `schema_version` | 1 | bump on breaking change; consumers must ignore unknown fields |
| `occurred_at` | ISO time | commit time at the producer |
| `producer` | `inventory` \| `checkout` | |
| `aggregate_type` / `aggregate_id` | `stock` / `store:product`, `order` / order id | |
| `partition_key` | string | `store_id:product_id` (stock) or `order_id` (orders) → partition `FNV1a(key) % 16` |
| `sequence` | int | aggregate version after the change; strictly increasing per aggregate |
| `correlation_id` | string | request that caused it (trace stitching) |
| `payload` | object | below |

Transport: written to `<producer>.outbox` **in the same transaction** as the state change; the relay leader XADDs it
to `stream:<topic>:p<n>` (`topic` = `inventory` or `orders`) with field `e` = JSON envelope. Published rows stay in
the outbox as the replayable event log.

Redis keeps an event until every consumer group has confirmed it and it is a minute old (`STREAM_KEEP_SEC`). If a group is
more than 100,000 events behind (`STREAM_MAX_BEHIND`), the relay pauses and events wait in the outbox. The stream is
the delivery van, the outbox is the archive.

## Topic `inventory` (producer: inventory, key: `store:product`)

Every stock event carries the **post-image** of the stock row, so consumers never need to read inventory:
`store_id, product_id, total, available, reserved, sold, version`.

| Type | Extra payload | When |
|---|---|---|
| `inventory.stock.seeded` | `name, price_paise, is_flash` | stock (re)set |
| `inventory.stock.reserved` | `reservation_id, qty, user_id, expires_at` | available → reserved |
| `inventory.stock.sold` | `reservation_id, order_id, qty, user_id` | reserved → sold (payment confirmed) |
| `inventory.stock.released` | `reservation_id, qty, reason, order_id` | reserved → available (payment failed / timeout / cancel) |
| `inventory.stock.expired` | `reservation_id, qty, reason='ttl_expired', order_id` | reservation TTL elapsed (sweeper) |

Consumers: **catalog** (read model, sold-out flag, cache invalidation, sales velocity).

## Topic `orders` (producer: checkout, key: `order_id`)

Payload: `order_id, user_id, reservation_id, store_id, product_id, qty, amount_paise, status, failure_reason, payment_id`.

| Type | Status | When |
|---|---|---|
| `checkout.order.created` | PENDING_PAYMENT | reservation held, order persisted |
| `checkout.order.confirmed` | CONFIRMED | payment captured + stock confirmed |
| `checkout.order.failed` | FAILED | payment declined → reservation released |
| `checkout.order.expired` | EXPIRED | no payment by deadline → payment cancelled, reservation released |
| `checkout.order.refunded` | REFUNDED | paid but stock lost / paid after expiry → refunded |

Consumers: **notification** (one message per event, idempotent).

## Example

```json
{
  "event_id": "3b0a1f0e-9b7e-4c1c-9a53-2f8a7a4f2d10",
  "type": "inventory.stock.reserved",
  "schema_version": 1,
  "occurred_at": "2026-11-01T14:30:00.123Z",
  "producer": "inventory",
  "aggregate_type": "stock",
  "aggregate_id": "store-42:diwali-sweets-box",
  "partition_key": "store-42:diwali-sweets-box",
  "sequence": 1187,
  "correlation_id": "c0a8012e-5d1f-4a52-8f0d-6f0b0b2a9e11",
  "payload": {
    "reservation_id": "9f1c…", "qty": 1, "user_id": "u_81", "store_id": "store-42", "product_id": "diwali-sweets-box",
    "total": 500, "available": 313, "reserved": 41, "sold": 146, "version": 1187, "expires_at": "2026-11-01T14:32:00Z"
  }
}
```

## Consumer guarantees

* At-least-once delivery; handlers are idempotent (`processed_events` + `version` guards).
* Ordered per partition key (single owner per partition via Redis lease).
* Poison messages: 5 attempts with exponential backoff, then `dlq:<group>` (`blinkut dlq list|replay <group>`). An event is
  confirmed only once it is safely in that queue.
* Replay: `blinkut replay rebuild` (read model from the event log, atomic) or `blinkut replay rewind`.
