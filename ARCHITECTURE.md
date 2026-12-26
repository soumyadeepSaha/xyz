# Architecture

What the system looks like, what it stores, why it was built this way, and what each choice costs.

[1 Topology](#1-topology) · [2 Data model](#2-data-model) · [3 Consistency](#3-consistency-model) · [4 Saga](#4-checkout-saga) ·
[5 Hardest race](#5-the-hardest-race-and-how-its-closed) · [6 Broker](#6-event-backbone-why-redis-streams) ·
[7 Spikes](#7-spike-protection-in-order-of-cost) · [8 Crashes](#8-when-a-server-copy-dies) · [9 At 10x](#9-what-breaks-first-at-10x-500k-units-30k-reqs-at-8-pm) ·
[10 Observability](#10-observability) · [11 Trade-offs](#11-trade-offs)

All diagrams, including classes, tables and failure sequences: [docs/DIAGRAMS.md](docs/DIAGRAMS.md).

## 1. Topology

```mermaid
flowchart LR
  C[Clients / k6] -->|JWT| GW[gateway :8080<br/>auth · rate limit · waiting room<br/>sold-out fast path · shedding · breaker]
  PSP[payment-mock :8084<br/>delayed · signed · flaky webhooks] -->|X-Signature| GW
  GW -->|internal JWT| INV[inventory :8082<br/>stock truth · reservations TTL<br/>per-SKU bulkhead · sweeper]
  GW -->|internal JWT| CO[checkout :8083<br/>orders · Idempotency-Key<br/>saga orchestrator · recovery worker]
  GW -->|internal JWT| CAT[catalog :8081<br/>CQRS read model<br/>L1 + Redis cache]
  CO -->|hold / confirm / release| INV
  CO -->|create / query / cancel / refund| PSP
  INV -->|same tx| OBI[(inventory.outbox)]
  CO -->|same tx| OBC[(checkout.outbox)]
  OBI -->|relay leader| RS[[Redis Streams<br/>stream:inventory:p0..p15]]
  OBC -->|relay leader| RO[[Redis Streams<br/>stream:orders:p0..p15]]
  RS -->|group catalog| CAT
  RO -->|group notification| NW[notification worker]
  GW & INV & CO & CAT & NW & PSP -. logs + /metrics .-> OPS[ops-copilot :8085<br/>RCA by rules · optional AI model · MCP · dashboard]
```

Each service owns a Postgres **schema** (`inventory`, `checkout`, `catalog`, `notification`, `ops`) and never touches
another's; data crosses boundaries only through internal APIs or events. One container image, `SERVICE=` picks the role.

| Service | Owns | Talks to |
|---|---|---|
| gateway | nothing persistent (limits/waiting room in Redis) | inventory, checkout, catalog, ops-copilot |
| inventory | `stock`, `reservations`, `outbox` | — (publishes events) |
| checkout | `orders`, `idempotency_keys`, `webhook_events`, `saga_steps`, `outbox` | inventory, payment provider |
| catalog | `products`, `product_view`, `sales_buckets` (read model) | consumes inventory events; inventory event log for rebuild |
| notification | `notifications` | consumes order events |
| payment-mock | payments in Redis | sends webhooks to the gateway |
| ops-copilot | `metric_points` | scrapes `/metrics`, reads `ops:logs` stream |

Auth: clients carry a user JWT (HS256) checked at the gateway. Every hop behind it carries a **60-second internal
JWT** whose audience is the target service and which carries the user id; services reject requests without one,
so a leaked user token cannot reach inventory/checkout directly.

## 2. Data model

One Postgres database, one schema per service. Lines between schemas are ids carried in calls and events, not foreign keys.

```mermaid
erDiagram
  STOCK ||--o{ RESERVATIONS : "store_id, product_id, round"
  RESERVATIONS ||--o| ORDERS : "reservation_id UNIQUE"
  ORDERS ||--o{ SAGA_STEPS : "order_id"
  ORDERS ||--o{ WEBHOOK_EVENTS : "order_id"
  STOCK ||--o{ INVENTORY_OUTBOX : "same statement"
  ORDERS ||--o{ CHECKOUT_OUTBOX : "same transaction"
  INVENTORY_OUTBOX ||--o{ PRODUCT_VIEW : "events"
  CHECKOUT_OUTBOX ||--o{ NOTIFICATIONS : "events"
```

| Table | What it is for | The rule it enforces |
|---|---|---|
| `inventory.stock` | the truth: total, available, reserved, sold | `available >= 0` and `available + reserved + sold = total` |
| `inventory.reservations` | who holds which units, until when | one row per (user, idempotency key) |
| `inventory.outbox`, `checkout.outbox` | events waiting to be published, then the full history | unique `event_id`, written with the change itself |
| `checkout.orders` | one purchase and where it stands | one order per reservation |
| `checkout.idempotency_keys` | the answer already given to a key | one row per (user, key) |
| `checkout.webhook_events` | payment messages already used | one row per event id |
| `checkout.saga_steps` | what was done for an order, for support and the copilot | |
| `catalog.product_view` | the copy that shoppers read | `version` only moves forward |
| `notification.notifications` | messages sent | one per event |
| `ops.metric_points` | metrics history for the copilot | |

`round` counts how often a product was seeded. A reservation belongs to the round it took stock from, so the audit never
mistakes sales from before a re-seed for oversold units. Columns: [docs/DIAGRAMS.md](docs/DIAGRAMS.md), diagram 5.

## 3. Consistency model

* **Stock is strongly consistent, single-writer per row.** The `inventory.stock` row for (store, product) is the
  only source of truth. A reservation is one SQL statement:

  ```sql
  WITH s AS (UPDATE inventory.stock SET available = available - $qty, reserved = reserved + $qty, version = version + 1
              WHERE store_id = $1 AND product_id = $2 AND available >= $qty RETURNING …),
       r AS (INSERT INTO inventory.reservations … SELECT … FROM s RETURNING …),
       o AS (INSERT INTO inventory.outbox … SELECT … FROM s, r)
  SELECT … FROM s, r, o;
  ```

  Concurrent reservers queue on the row lock; under READ COMMITTED Postgres re-evaluates `available >= qty` against
  the latest committed row after the lock is granted (EvalPlanQual), so the 41st buyer of 40 units matches zero rows.
  On top of that, `CHECK (available >= 0)` and `CHECK (available + reserved + sold = total)` make an oversell
  *unrepresentable* — even a future bug cannot commit one.
* **Reservation state machine** (`ACTIVE → HELD → CONFIRMED`, or `→ RELEASED / EXPIRED`) moves units between
  `available`, `reserved` and `sold` in the same statement as the state change and its outbox event. Transitions are
  guarded by the current state, so they are idempotent and race-safe (confirm vs release on the same reservation:
  exactly one wins; the loser gets a typed 409).
* **Read model is eventually consistent, monotonic.** Catalog applies events in per-product order and every row
  carries the inventory `version` it reflects; the upsert is `WHERE view.version < event.version`, so duplicates
  and late events can never move it backwards. Typical staleness is well under a second
  (`event_end_to_end_seconds` metric); the UI is told `stock_version` and `as_of`.
* **Orders: saga with compensations, not 2PC.** Money and stock converge to one of: CONFIRMED (paid + sold),
  FAILED/EXPIRED (not charged, stock released), REFUNDED (charged then refunded, stock not sold). Never "charged and
  not delivered" and never "delivered twice".
* **Events: at-least-once delivery, effectively-once effects.** Outbox → stream may duplicate (crash between XADD and
  marking published); consumers dedupe by `event_id` inside the same transaction as their side effect.

## 4. Checkout saga

```mermaid
sequenceDiagram
  participant U as Client
  participant G as Gateway
  participant CO as Checkout
  participant I as Inventory
  participant P as Payment provider
  U->>G: POST /api/checkout (Idempotency-Key)
  G->>CO: internal JWT
  CO->>CO: claim (user,key) — replay / 422 / wait if seen
  CO->>I: hold(reservation, order_id)  [ACTIVE→HELD, TTL extended past payment deadline]
  CO->>CO: tx: insert order PENDING_PAYMENT + outbox order.created
  CO-->>U: 200 {id, status: PENDING_PAYMENT}
  CO-)P: create payment (Idempotency-Key = order id)   [async, recovery worker retries]
  P--)G: webhook payment.succeeded (signed, delayed, maybe dropped / duplicated)
  G->>CO: forward raw body + X-Signature
  CO->>CO: verify HMAC + tolerance, dedupe event id, lock order row
  CO->>I: confirm(reservation, order_id)  [HELD→CONFIRMED, reserved→sold]
  CO->>CO: CONFIRMED + outbox order.confirmed
  Note over CO,I: declined → release → FAILED · no webhook by deadline → query/cancel at provider → release → EXPIRED<br/>confirm refused (reservation lost) or paid after expiry → refund → REFUNDED
```

Idempotency, layer by layer:

| Duplicate | Guard |
|---|---|
| client retries `POST /checkout` (same key) | `idempotency_keys (user, key)` row claimed with `INSERT … ON CONFLICT DO NOTHING`; finished → replay stored response (refreshed status); different body → 422; in-flight duplicate waits then replays; transient failure releases the key so a retry can run |
| new key, same reservation | `orders.reservation_id UNIQUE` + hold is bound to one `order_id` → returns the existing order |
| payment creation retried | provider idempotency key `order-<id>` (`SET NX`) |
| webhook redelivered / duplicated | `webhook_events.event_id` PK inserted in the same transaction as the transition |
| webhook races the timeout worker | both run under `SELECT … FOR UPDATE` on the order and only act from `PENDING_PAYMENT` |
| inventory confirm/release retried | state-guarded transitions return `idempotent: true` |
| event redelivered to a consumer | `processed_events (consumer, event_id)` + version guards |

**When the webhook never comes.** The recovery worker runs every 2 s. It creates payments that failed to start, asks the
provider about payments with no webhook for 8 s, and settles orders past the 45 s deadline. It steps over an order the
provider gives no usable answer for, so one stuck order cannot hold up the rest. See diagrams 9, 10 and 16 in
[docs/DIAGRAMS.md](docs/DIAGRAMS.md).

## 5. The hardest race (and how it's closed)

**"Payment succeeds just as the reservation expires."** Naively: the TTL sweeper releases the units at T, someone
else reserves them at T+1ms, the payment webhook for the first buyer arrives at T+2ms and confirms → two people own
one unit. We close it with three rules:

1. **Hold extends the TTL past the payment deadline.** Checkout's hold moves the reservation to `HELD` with
   `expires_at = now + payment_timeout + grace`. The saga's own deadline (45 s) always fires before the sweeper could
   (105 s), so the *checkout* decides the outcome, not the clock.
2. **Confirm is defined by state, not time.** `confirm` succeeds only from `ACTIVE|HELD` for that `order_id`. If the
   sweeper (or a release) got there first the reservation is `EXPIRED/RELEASED`, the units are already back in
   `available`, and confirm returns 409 — it can never resurrect them.
3. **Late money is refunded, never kept.** On a 409 from confirm, or a success webhook for an order we already
   expired, checkout refunds (idempotency key `refund-<order>`) and marks the order `REFUNDED`. If the refund call
   fails, the transaction rolls back and the webhook is retried — so "charged but not delivered" is not a terminal state.

Runner-up: **the cancel-vs-succeed race at the deadline.** The timeout worker asks the provider to cancel a pending
payment; if it settled meanwhile, cancel returns 409 with the payment status and the worker takes the success path.
And: **the same Idempotency-Key in flight twice** (double tap) — the second request waits on the claimed key and
replays the first's response instead of creating a second order. See `internal/e2e` for the tests.

## 6. Event backbone: why Redis Streams

Requirements: per-product ordering, at-least-once with crash recovery, replay, consumer groups, DLQ, and something
the judges can run with `docker compose up`.

* **Ordering:** 16 partitions per topic (`stream:inventory:p{0..15}`), partition = FNV-1a(`store:product`) % 16.
  A Redis lease (`SET NX PX`, renewed by compare-and-pexpire) makes exactly one consumer instance own a partition at a
  time and it processes that partition strictly in order. Version guards make ordering bugs harmless anyway.
* **At-least-once + recovery:** consumer groups; ack after the handler commits. On takeover the new owner
  `XAUTOCLAIM`s the previous owner's pending entries before reading new ones (`blinkut chaos`: SIGKILL mid-flow,
  0 lost).
* **Replay:** two levels — rewind a consumer group (`XGROUP SETID … 0`) or rebuild the read model from the durable
  outbox tables (published rows are kept as the event log) in one transaction (readers see the old model until commit).
* **Bounded memory:** the relay deletes an event from Redis once every consumer group has confirmed it and it is a minute
  old. If a consumer falls 100,000 events behind, the relay pauses and new events wait in Postgres. Without this, a
  256 MB Redis was full after about 68,000 orders and payments stopped.
* **DLQ:** after 5 attempts with backoff an event goes to `dlq:<group>` with the error; `blinkut dlq list|replay <group>`.
* **Operational fit:** we already need Redis for rate limits, the waiting room, the sold-out fast path and caching;
  a second stateful system (Kafka + ZooKeeper/KRaft) would add risk for a hackathon-scale deploy.

Trade-off we accept: Redis Streams durability is AOF-`everysec` (up to ~1 s of stream data on a hard crash). That's
safe here because **the outbox, not the broker, is the source of truth**: anything lost from the stream is still in
the outbox and can be re-published/replayed. At 10x we'd move to Kafka/Redpanda — the envelope, partition key and
consumer contract stay identical (see §9).

## 7. Spike protection (in order of cost)

1. **In-flight cap** of 2,000 per gateway process → 429 + Retry-After (backpressure before anything queues).
2. **Edge admission in one Redis round-trip (Lua):** sold-out flag → per-user token bucket → FIFO waiting room.
   * Sold-out flag is set by the catalog projector when an event shows `available = 0` (2 s TTL, cleared on release).
     After a sell-out, the "too-late" stampede is answered from Redis without touching inventory.
   * **Waiting room** (flash SKUs): every user gets a ticket from a per-SKU counter; a "served" cursor advances at
     `FLASH_ADMIT_PER_SEC`; ticket ≤ served → admitted, else 429 with `Retry-After = position / rate` and the position.
     FIFO-fair, O(1), stateless gateways. An idle room starts full, so normal traffic is never queued.
3. **Circuit breaker** per downstream and per lane: when inventory fails, the gateway sheds with 429 instead of piling
   timeouts. A caller that hangs up is not counted as a failure, and trouble in the webhook lane cannot refuse new checkouts.
4. **Bulkheads in inventory:** at most 16 reserves at once per product and 24 in total, each with a bounded line; beyond →
   429 before any database work. One flash product cannot eat the connections that other products need, and part of the
   pool is always left for holding, confirming and releasing.
5. **Catalog isolation + caching:** L1 in-process (250 ms, single-flight) → Redis (invalidated by events) → read
   model; stale-if-error at the catalog and again at the gateway. The catalog never calls inventory, so a slow or dead
   inventory cannot take browsing down.
6. **Paid orders first:** at most 16 new checkouts run at once and the rest wait in a short line. Settling payments has its
   own database pool and connections. A webhook is finished even if the provider hangs up, and a repeat that arrives
   meanwhile shares its result. Without this, 120 orders/s on two cores ended with 1,979 paid orders refunded.
7. **Connection budget:** at boot each process reads the server's `max_connections`, takes 70% (or `DB_MAX_CONNS`) and
   shrinks its pools to fit, along with the bulkheads. In a rehearsal against a 100-connection Postgres, the
   single-process build used to fail 6,276 connection attempts during a spike; it now makes none and peaks at 60.

## 8. When a server copy dies

Every internal call can be repeated safely: orders, keys and event ids make a repeat harmless. So when a connection breaks,
the caller asks another copy once, 20 ms later, and the buyer notices nothing. The gateway adds a key to every reserve
that has none; if the first copy took the unit and died before answering, the repeat finds that reservation instead of
taking a second unit. A slow answer is not repeated, because repeating work for a busy service makes it busier.

A dead copy's address can stay listed for a moment, so with several addresses each gets 400 ms before the next is tried.
CI kills an inventory copy with `kill -9` in the middle of a sale and checks the stock and the error rate.

## 9. What breaks first at 10x (500k units, ~30k req/s at 8 PM)

Measured on a 4-CPU GitHub machine ([results](loadtest/results/RESULTS.md)): 3,521 req/s on one product with 0 errors and a p95 of
142 ms. When nearly every buyer pays, this is what fills up first, in order:

1. **The hot stock row.** Every reserve/confirm/release for one (store, product) serialises on one row lock, held
   until the commit's WAL flush. Measured: 100 to 200 complete
   orders/s on one product, depending on the machine, before the rest get a 429. *Fix:* stock **buckets** — split a SKU's stock into K
   sub-rows (`bucket = hash(user) % K`, fall back to scanning siblings when one is empty); the conservation CHECK holds
   per bucket, so zero-oversell is preserved. Alternative: Redis Lua decrement as the admission gate with Postgres as
   the ledger (async reconciliation) — faster, but two sources of truth; we chose not to start there.
2. **Checkout settlement** (webhook → lock order → confirm in inventory → commit) and the Postgres connection count.
   *Fix:* PgBouncer (transaction mode), batch confirms per SKU, split `checkout` DB from `inventory` DB (already
   schema-isolated), scale checkout horizontally (stateless; recovery uses `SKIP LOCKED`).
3. **Single Redis** (limits + waiting room + streams + cache). *Fix:* separate Redis for streams vs. edge state;
   Redis Cluster with `{sku}` hash tags; or move the bus to **Kafka/Redpanda** (16 → 64+ partitions, same keys).
4. **Outbox relay is a single leader per service.** ~10–20k events/s per relay; *fix:* shard the relay by
   partition (lease per partition range) — the outbox already stores `partition_key`.
5. **Gateway CPU** (JWT + JSON). Stateless → HPA; verified-token cache already in place.

What does *not* break: correctness. Every layer that can be overloaded sheds with 429/Retry-After or queues; none of
them can produce an oversell, a double charge or a double confirm.

## 10. Observability

* **Logs:** `log/slog` JSON, one line per event, with `service`, `correlation_id`, `user_id`. The correlation id is set at
  the gateway (or accepted from `x-correlation-id`), propagated on every internal call, stored in every event
  envelope, sent to the payment provider and echoed back on its webhook — so one id follows a purchase from the
  click to the notification. Routine lines are kept for a sample of **whole requests**: the choice is made from the id, so
  every service keeps the same ones. Failures are always kept. `X-Correlation-Id: trace-…` keeps one order on purpose
  and gives it its own small log (`GET /api/ops/trace/{id}`).
* **Metrics:** Prometheus per service — RED (`http_requests_total`, `http_request_duration_seconds`) plus
  reservations by result, saga outcomes and compensations, saga step latency, upstream latency, outbox backlog and
  relay delay, consumer outcomes and end-to-end lag, bulkhead queue, shed reasons. Grafana dashboard in
  `deploy/grafana`, live built-in dashboard at `/dashboard` on the gateway.
* **AI ops copilot** (`POST /api/ops/ask`, MCP server `blinkut mcp`): reads the time in the question (Indian time), compares
  that window with the 10 minutes before it, groups the errors, finds unusual metrics and "what changed", and matches
  known failure patterns (provider outage, slow inventory, no free connections, full Redis, load spike, pipeline
  failures). The answer has the cause, its evidence, the first error, the peak minute and what to do. Asked about a
  quiet minute, it says so and names the nearest failures of the last 24 hours. This is a
  rules engine: no AI model is involved unless one is set up. Then a model of any provider gets the evidence and the same
  tools, looks further and words the answer; if it fails, the rules answer stands. The model sits behind one interface
  (`Provider`) with two adapters, the widely used chat completions format and Anthropic's. Every answer says which it was.

## 11. Trade-offs

| We chose | Instead of | What it gives | What it costs |
|---|---|---|---|
| Postgres decides every sale | a counter in Redis | one source of truth; the database itself refuses an oversell | one product at one store is limited by one row lock (§9) |
| Redis Streams | Kafka | nothing extra to run; the judges need one command | up to about a second of stream data is lost if Redis crashes hard; the outbox still has it |
| Saga with undo steps | one transaction across services | each service stays independent and can be down for a while | an order is `PENDING_PAYMENT` for a few seconds |
| Catalog reads its own copy | asking inventory each time | browsing survives an inventory outage | stock on the page can be about a second old; the reserve is what counts |
| Refusing with 429 | queueing everybody | those who get in are served quickly | some buyers have to try again |
| One Go program for all roles | a program per service | one image to build and test; runs as one process or as seven | a change to one service rebuilds all |
| Rules first, any AI model optional | an AI model for every answer | free, instant and repeatable answers on a public page | unknown kinds of failure get a plainer answer |
| SQL with sqlc | an ORM | the one statement that matters is exactly as written, and types are checked | queries have to be written by hand |
| Practice payment provider | a real one | delayed, lost, repeated and declined payments on demand | no real money moves |
