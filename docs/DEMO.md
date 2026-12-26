# Walkthrough script (≈10 minutes)

## 0. Before you start
Live site: run `blinkut verify https://<your-url>` ten minutes before, and open the page with your key
(`https://<your-url>/#key=<DEMO_TOKEN>`, printed by `deploy/gcp/up.sh`). Local: `docker compose up --build` or `make run`.

**Most of this demo needs only the front page.** Go down it from top to bottom: run a sale of 50 boxes for 500 buyers, try the
four cheats, follow one order through six services, break payments for 45 seconds and ask the AI why, then the two bonus
features. The commands below are for judges who want to see it in a terminal.

## 1. Zero oversell (2 min)
```bash
k6 run loadtest/flash-sale.js                    # about a minute
k6 run -e PROFILE=full loadtest/flash-sale.js    # the brief's 3,000 requests a second; needs 4 CPUs
```
Point at the summary: every unit sold, `oversell_count 0`, `error_rate 0`, and the many `409 sold_out` answered from
Redis. Then `curl '/api/eval/stats?store_id=…&product_id=…'` → `invariant_ok: true`.
Why it holds: one conditional `UPDATE … WHERE available >= qty` + `CHECK` constraints (ARCHITECTURE §3).

## 2. Saga + idempotency (2 min)
Reserve → checkout twice with the same `Idempotency-Key` (second response has `idempotent-replayed: true`, same id) →
`GET /api/orders/:id?include=saga` shows `hold_reservation → create_payment → confirm_reservation`.
Show a declined payment: send `X-Simulate-Payment: decline` with the checkout → order `FAILED`,
saga shows `release_reservation`, stock back in `available`. Then `X-Simulate-Payment: lost_webhook`: the provider never calls back,
and the order still becomes `CONFIRMED` in about 10 s because the recovery worker asks.

## 3. Events, replay, chaos (2 min)
* `make chaos` (`blinkut chaos`) → `RESULT PASS: produced=… applied=… lost=0` (worker SIGKILLed mid-flow, partitions taken over, pending reclaimed).
* `blinkut replay rebuild` → read model rebuilt atomically from the outbox event log.
* `blinkut dlq depth` / `blinkut dlq list catalog` / `blinkut dlq replay catalog`.

## 4. AI ops (2 min)
```bash
blinkut incident            # inventory latency fault at T+60s  (or: blinkut incident payment)
```
On the live site: `BASE_URL=https://<your-url> DEMO_TOKEN=<token> blinkut incident payment`.
It prints the copilot's answer to "why did checkout errors spike at HH:MM?": the change event, first error, peak
minute, error signatures (`upstream_failure: inventory hold timeout`, `HTTP 503 POST /internal/checkout`), the
inventory p95 jump, actions, and correlation ids to trace (`GET /api/ops/trace/<id>`).
This answer is worked out by rules. Any AI model can be plugged in to word it and look further (README, "Plug in any AI model").
Same tools over MCP, for any MCP client:
```json
{ "mcpServers": { "blinkut-ops": { "command": "blinkut", "args": ["mcp"],
  "env": { "DATABASE_URL": "postgres://postgres:postgres@localhost:5432/blinkut", "REDIS_URL": "redis://localhost:6379" } } } }
```

## 5. Bonus (1 min)
* `POST /api/cart/reserve-nearest {"product_id","qty","lat","lng"}` → reserves at the nearest store that has stock
  (skips sold-out stores; the conditional UPDATE is still the arbiter).
* `GET /api/stores/:id/restock-suggestions` → velocity/min, minutes to stock-out, suggested qty, urgency.
* Kubernetes: `scripts/kind.sh`, or show the `kubernetes` job of the latest CI run (Actions tab): 23 checks on a cluster, then a
  pod killed during a sale.

## Likely questions — short answers
* **Consistency model?** Strong, linearizable per stock row (single conditional UPDATE, DB constraints); eventual but
  monotonic read model (version-guarded, < 1 s); saga-based eventual consistency for orders with compensations.
* **Hardest race?** Payment succeeding as the reservation expires. Fixed by: hold extends TTL past the payment
  deadline, confirm is state-guarded (cannot resurrect released units), late money is refunded (rollback + retry if
  refund fails).
* **Why Redis Streams?** Ordered partitions with leases, consumer groups + `XAUTOCLAIM` recovery, replay, DLQ, and
  zero extra infrastructure (Redis already runs limits/waiting room/cache). The outbox is the source of truth, so the
  broker's `everysec` durability is acceptable. Kafka/Redpanda is the 10x path with the same envelope and keys.
* **What breaks first at 10x?** The hot stock row (lock serialization per SKU-store), then checkout settlement /
  Postgres connections, then the single Redis. Fixes: stock buckets, PgBouncer + horizontal checkout, Redis split /
  Kafka, sharded relays. Correctness never breaks — only latency and 429s grow.
