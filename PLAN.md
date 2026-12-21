# Blinkut Flash Sale — Project Plan

Goal: survive an 8 PM festival spike (50k units, 20 SKUs, 500 dark stores) with **zero oversell**,
a checkout that degrades instead of falling over, and a catalog that reflects shelf stock within seconds.

## Key decisions (and why)

| Decision | Choice | Why |
|---|---|---|
| Source of truth for stock | Postgres row per (store, product) with `CHECK (available >= 0)` | A single conditional `UPDATE … WHERE available >= qty` is linearizable per row; the CHECK constraint makes oversell *physically impossible*, not just unlikely. |
| Reserve hot path | One SQL statement (CTE: update stock + insert reservation + insert outbox) | One round-trip, one row lock hold, atomic with the outbox → no dual write. |
| Broker | Redis Streams, 16 partitions keyed by `store:product` | Already needed Redis for rate limits / waiting room / cache; consumer groups give at-least-once + `XAUTOCLAIM` crash recovery; partition leases give per-product ordering; trivially reproducible for the judges. Kafka/Redpanda is the 10x path (same envelope, same partition key). |
| Consistency model | Strong for stock (inventory DB), eventual (< 1 s typical) for the catalog read model; read model guarded by per-row `version` so reordered/duplicated events can never move it backwards. |
| Saga | Orchestrated by checkout, persisted state machine, compensation = release reservation / refund payment, timeouts via a recovery worker. |
| Idempotency | `Idempotency-Key` table (per user) on checkout, unique `reservation_id` per order, deduped webhook ids, idempotent inventory transitions, idempotent consumers (`processed_events` + version guards). |
| Spike protection | Gateway: JWT auth, Redis token-bucket rate limit, waiting room for flash SKUs, sold-out fast path, in-flight load shedding (429 + Retry-After), circuit breaker. Inventory: per-SKU bulkhead. Catalog: Redis cache + in-process micro-cache + single-flight + stale-if-error, never calls inventory synchronously. |
| Language & data access | Go 1.26, `net/http`, pgx/v5 + **sqlc** (type-safe SQL, one generated package per service), **goose** migrations embedded in the binary | sqlc keeps the hot-path SQL exactly as written (one-statement reserve) with compile-time types; goose runs on boot under a Postgres advisory lock so N replicas can start together. |
| Observability | slog JSON logs with `correlation_id` (propagated over HTTP and inside events), Prometheus RED metrics, Grafana dashboard + built-in live dashboard, AI ops copilot (HTTP + MCP server). |

## Services

1. **gateway** – public `/api/*`, auth, rate limit, waiting room, shedding, routing, internal service tokens.
2. **inventory** – stock truth, reservations with TTL, hold/confirm/release, expiry sweeper, outbox relay.
3. **checkout** – orders, idempotency, payment saga, signed webhook intake, timeout/compensation worker, outbox relay.
4. **catalog** – CQRS read model + caching, consumes inventory events, replay/rebuild, restock suggestions (bonus).
5. **payment-mock** – delayed, signed, sometimes-declined, sometimes-dropped/duplicated webhooks; refunds.
6. **notification-worker** – consumes order events, idempotent sends.
7. **ops-copilot** – ingests logs + metrics, answers "why did checkout errors spike at 20:03?", exposes MCP tools.

## Milestones (one commit series each) — all delivered ✅

1. Plan, scaffold, shared libs (db, redis, logger, metrics, auth, event bus).
2. Inventory service + outbox relay + TTL sweeper + concurrency test (zero oversell).
3. Catalog read model + consumers (idempotent, ordered, replayable) + DLQ.
4. Payment mock + checkout saga + webhook signature + compensation.
5. Gateway: auth, rate limit, waiting room, backpressure, eval hooks.
6. Notification worker.
7. Observability + AI ops copilot + MCP server + dashboards.
8. k6 load test (+ reproducible CI load-test workflow) + evidence; chaos test.
9. Bonus: nearest-store fulfilment, restock suggestions, Kubernetes/Helm.
10. Docs: architecture, consistency model, races, 10x analysis.

## Status

All mandatory items (M1–M7), both good-to-haves (G1 chaos, G2 DLQ + replay) and all three bonuses
(nearest-store fulfilment, restock suggestions, Helm/Kubernetes) are implemented, tested and documented.
See README.md for the requirement → code map and loadtest/results/RESULTS.md for numbers.
