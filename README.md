# Dhamaka — zero-oversell flash-sale engine

> *Zero oversell. Zero meltdown. Every unit sold exactly once.* Built for Blinkut's festival flash sale (binary: `blinkut`).

8 PM, festival night: 50,000 units of 20 hot products across 500 dark stores. This repo rebuilds the core so it
**never oversells**, **sheds load instead of falling over**, and keeps **app stock within ~1 s of the shelf**.

```
client ──► gateway ──► inventory (stock truth, TTL reservations) ──outbox──► Redis Streams ──► catalog (CQRS read model)
              │                                                                         └──► notification worker
              └──► checkout (saga: hold → pay → confirm | release | refund) ◄── signed webhooks ── payment provider (mock)
ops-copilot: scrapes metrics + reads structured logs → answers "why did checkout errors spike at 20:03?" (HTTP + MCP)
```

| | |
|---|---|
| Architecture, consistency model, hardest race, broker choice, 10x analysis | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| Event schemas | [docs/EVENTS.md](docs/EVENTS.md) · [contracts/events](contracts/events) |
| API (OpenAPI 3.1) | [contracts/openapi.yaml](contracts/openapi.yaml) · Swagger UI at `/docs` |
| Load test evidence | [loadtest/results/RESULTS.md](loadtest/results/RESULTS.md) · reproducible in CI (`.github/workflows/loadtest.yml`) |
| Demo script for the walkthrough | [docs/DEMO.md](docs/DEMO.md) |

## Tech stack

| Concern | Choice |
|---|---|
| Language | **Go 1.26** — one static binary (`blinkut`) for every service and operator tool |
| HTTP | standard library `net/http` (Go 1.22+ routing), custom middleware kit (`internal/platform/httpx`) |
| Database | **PostgreSQL 16** via **pgx/v5** (pgxpool), one schema per service |
| Data access | **sqlc** — type-safe Go generated from plain SQL (`db/queries` → `internal/<service>/<service>db`) |
| Migrations | **goose** — SQL migrations in `db/migrations`, embedded in the binary, applied on boot under a Postgres advisory lock |
| Broker / cache / limits | **Redis 7** via go-redis/v9: Streams (event bus, 16 partitions, consumer groups), Lua (rate limit, waiting room), cache |
| Auth | golang-jwt/v5 — user JWT at the edge, audience-scoped 60 s internal JWTs between services |
| Observability | `log/slog` JSON logs with correlation ids, Prometheus `client_golang` RED metrics, Grafana dashboard |
| AI ops | rules engine + Claude (Messages API, tool use), MCP server over stdio |
| Tests | `go test` (unit, integration on real Postgres/Redis, event contract tests, in-process e2e), k6 load test, chaos test |
| Deploy | distroless Docker image, docker-compose, Helm chart, Render blueprint, GitHub Actions |

Why sqlc over an ORM: the zero-oversell guarantee lives in one hand-written SQL statement
(conditional decrement + reservation + outbox in a single CTE). sqlc keeps that SQL exactly as written and still
gives compile-time-checked Go types; CI fails if the generated code drifts from the SQL (`sqlc diff`).

## Layout

```
cmd/blinkut/            single binary: serve | migrate | mcp | dlq | replay | chaos | incident
db/migrations/          goose migrations (embedded)          db/queries/   sqlc queries per service
internal/platform/      config, logx, metrics, httpx (server+client), auth, events (outbox relay, consumer, DLQ), store
internal/inventory/     stock truth, reservations, sweeper    internal/checkout/   orders + payment saga
internal/catalog/       CQRS read model + caches              internal/gateway/    edge: auth, limits, waiting room
internal/payment/       mock PSP                              internal/notification/  order notifications
internal/ops/           AI ops copilot, MCP, dashboard        internal/e2e/        end-to-end tests
contracts/  deploy/  loadtest/  docs/
```

## Quick start

**Docker (full topology, 2x inventory/catalog replicas, Prometheus, Grafana):**
```bash
docker compose up --build
# API http://localhost:8080   Swagger http://localhost:8080/docs
# Live ops dashboard + AI copilot http://localhost:8085/dashboard   Grafana http://localhost:3000
```

**Local (Go 1.26, Postgres 16, Redis 7):**
```bash
make run                      # migrate + every service in one process (EVAL_ENABLED=true)
SERVICE=gateway ./bin/blinkut # or one process per service: gateway, inventory, checkout, catalog, payment-mock, notification, ops-copilot
make test                     # unit + integration + contract + e2e (uses blinkut_test DB and Redis DB 1)
make generate                 # sqlc generate after editing db/queries or db/migrations
```

**One-click public deploy:** `render.yaml` (Render Blueprint: one container `SERVICE=all` + managed Postgres + Key Value).
Kubernetes: `helm install blinkut deploy/helm/blinkut` (HPA, PDB, probes, per-service deployments).

## Try the contract
```bash
B=http://localhost:8080
curl -s -XPOST $B/api/eval/setup -H 'content-type: application/json' \
     -d '{"store_id":"s1","product_id":"p1","stock":3,"users":2}'          # -> {"users":[{"id","token"},…]}
T=<token>
curl -s -XPOST $B/api/cart/reserve -H "authorization: Bearer $T" -H 'content-type: application/json' \
     -d '{"store_id":"s1","product_id":"p1","qty":1}'                      # -> {"reservation_id":…}  (409 sold out, 429 + Retry-After when shedding)
curl -s -XPOST $B/api/checkout -H "authorization: Bearer $T" -H 'Idempotency-Key: k1' \
     -H 'content-type: application/json' -d '{"reservation_id":"<id>"}'  # -> {"id":…, "status":"PENDING_PAYMENT"}
curl -s "$B/api/orders/<order id>?include=saga" -H "authorization: Bearer $T"   # -> CONFIRMED once the signed webhook lands
curl -s "$B/api/eval/stats?store_id=s1&product_id=p1"                        # -> oversold: 0, invariant_ok: true
```

## How each requirement is met

| Req | Where | How |
|---|---|---|
| **M1** services & contracts | `internal/*`, `contracts/` | 7 services (+ broker), schema-per-service with per-service sqlc packages, OpenAPI 3.1, JSON Schema per event (contract-tested), user JWT at the edge + audience-scoped internal JWTs |
| **M2** inventory, zero oversell | `db/queries/inventory.sql`, `internal/inventory` | single-statement conditional decrement + reservation + outbox; `CHECK (available>=0)` and `available+reserved+sold=total`; reserve → hold → confirm/release; TTL sweeper with `SKIP LOCKED`; tests fire 3,000 concurrent reserves at one SKU |
| **M3** checkout saga | `internal/checkout/saga.go` | orchestrated saga, mock PSP with delayed/signed/dropped/duplicated/declined webhooks, compensation (release, refund), deadline recovery, idempotency at every hop |
| **M4** event-driven sync | `internal/platform/events`, `internal/catalog` | transactional outbox (no dual writes), relay leader, 16 ordered partitions, idempotent version-guarded consumers, read model < 1 s, replay (rewind / atomic rebuild) |
| **M5** spike protection | `internal/gateway` | one-round-trip Lua edge admission (sold-out fast path, per-user token bucket, FIFO waiting room), in-flight cap, circuit breakers, per-SKU bulkhead, event-invalidated L1/L2 cache + stale-if-error; catalog never calls inventory |
| **M6** load test | `loadtest/flash-sale.js` | k6: browse + flash scenarios, reserve → checkout → double-tap retry; reports req/s, p95, error rate and audited **oversell count** (threshold `==0`); same run reproducible in CI |
| **M7** observability & AI ops | `internal/platform/logx`, `internal/platform/metrics`, `internal/ops` | correlation ids across HTTP, events and the PSP round-trip; RED + business metrics; Grafana + built-in dashboard; AI copilot (rules engine + Claude tool use) and an MCP server |
| **G1** chaos | `blinkut chaos` | SIGKILL a consumer mid-flow → lease takeover + `XAUTOCLAIM` → 0 events lost (runs in CI) |
| **G2** DLQ + replay | `blinkut dlq list\|replay <group>` | poison events → `dlq:<group>` after 5 attempts |
| **Bonus** | | nearest-store fulfilment (`POST /api/cart/reserve-nearest`), restock suggestions from sales velocity (`GET /api/stores/:id/restock-suggestions`), Helm chart + Kubernetes manifests |

## Operator commands
```bash
blinkut chaos                     # G1 chaos test
blinkut dlq depth | list <group> | replay <group> [ids...]
blinkut replay rebuild | rewind   # rebuild the read model from the event log / rewind the consumer group
blinkut incident [inventory|payment]   # inject a fault, then ask the copilot what happened
blinkut mcp                       # AI ops copilot as an MCP server (stdio)
k6 run -e BASE_URL=… loadtest/flash-sale.js
```

## Configuration
See `.env.example`. Notable: `EVAL_ENABLED` (test hooks), `PAYMENT_WEBHOOK_SECRET` (default `whsec_aiopen_r2_test`),
`RESERVATION_TTL_SEC`, `PAYMENT_TIMEOUT_SEC`, `FLASH_ADMIT_PER_SEC`, `USER_RATE_PER_SEC`, `PER_SKU_CONCURRENCY`,
`ANTHROPIC_API_KEY` (optional: Claude-written copilot answers), `OPS_TIMEZONE` (default Asia/Kolkata).
