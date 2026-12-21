# Blinkut Flash Sale — zero-oversell inventory for a festival spike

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
| Load test evidence | [loadtest/results/RESULTS.md](loadtest/results/RESULTS.md) |
| Demo script for the walkthrough | [docs/DEMO.md](docs/DEMO.md) |
| Plan | [PLAN.md](PLAN.md) |

## Quick start

**Docker (full topology, 2x inventory/catalog replicas, Prometheus, Grafana):**
```bash
docker compose up --build
# API http://localhost:8080   Swagger http://localhost:8080/docs
# Live ops dashboard + AI copilot http://localhost:8085/dashboard   Grafana http://localhost:3000
```

**Local (Node 22, Postgres 16, Redis 7):**
```bash
npm ci
cp .env.example .env            # EVAL_ENABLED=true turns on the test hooks
npm run build && SERVICE=all EVAL_ENABLED=true node dist/main.js   # every service in one process
# or one process per service: SERVICE=gateway node dist/main.js, SERVICE=inventory …, etc.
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
| **M1** services & contracts | `src/services/*`, `contracts/` | 7 services (+ broker), schema-per-service, OpenAPI 3.1, JSON Schema per event (contract-tested), user JWT at the edge + audience-scoped internal JWTs between services |
| **M2** inventory, zero oversell | `src/services/inventory/repo.ts` | single-statement conditional decrement + reservation + outbox; `CHECK (available>=0)` and `available+reserved+sold=total`; reserve → hold → confirm/release; TTL sweeper with `SKIP LOCKED`; tests hammer one SKU with 3,000 concurrent reserves |
| **M3** checkout saga | `src/services/checkout/saga.ts` | orchestrated saga, mock PSP with delayed/signed/dropped/duplicated/declined webhooks, compensation (release, refund), deadline recovery, idempotency at every hop |
| **M4** event-driven sync | `src/lib/events.ts`, `src/services/catalog` | transactional outbox (no dual writes), relay leader, 16 ordered partitions, idempotent version-guarded consumers, read model < 1 s, replay (rewind / atomic rebuild) |
| **M5** spike protection | `src/services/gateway` | one-round-trip Lua edge admission (sold-out fast path, per-user token bucket, FIFO waiting room), in-flight cap, circuit breakers, per-SKU bulkhead, event-invalidated L1/L2 cache + stale-if-error; catalog never calls inventory |
| **M6** load test | `loadtest/flash-sale.js` | k6: browse + flash scenarios, reserve → checkout → double-tap retry; reports req/s, p95, error rate and audited **oversell count** (threshold `==0`) |
| **M7** observability & AI ops | `src/lib/logger.ts`, `src/lib/metrics.ts`, `src/services/ops-copilot` | correlation ids across HTTP, events and the PSP round-trip; RED + business metrics; Grafana + built-in dashboard; AI copilot (rules engine + Claude tool use) and an MCP server |
| **G1** chaos | `npm run chaos` | SIGKILL a consumer mid-flow → lease takeover + `XAUTOCLAIM` → 0 events lost |
| **G2** DLQ + replay | `npm run dlq -- list|replay <group>` | poison events → `dlq:<group>` after 5 attempts |
| **Bonus** | | nearest-store fulfilment (`POST /api/cart/reserve-nearest`), restock suggestions from sales velocity (`GET /api/stores/:id/restock-suggestions`), Helm chart + Kubernetes manifests |

## Tests
```bash
npm test          # 25 tests: concurrency/oversell, state-machine races, projector idempotency/ordering,
                  # e2e saga (happy, decline, outage→timeout, late success→refund), idempotency, webhook security,
                  # event contracts, rate limiting/bulkhead, copilot time parsing
npm run chaos     # G1
npm run load      # k6 (needs k6) — see loadtest/flash-sale.js header for knobs
npm run incident  # AI-ops demo: injects a fault, then asks the copilot what happened
```

## Configuration
See `.env.example`. Notable: `EVAL_ENABLED` (test hooks), `PAYMENT_WEBHOOK_SECRET` (default `whsec_aiopen_r2_test`),
`RESERVATION_TTL_SEC`, `PAYMENT_TIMEOUT_SEC`, `FLASH_ADMIT_PER_SEC`, `USER_RATE_PER_SEC`, `PER_SKU_CONCURRENCY`,
`ANTHROPIC_API_KEY` (optional: Claude-written copilot answers), `OPS_TIMEZONE` (default Asia/Kolkata).
