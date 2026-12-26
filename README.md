<div align="center">

# 💥 Dhamaka

### Zero-oversell flash-sale engine for Blinkut's festival spike

*Every unit sold exactly once. Load shed, never dropped on the floor.*

**A project by [Soumyadeep Saha](https://github.com/soumyadeepSaha)**

![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis_Streams-7-DC382D?logo=redis&logoColor=white)
![sqlc](https://img.shields.io/badge/sqlc-pgx%2Fv5-6E4AFF)
![goose](https://img.shields.io/badge/migrations-goose-555)
![oversell](https://img.shields.io/badge/oversell-0-brightgreen)
![load](https://img.shields.io/badge/k6-3%2C500_req%2Fs_·_0_errors-brightgreen)
![chaos](https://img.shields.io/badge/chaos_test-0_events_lost-brightgreen)

</div>

8 PM, festival night: 50,000 units of 20 hot products across 500 dark stores. Dhamaka rebuilds the core so it
**never oversells**, **sheds load instead of falling over**, and keeps **app stock within ~1 s of the shelf**.
(The binary is called `blinkut`, matching the brief.)

| Result (on a GitHub machine, repeated on every change) | |
|---|---|
| The brief's 3,000 requests a second on one product | **3,270 to 3,521 req/s** at the peak with browsing, p95 **94 to 355 ms** over 5 runs, **0 errors** |
| Units sold and stock | **2,000 of 2,000**, oversold **0**, counted in the database |
| Orders for one product | about 100 to 200 a second depending on the machine, none lost or refunded |
| An event consumer killed in the middle | **0 events lost** |
| An inventory pod killed on a Kubernetes cluster in the middle of a sale | **0 oversold**, replaced by a new pod, 0.009% of requests failed |
| An inventory server killed in the middle of a sale | **0 oversold**, 0.025% of requests failed |
| Every push | tests with the race detector, 23 judge checks, a spike, a crash and an AI ops drill |

> **All 23 diagrams on one page** (components, deployment, classes, tables, sequences, flowcharts, states):
> [docs/DIAGRAMS.md](docs/DIAGRAMS.md)

![The front page after a sale: 500 people wanted 50 boxes, exactly 50 got one](docs/images/front-page.png)

*The front page: anybody can run a sale, try to cheat it and follow one order, with buttons. Breaking payments needs the demo key.*

**Live site:** <https://blinkut-flash-sale-5c3a.onrender.com> (the free server
sleeps when nobody visits. The first visit then takes about a minute to wake it, and may show "502 Bad Gateway" until then:
wait a little and reload). Also there: [dashboard](https://blinkut-flash-sale-5c3a.onrender.com/dashboard) and
[API docs](https://blinkut-flash-sale-5c3a.onrender.com/docs). It runs on a tenth of a CPU, so the speeds above come from
GitHub's machines, not from this site.

## Contents
[Architecture](#architecture) · [Life of an order](#life-of-an-order) · [Zero oversell](#zero-oversell-one-statement) ·
[Reservation states](#reservation-states) · [Saga](#checkout-saga-and-compensation) · [Events](#events-outbox--streams--read-model) ·
[Spike protection](#spike-protection) · [AI ops copilot](#observability-and-ai-ops-copilot) · [Tech stack](#tech-stack) ·
[Setup](#setup) · [Test logins](#test-logins) · [Check a deployment](#check-a-deployment) · [Feature status](#feature-status) · [AI usage log](#ai-usage-log) · [Bugs found](#bugs-found-by-testing)

## Architecture

![Architecture](docs/images/architecture.png)

```mermaid
flowchart TB
  C[Buyers, k6, judges] -->|user JWT| GW[gateway :8080<br/>the only public door]
  GW -->|internal JWT| INV[inventory :8082<br/>stock truth]
  GW -->|internal JWT| CO[checkout :8083<br/>orders and saga]
  GW -->|internal JWT| CAT[catalog :8081<br/>read model]
  GW -->|dashboard, ask, trace| OPS[ops-copilot :8085]
  CO -->|hold, confirm, release| INV
  CO -->|pay, query, cancel, refund| PSP[payment-mock :8084]
  PSP -->|signed webhook| GW
  INV -.->|outbox relay| RS{{Redis Streams<br/>16 partitions per topic}}
  CO -.->|outbox relay| RS
  RS -.->|inventory events| CAT
  RS -.->|order events| NOT[notification :8086]
```

Seven services plus the broker, each with its own Postgres schema. Postgres decides every sale; Redis carries
events, limits and cache. The full reasoning (consistency model, hardest race, broker choice, what breaks first at 10x)
is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Life of an order

![Order sequence](docs/images/order-sequence.png)

```mermaid
sequenceDiagram
  autonumber
  participant U as Buyer
  participant G as gateway
  participant I as inventory
  participant K as checkout
  participant P as payment
  participant N as notification
  U->>G: POST /api/cart/reserve
  Note over G: in-flight cap, JWT, one Lua script
  G->>I: reserve
  Note over I: one SQL statement: stock, reservation, outbox
  I-->>U: 200 reservation_id, expires_at
  U->>G: POST /api/checkout + Idempotency-Key
  G->>K: checkout
  Note over K: claim (user, key)
  K->>I: hold: ACTIVE to HELD
  Note over K: insert order + outbox event
  K-->>U: 200 PENDING_PAYMENT
  K-)P: create payment, key order-id
  P->>G: webhook payment.succeeded, X-Signature
  G->>K: raw body + signature
  Note over K: verify HMAC, dedupe event id, lock order
  K->>I: confirm: reserved to sold
  Note over K: CONFIRMED + outbox event, commit
  K-)N: checkout.order.confirmed
  U->>G: GET /api/orders/id
  G-->>U: CONFIRMED
```

## Zero oversell: one statement

```mermaid
flowchart TD
    R[reserve qty for store:product] --> S["UPDATE stock SET available = available - qty<br/>WHERE available >= qty"]
    S -->|1 row updated| OK[INSERT reservation ACTIVE<br/>+ INSERT outbox event<br/>same statement, same commit]
    S -->|0 rows| SO[409 sold out]
    OK --> DB[(CHECK available >= 0<br/>CHECK available + reserved + sold = total)]
```

The decrement, the reservation and the outbox row are one CTE, so there is no read-then-write gap to race in.
Under READ COMMITTED, concurrent updates on the same row queue on its lock and re-check `available >= qty`
against the latest version. Two database CHECK constraints make an oversell impossible even if code were wrong.
Tested with 3,000 concurrent reserves against 250 units: exactly 250 succeed.

## Reservation states

![Reservation state machine](docs/images/reservation-states.png)

```mermaid
stateDiagram-v2
  [*] --> ACTIVE: reserve (120 s)
  ACTIVE --> HELD: checkout holds it (105 s)
  ACTIVE --> EXPIRED: time runs out
  HELD --> CONFIRMED: payment succeeded
  HELD --> RELEASED: payment failed or timed out
  HELD --> EXPIRED: safety net if the saga died
  CONFIRMED --> [*]
  RELEASED --> [*]
  EXPIRED --> [*]
```

Every arrow is a single SQL statement that moves the reservation, the stock counters and the outbox together.
A unit ends sold or back on the shelf, never both.

## Checkout saga and compensation

```mermaid
flowchart TD
  W[webhook arrives] --> S{signature valid and<br/>less than 5 min old?}
  S -->|no| E[400 invalid_signature]
  S -->|yes| FM[read it: our own format,<br/>Razorpay, Stripe or a bare status]
  FM --> D{event id seen before?}
  D -->|yes| DU[200 duplicate]
  D -->|no| L[lock the order row]
  L --> T{type}
  T -->|failed| P1{still<br/>PENDING_PAYMENT?}
  P1 -->|yes| RL[release stock<br/>order FAILED]
  P1 -->|no| IG[200, no change]
  T -->|succeeded| P2{order status}
  P2 -->|CONFIRMED or REFUNDED| IG
  P2 -->|FAILED or EXPIRED| RF[refund<br/>order REFUNDED]
  P2 -->|PENDING_PAYMENT| A{amount matches?}
  A -->|no| RF
  A -->|yes| C{inventory confirms?}
  C -->|yes| OK[order CONFIRMED]
  C -->|no, stock lost| RF
  C -->|unreachable| RB[roll back, 503<br/>provider sends it again]
```

If no webhook comes, the recovery worker settles the order. It rechecks with the provider after 8 s, so a lost
webhook costs seconds, and gives up at the 45 s deadline:

```mermaid
flowchart TD
  T[every 2 s] --> A[1. orders older than 3 s with no payment<br/>create the payment, same key]
  A --> B{2. next order past its<br/>45 s deadline?}
  B -->|none left| R[3. orders older than 8 s with a payment<br/>but no webhook: ask the provider]
  B -->|yes, SKIP LOCKED| Q{provider says}
  Q -->|succeeded| S[confirm]
  Q -->|failed or cancelled| F[release, FAILED]
  Q -->|unknown payment| X[release, EXPIRED]
  Q -->|refunded| RF[finish the refund]
  Q -->|pending| C[cancel, release, EXPIRED]
  Q -->|no usable answer| N[log it, step over this order]
  Q -->|provider down| Z[stop, try next pass]
  S & F & X & RF & C & N --> B
  R --> T
```

## Events: outbox → streams → read model

![Event pipeline](docs/images/event-pipeline.png)

```mermaid
flowchart LR
    T[(business row + outbox row<br/>one transaction)] --> RL[outbox relay<br/>leader via Redis lease]
    RL -->|XADD, key = store:product| ST{{16 stream partitions}}
    ST --> CG[consumer group<br/>partition leases · XAUTOCLAIM]
    CG -->|apply once<br/>dedupe event_id + version guard| RM[(catalog read model)]
    RM --> CA[cache + sold-out flag invalidated]
    CG -->|5 failed tries| DLQ[(dlq:group)]
    DLQ -->|blinkut dlq replay| ST
    T -. blinkut replay rebuild .-> RM
```

At-least-once delivery plus idempotent consumers gives effectively-once application. Same product → same
partition → in order. A dead consumer's pending events are reclaimed by the next lease holder. Redis deletes an event only
after every group has confirmed it; the outbox keeps the full history.

## Spike protection

![Spike protection](docs/images/spike-protection.png)

```mermaid
flowchart TD
  Q[POST /api/cart/reserve] --> F1{more than 2,000<br/>in flight?}
  F1 -->|yes| X1[429 overloaded]
  F1 -->|no| J{valid JWT?}
  J -->|no| XJ[401]
  J -->|yes| F2{sold-out flag set?}
  F2 -->|yes| X2[409 sold_out<br/>database untouched]
  F2 -->|no| F3{user over 10/s?}
  F3 -->|yes| X3[429 rate_limited]
  F3 -->|no| F4{their turn in the<br/>waiting room?}
  F4 -->|no| X4[429 waiting_room<br/>position + Retry-After]
  F4 -->|yes| F5{inventory breaker open?}
  F5 -->|yes| X5[429 shedding_load]
  F5 -->|no| F6{room in the line for this<br/>product, and in total?}
  F6 -->|no| X6[429 backpressure]
  F6 -->|yes| SQL{one SQL statement:<br/>available >= qty?}
  SQL -->|yes| OK[200 reservation_id]
  SQL -->|no| NO[409 sold_out]
```

Checks 2–4 run as one Redis Lua script (one round-trip). Reads never touch inventory: the catalog serves from an
L1/L2 cache invalidated by events, with stale-if-error. Settlement (webhooks, confirms) has its own DB pool and HTTP
lanes, so a browse storm cannot starve payments. New checkouts also wait in a short line of their own, so paid orders
always finish first ([diagram 23](docs/DIAGRAMS.md#23-flowchart-paid-orders-first)).

## Observability and AI ops copilot

```mermaid
sequenceDiagram
  participant E as Engineer or judge
  participant G as gateway
  participant O as ops-copilot
  participant L as Redis ops:logs
  participant M as ops.metric_points
  participant C as AI model, any provider (optional)
  E->>G: POST /api/ops/ask
  G->>O: question
  Note over O: read the time, pick the window and the 10 min before
  O->>L: warnings, errors and change events
  O->>M: rates and p95, window against baseline
  Note over O: group errors, match known causes, rank them
  opt an AI model is set up
    O->>C: evidence + the same tools
    C-->>O: clearer wording, more evidence
  end
  O-->>E: cause, evidence, what changed, next steps
```

Ask it *"why did checkout errors spike at 20:03?"* and it compares windows, finds the new error signature and the
change that preceded it, and answers with evidence. Times are Indian time. If nothing went wrong at 20:03, it says so and
names the nearest failures instead.

**What "AI" means here.** By default there is no AI model: the copilot is a rules engine that calculates. It compares numbers,
groups log lines and matches them against failures it knows. So it is free, instant, repeatable and cannot make things up,
but a kind of failure it has no rule for gets a plainer answer. The live site runs this way, and every answer says how it was
made.

### Plug in any AI model
Set three values and restart. The rules still run first; the model gets their evidence and the same tools (metrics, errors,
one request's logs, queues), may look further, and words the answer. If it fails, is slow or the day's allowance is used up,
the rules answer stands.

| Provider | `AI_BASE_URL` | `AI_API_FORMAT` |
|---|---|---|
| OpenAI | `https://api.openai.com/v1` | `openai` (default) |
| Google Gemini | `https://generativelanguage.googleapis.com/v1beta/openai` | `openai` |
| Groq | `https://api.groq.com/openai/v1` | `openai` |
| Ollama, on your own machine, no key | `http://localhost:11434/v1` | `openai` |
| Anthropic | `https://api.anthropic.com/v1` | `anthropic` |
| any other with chat completions and tool calls | its base URL | `openai` |

`AI_MODEL` is the model's name at that provider and `AI_API_KEY` its key. `AI_DAILY_LIMIT` (200) caps the questions a day that
reach the model, because the page is public. Another API format is one Go method: `Provider` in
[`internal/ops/ai.go`](internal/ops/ai.go). Tests run both formats against stand-in providers; no real provider account has
been used with it yet. The same tools are also an MCP server (`blinkut mcp`), so any MCP client can use them with its own model.

| More detail | |
|---|---|
| Every diagram | [docs/DIAGRAMS.md](docs/DIAGRAMS.md) |
| Architecture, consistency model, hardest race, broker choice, 10x analysis | [ARCHITECTURE.md](ARCHITECTURE.md) |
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
| AI ops | rules engine; optional AI model of any provider (tool use); MCP server over stdio |
| Tests | `go test -race` (unit, integration on real Postgres/Redis, event contract tests, in-process e2e), k6 load test, chaos test, deployment rehearsal |
| Deploy | distroless Docker image, docker-compose, Helm chart, Render blueprint, GitHub Actions |

Why sqlc over an ORM: the zero-oversell guarantee lives in one hand-written SQL statement
(conditional decrement + reservation + outbox in a single CTE). sqlc keeps that SQL exactly as written and still
gives compile-time-checked Go types; CI fails if the generated code drifts from the SQL (`sqlc diff`).

## Layout

```
cmd/blinkut/            single binary: serve | migrate | verify | mcp | dlq | replay | chaos | incident
db/migrations/          goose migrations (embedded)          db/queries/   sqlc queries per service
internal/platform/      config, logx, metrics, httpx (server+client), auth, events (outbox relay, consumer, DLQ), store
internal/inventory/     stock truth, reservations, sweeper    internal/checkout/   orders + payment saga
internal/catalog/       CQRS read model + caches              internal/gateway/    edge: auth, limits, waiting room
internal/payment/       mock PSP                              internal/notification/  order notifications
internal/ops/           AI ops copilot, MCP, dashboard        internal/e2e/        end-to-end tests
contracts/  deploy/  loadtest/  scripts/  docs/
```

## Setup

**1. Docker, everything at once** (every service in its own container, two copies of inventory and catalog):
```bash
git clone https://github.com/soumyadeepSaha/xyz && cd xyz
docker compose up --build
# Front page http://localhost:8080   API docs http://localhost:8080/docs
# Live dashboard http://localhost:8080/dashboard   Grafana http://localhost:3000
```

**2. Without Docker** (Go 1.26, Postgres 16, Redis 7):
```bash
make run          # creates the tables and starts every service in one process, test hooks on
make test         # all tests, with their own database (blinkut_test) and Redis DB 1
make generate     # after changing db/queries or db/migrations
```
To run one process per service: `SERVICE=gateway ./bin/blinkut`, then the same for inventory, checkout, catalog, payment-mock,
notification and ops-copilot.

**3. On the internet:** one command in [Google Cloud Shell](https://shell.cloud.google.com), in a project with billing or the free
trial switched on. It creates one server in Mumbai with HTTPS, starts everything and runs the 23 checks:
```bash
git clone https://github.com/soumyadeepSaha/xyz && bash xyz/deploy/gcp/up.sh
bash xyz/deploy/gcp/loadtest.sh    # 3,000 requests a second from a second machine
bash xyz/deploy/gcp/down.sh        # removes everything; the server costs money while it exists
```
Another way: `render.yaml` (one container on Render, free plans). The live site runs on this.

**4. Kubernetes:** `scripts/kind.sh` starts a cluster on your computer, installs everything with the Helm chart in `deploy/helm`, runs the
23 checks and kills an inventory pod in the middle of a sale. It needs Docker, Go, kind, kubectl, helm and k6. For another cluster, build the
image, put it in a registry the cluster can read, and set `image.repository` in `values.yaml`.

**Settings:** every one has a default that works locally. [`.env.example`](.env.example) lists them with an explanation. There
are no real secrets in this repo: `whsec_aiopen_r2_test` is the test secret from the hackathon brief, and `deploy/gcp`
creates its own random keys on the server. The AI settings are empty: the copilot works
without a model, and `/api/ops/ask` is open to everyone, so use a free or capped key if you [plug one in](#plug-in-any-ai-model).

## Test logins

There are no passwords. A buyer is an id with a signed token, and the test hooks hand them out (`EVAL_ENABLED=true`):

| You want | Call | You get |
|---|---|---|
| Stock and many buyers, as in the brief | `POST /api/eval/setup` with `store_id, product_id, stock, users` | `{"users":[{"id","token"},…]}` |
| One buyer | `POST /api/auth/token` with `{"user_id":"asha"}` | `{"user_id","token"}` |
| To click instead | open the front page | it creates 500 buyers itself |

Send the token as `Authorization: Bearer <token>`. `users` may be a number or a list of ids. Breaking payments for a demo needs
the site's own key (`DEMO_TOKEN`), so that visitors cannot do it.

## Check a deployment
```bash
curl https://<your-url>/ready         # "ready" once every service answers; /health only says the gateway runs
blinkut verify https://<your-url>    # 23 checks: 300 buyers for 50 units, double tap, decline, forged and lost webhooks, bonuses…
make rehearsal                       # before deploying: one process, 100 DB connections, public port only
BASE_URL=https://<your-url> DEMO_TOKEN=<token> blinkut incident payment   # break payments for 45 s, then ask the AI why
```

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
Payments succeed unless you ask otherwise. To see a failure, add `-H 'X-Simulate-Payment: decline'` (order `FAILED`, unit back on sale) or
`-H 'X-Simulate-Payment: lost_webhook'` (still `CONFIRMED`, about 10 s later) to the checkout call. Each affects that order alone.
```bash
curl -s -XPOST $B/api/ops/ask -H 'content-type: application/json' -d '{"question":"why did checkout errors spike in the last 10 minutes?"}'
```

## Feature status

| Feature | Status | Checked by |
|---|---|---|
| **M1** separate services and contracts | done | contract tests, 7 processes in CI |
| **M2** inventory with zero oversell | done | 3,000 buyers at once for 250 units, load tests |
| **M3** checkout saga with signed webhooks | done | end-to-end tests for every outcome |
| **M4** events, outbox, replay | done | rebuild and duplicate tests |
| **M5** spike protection | done | overload tests: 429 instead of errors |
| **M6** load test | done on the live site (240 req/s, slow but 0 oversold) and at 3,000 req/s on GitHub's machines | [RESULTS.md](loadtest/results/RESULTS.md) |
| **M7** logs, metrics, AI ops assistant | done | CI breaks payments and checks the answer |
| **G1** chaos test · **G2** dead-letter queue and replay | done | kills a consumer, kills an inventory copy |
| **Bonus** nearest store, restock suggestions, Kubernetes | done; the first two work on the live site, Kubernetes runs on a test cluster in CI | `blinkut verify`, CI `kubernetes` job |
| Public site | live on a free Render server | sale, cheats and order trace run in a browser on 23 Dec |

Not built: real payments, real SMS or email (notifications are only saved), user sign-up, and an admin page for stock.

### Where each requirement lives

| Req | Where | How |
|---|---|---|
| **M1** services & contracts | `internal/*`, `contracts/` | 7 services (+ broker), schema-per-service with per-service sqlc packages, OpenAPI 3.1, JSON Schema per event (contract-tested), user JWT at the edge + audience-scoped internal JWTs |
| **M2** inventory, zero oversell | `db/queries/inventory.sql`, `internal/inventory` | single-statement conditional decrement + reservation + outbox; `CHECK (available>=0)` and `available+reserved+sold=total`; reserve → hold → confirm/release; TTL sweeper with `SKIP LOCKED`; tests fire 3,000 concurrent reserves at one SKU; a crashed copy costs nobody a unit |
| **M3** checkout saga | `internal/checkout/saga.go` | orchestrated saga, mock PSP with delayed/signed/dropped/duplicated/declined webhooks, compensation (release, refund), deadline recovery, idempotency at every hop |
| **M4** event-driven sync | `internal/platform/events`, `internal/catalog` | transactional outbox (no dual writes), relay leader, 16 ordered partitions, idempotent version-guarded consumers, read model < 1 s, replay (rewind / atomic rebuild) |
| **M5** spike protection | `internal/gateway` | one-round-trip Lua edge admission (sold-out fast path, per-user token bucket, FIFO waiting room), in-flight cap, circuit breakers, bulkheads, paid orders first, event-invalidated L1/L2 cache + stale-if-error; catalog never calls inventory |
| **M6** load test | `loadtest/flash-sale.js` | k6: browse + flash scenarios, reserve → checkout → double-tap retry; reports req/s, p95, error rate and audited **oversell count** (threshold `==0`); same run reproducible in CI |
| **M7** observability & AI ops | `internal/platform/logx`, `internal/platform/metrics`, `internal/ops` | correlation ids across HTTP, events and the PSP round-trip; RED + business metrics; Grafana + built-in dashboard; AI copilot (rules engine, plus any AI model if one is plugged in) and an MCP server |
| **G1** chaos | `blinkut chaos` | SIGKILL a consumer mid-flow → lease takeover + `XAUTOCLAIM` → 0 events lost (runs in CI) |
| **G2** DLQ + replay | `blinkut dlq list\|replay <group>` | poison events → `dlq:<group>` after 5 attempts |
| **Bonus** | | nearest-store fulfilment (`POST /api/cart/reserve-nearest`), restock suggestions from sales velocity (`GET /api/stores/:id/restock-suggestions`), Helm chart + Kubernetes manifests |

## Operator commands
```bash
blinkut chaos                     # G1 chaos test
blinkut dlq depth | list <group> | replay <group> [ids...]
blinkut replay rebuild | rewind   # rebuild the read model from the event log / rewind the consumer group
blinkut incident [inventory|payment]   # inject a fault, then ask the copilot what happened
blinkut verify [url]              # the judges' steps against a running stack
blinkut mcp                       # AI ops copilot as an MCP server (stdio)
k6 run -e BASE_URL=… loadtest/flash-sale.js
```

## AI usage log

Used **Claude** (Anthropic) as a coding agent for the code, tests and docs.

**What I did**

| Area | My part |
|---|---|
| Direction | took on the problem, asked for a plan before any code and for the work to be committed step by step |
| Language | moved the project from TypeScript to Go |
| Data access | asked for goose migrations and an ORM-style layer, then chose sqlc with pgx |
| Rewrite | had the first version replaced completely, so that two versions would not live side by side |
| How judges use it | asked how people without a terminal would try the project; the front page came out of that |
| AI assistant | asked how anyone could use it for free, so it works without a paid key; then had it opened to any AI provider instead of one, with the docs saying plainly what is rules and what is AI |
| Quality | asked for reviews before deploying, more than once, and approved the fixes: Redis filling up, paid orders refunded under overload, webhook formats, random declines, the load test's size, Indian time in the AI's answers |
| Submission | set the checklist for this README and the architecture notes, and the plain style of the commit messages |
| Documentation | asked for the project name, the diagrams, flowcharts and sequence diagrams, and a study guide; edited this README |
| Hosting | decided on free hosting only, provided the Render account, and set up commit signing on GitHub |
| Load test claim | asked whether judges can really check 3,000 requests a second; the steps to repeat it were corrected because of that |

## Bugs found by testing

Every push runs the tests with the race detector, a deployment rehearsal, a crash test and an AI ops drill. They and the load
tests caught these:

| Date | What was wrong | What changed |
|---|---|---|
| 22 Dec | the practice provider never really sent its duplicate webhooks, so that case was untested | duplicates are sent, and an end-to-end test covers them |
| 22 Dec | one process wanted 145 database connections on a server that allows 100 | pools fit themselves to the server |
| 23 Dec | Redis was full after about 68,000 orders and payments stopped | confirmed events are deleted after a minute |
| 23 Dec | under overload, 1,979 paid orders were refunded | paid orders are finished first |
| 23 Dec | the assistant counted the provider's recovery as a failure | recoveries and unrelated errors no longer count |
| 23 Dec | seeding a product again made old sales look like oversold units | each seeding starts a new round |
| 23 Dec | following one order read the whole log and could time out | followed orders have their own small log |
| 23 Dec | right after a deployment the site called itself healthy while checkout was still starting | `/ready` waits for every service, and all scripts wait for it |

## Configuration
See `.env.example`. Notable: `EVAL_ENABLED` (test hooks), `PAYMENT_WEBHOOK_SECRET` (default `whsec_aiopen_r2_test`),
`RESERVATION_TTL_SEC`, `PAYMENT_TIMEOUT_SEC`, `FLASH_ADMIT_PER_SEC`, `USER_RATE_PER_SEC`, `PER_SKU_CONCURRENCY`, `CHECKOUT_CONCURRENCY`, `STREAM_KEEP_SEC`,
`PAYMENT_RECHECK_MS`, `DB_MAX_CONNS` (0 = fit to the server), `REDIS_POOL`, `CLIENT_IP_HEADER`, `DEMO_TOKEN`,
`AI_BASE_URL`, `AI_MODEL`, `AI_API_KEY`, `AI_API_FORMAT`, `AI_DAILY_LIMIT` (optional), `OPS_TIMEZONE` (default Asia/Kolkata).
