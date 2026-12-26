# Diagrams: how Dhamaka works, one picture at a time

GitHub draws every diagram on this page. Names match the code, so you can search for any of them.

**Structure:** [1 components](#1-components) · [2 deployments](#2-three-ways-to-deploy-it) · [3 classes: buying](#3-classes-the-buying-path) · [4 classes: events](#4-classes-events-and-operations) · [5 tables](#5-tables)
**Sequences:** [6 successful order](#6-sequence-a-successful-order) · [7 last unit](#7-sequence-two-buyers-one-unit) · [8 declined](#8-sequence-a-declined-payment) · [9 lost webhook](#9-sequence-the-webhook-is-lost) · [10 late money](#10-sequence-money-arrives-after-the-deadline) · [11 double tap](#11-sequence-the-buyer-taps-pay-twice) · [12 consumer dies](#12-sequence-a-consumer-dies-mid-batch) · [13 AI answer](#13-sequence-why-did-checkout-errors-spike)
**Flowcharts:** [14 admission](#14-flowchart-getting-past-the-gateway) · [15 webhook](#15-flowchart-settling-a-webhook) · [16 recovery](#16-flowchart-the-recovery-worker) · [17 breaker](#17-flowchart-when-the-circuit-breaker-counts-a-failure) · [18 connections](#18-flowchart-sharing-100-database-connections)
**States:** [19 reservation](#19-states-a-reservation) · [20 order](#20-states-an-order)
**Found by stress tests:** [21 a server copy dies](#21-sequence-a-server-copy-dies-in-the-middle-of-a-sale) · [22 what Redis may forget](#22-flowchart-what-redis-may-forget) · [23 paid orders first](#23-flowchart-paid-orders-first)

## 1. Components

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

## 2. Three ways to deploy it

```mermaid
flowchart TB
  subgraph L[Live site: one Google Cloud server in Mumbai, deploy/gcp/up.sh]
    direction LR
    U0[Internet] -->|HTTPS, ports 80 and 443 only| CY[Caddy]
    CY --> G0[gateway]
    G0 --> S0[inventory x2, catalog x2, checkout<br/>payment-mock, notification, ops-copilot]
    S0 --> D0[(Postgres)]
    S0 --> R0[(Redis)]
  end
  subgraph A[Small: one container, SERVICE=all, render.yaml]
    direction LR
    U1[Internet] -->|HTTPS, one public port| P1[blinkut process<br/>all 7 services]
    P1 -->|at most 70 connections| D1[(Postgres<br/>limit 100)]
    P1 -->|at most 200 connections| R1[(Redis<br/>limit 250)]
  end
  subgraph B[Large: Kubernetes, deploy/helm]
    direction LR
    U2[Internet] --> G2[gateway pods<br/>autoscaled]
    G2 --> S2[inventory, checkout, catalog pods<br/>autoscaled]
    G2 --> O2[ops-copilot pod]
    S2 --> D2[(Postgres)]
    S2 --> R2[(Redis)]
    N2[notification pods] --> R2
  end
  L ~~~ A
  A ~~~ B
```

## 3. Classes: the buying path

```mermaid
classDiagram
  class GatewayService {
    -inflight atomic counter
    +reserve()
    +checkout()
    +webhook()
    +dashboard()
    -clientIP() string
  }
  class Limiter {
    +Edge(sku, user, flash) Decision
    +Take(key, rate, burst)
    +Peek(sku, user)
  }
  class HttpClient {
    +Call(target, method, path, body, opts) Result
    +Breaker(targetAndLane) Breaker
  }
  class Breaker {
    -threshold 20 in 5s
    -cool 3s
    +Open() bool
    +Success()
    +Failure() bool
  }
  class InventoryService {
    -soldOut cache 150ms
    +reserve()
    +hold()
    +confirm()
    +release()
  }
  class Keyed {
    <<bulkhead>>
    +Do(sku, fn) error
    +Queued() int
  }
  class Repo {
    +Reserve(ReserveInput) ReserveResult
    +Hold(id, orderID) Transition
    +Confirm(id, orderID) Transition
    +Release(id, orderID, reason) Transition
    +SweepExpired(batch) int
    +Audit(store, product) Audit
  }
  class CheckoutService {
    +checkout()
    +getOrder()
    +webhook()
  }
  class Saga {
    -pool API connections
    -settle settlement connections
    +Start(user, reservation) Order
    +InitiatePayment(order)
    +OnWebhook(event) Outcome
    +RecoverOnce() int
    -recheckPayments() int
    -settleSuccess()
    -settleFailure()
    -refund()
  }
  class PayClient {
    +do(method, path, body, idemKey)
  }
  GatewayService --> Limiter
  GatewayService --> HttpClient
  HttpClient *-- Breaker : one per target and lane
  InventoryService --> Keyed
  InventoryService --> Repo
  CheckoutService *-- Saga
  Saga --> HttpClient : inventory
  Saga --> PayClient : payment provider
  PayClient --> Breaker
  GatewayService ..> InventoryService : HTTP
  GatewayService ..> CheckoutService : HTTP
```

## 4. Classes: events and operations

```mermaid
classDiagram
  class Envelope {
    +event_id uuid
    +type string
    +partition_key string
    +sequence int64
    +occurred_at time
    +correlation_id string
    +payload json
  }
  class Relay {
    +Run()
    +DrainOnce() int
  }
  class Consumer {
    +Group string
    +LeaseTTL 5s
    +MaxDeliveries 5
    +Handler(Envelope) error
    +Run()
  }
  class CatalogService {
    -L1 cache 250ms
    -flights single-flight
  }
  class NotificationWorker {
    +Run()
  }
  class OpsService {
    +Ask(question) Diagnosis
  }
  class Scraper {
    +ScrapeOnce() int
  }
  class Toolbox {
    +Run(tool, input)
  }
  class AI {
    <<optional>>
    +Answer(question, rules)
  }
  class Provider {
    <<interface>>
    +Chat(system, turns, tools) Reply
  }
  class openAIFormat
  class anthropicFormat
  class Diagnosis {
    +headline
    +findings
    +top_error_signatures
    +changes
    +mode rules or ai
  }
  Relay ..> Envelope : publishes
  Consumer ..> Envelope : reads
  CatalogService *-- Consumer : group catalog
  NotificationWorker *-- Consumer : group notification
  OpsService *-- Scraper
  OpsService *-- Toolbox
  OpsService *-- AI
  AI --> Toolbox : same tools
  AI --> Provider : if one is set up
  Provider <|.. openAIFormat
  Provider <|.. anthropicFormat
  OpsService ..> Diagnosis : returns
```

## 5. Tables

Each service owns one schema. Lines between schemas are ids carried in calls and events, not foreign keys.

```mermaid
erDiagram
  STOCK ||--o{ RESERVATIONS : "store_id, product_id"
  RESERVATIONS ||--o| ORDERS : "reservation_id UNIQUE"
  ORDERS ||--o{ SAGA_STEPS : "order_id"
  ORDERS ||--o{ WEBHOOK_EVENTS : "order_id"
  STOCK ||--o{ INVENTORY_OUTBOX : "same statement"
  ORDERS ||--o{ CHECKOUT_OUTBOX : "same transaction"
  INVENTORY_OUTBOX ||--o{ PRODUCT_VIEW : "events"
  CHECKOUT_OUTBOX ||--o{ NOTIFICATIONS : "events"
  STOCK {
    text store_id PK
    text product_id PK
    int total "= available + reserved + sold"
    int available "CHECK never below 0"
    int reserved
    int sold
    bigint version
    int round "goes up at every seeding"
  }
  RESERVATIONS {
    uuid id PK
    text user_id "UNIQUE with idempotency_key"
    int qty
    text status
    uuid order_id
    int round "of the stock it came from"
    timestamptz expires_at
  }
  ORDERS {
    uuid id PK
    uuid reservation_id UK
    text status
    text payment_id
    timestamptz payment_deadline
    int version
  }
  WEBHOOK_EVENTS {
    text event_id PK
    uuid order_id
    text type
  }
  SAGA_STEPS {
    bigserial id PK
    uuid order_id
    text step
    text outcome
  }
  INVENTORY_OUTBOX {
    bigserial id PK
    uuid event_id UK
    text partition_key
    jsonb envelope
    timestamptz published_at
  }
  CHECKOUT_OUTBOX {
    bigserial id PK
    uuid event_id UK
    jsonb envelope
    timestamptz published_at
  }
  PRODUCT_VIEW {
    text store_id PK
    text product_id PK
    int available
    bigint version "only moves forward"
  }
  NOTIFICATIONS {
    bigserial id PK
    uuid event_id UK
    text template
  }
```

Not drawn: `inventory.stores`, `checkout.idempotency_keys` (user_id, key), `catalog.products`, `catalog.sales_buckets`,
the two `processed_events` tables (consumer, event_id) and `ops.metric_points`.

## 6. Sequence: a successful order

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

## 7. Sequence: two buyers, one unit

```mermaid
sequenceDiagram
  participant A as Buyer A
  participant DB as Postgres stock row
  participant B as Buyer B
  Note over DB: available = 1
  A->>DB: UPDATE ... WHERE available >= 1
  activate DB
  Note over DB: row locked by A
  B->>DB: UPDATE ... WHERE available >= 1
  Note over B: waits for the lock
  DB-->>A: 1 row: reserved
  A->>DB: commit
  deactivate DB
  Note over DB: available = 0
  Note over DB: re-check B's WHERE on the new row
  DB-->>B: 0 rows
  Note over B: 409 sold_out
```

## 8. Sequence: a declined payment

```mermaid
sequenceDiagram
  participant P as payment
  participant K as checkout
  participant I as inventory
  participant S as next buyer
  P->>K: webhook payment.failed (card_declined)
  Note over K: verify, dedupe, lock order
  K->>I: release: HELD to RELEASED
  Note over I: reserved to available + outbox event
  Note over K: order FAILED, commit
  I-)S: event clears the sold-out flag
  S->>I: reserve the returned unit
```

Try it: send `X-Simulate-Payment: decline` with `POST /api/checkout`.

## 9. Sequence: the webhook is lost

```mermaid
sequenceDiagram
  participant K as checkout recovery worker
  participant P as payment
  participant I as inventory
  Note over P: payment captured, webhook never arrives
  loop every 2 s
    Note over K: orders older than 8 s, still PENDING_PAYMENT
    K->>P: GET /v1/payments/id
    P-->>K: succeeded
    Note over K: lock order, check it is still PENDING_PAYMENT
    K->>I: confirm
    Note over K: CONFIRMED (source: recheck)
  end
  Note over K,P: a late webhook changes nothing
```

Try it: send `X-Simulate-Payment: lost_webhook`. The order confirms in about 8 to 10 seconds, not 45.

## 10. Sequence: money arrives after the deadline

```mermaid
sequenceDiagram
  participant K as checkout
  participant P as payment
  participant I as inventory
  Note over K: 45 s pass with no payment
  K->>P: status?
  P-->>K: pending
  K->>P: cancel
  alt cancelled
    K->>I: release
    Note over K: order EXPIRED
    P->>K: a success webhook still turns up
    K->>P: refund, key refund-order
    Note over K: order REFUNDED
  else it succeeded just before the cancel
    P-->>K: 409 status succeeded
    K->>I: confirm
    Note over K: order CONFIRMED
  end
```

## 11. Sequence: the buyer taps Pay twice

```mermaid
sequenceDiagram
  participant T1 as Tap 1
  participant K as checkout
  participant DB as idempotency_keys
  participant T2 as Tap 2
  T1->>K: checkout, key k1
  K->>DB: INSERT (user, k1) ON CONFLICT DO NOTHING
  DB-->>K: 1 row: go ahead
  T2->>K: checkout, key k1
  K->>DB: INSERT (user, k1) ON CONFLICT DO NOTHING
  DB-->>K: 0 rows: already claimed
  Note over K: tap 1 creates the order, stores its answer
  K-->>T1: order 42
  K->>DB: tap 2 polls for the stored answer
  K-->>T2: order 42, Idempotent-Replayed: true
```

## 12. Sequence: a consumer dies mid-batch

```mermaid
sequenceDiagram
  participant S as stream partition
  participant A as consumer A
  participant R as Redis lease
  participant B as consumer B
  A->>R: own partition 7 (5 s lease)
  S->>A: events 101 to 110
  Note over A: applies 101 to 104, acks them
  Note over A: killed
  Note over S: 105 to 110 stay pending
  R-->>B: lease expired, B owns partition 7
  B->>S: XAUTOCLAIM pending events
  S->>B: 105 to 110
  Note over B: apply, skip any already in processed_events
  B->>S: ack, then read new events
```

## 13. Sequence: "why did checkout errors spike?"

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

## 14. Flowchart: getting past the gateway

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

## 15. Flowchart: settling a webhook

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

## 16. Flowchart: the recovery worker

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

## 17. Flowchart: when the circuit breaker counts a failure

```mermaid
flowchart TD
  C[call to another service] --> O{breaker for this<br/>target and lane open?}
  O -->|yes| FF[fail fast]
  O -->|no| D[send the request]
  D --> BR{connection broke?}
  BR -->|yes, once| D
  BR -->|no| R{result}
  R -->|answer below 500| OK[success: reset the count]
  R -->|our caller hung up| CN[canceled: not counted]
  R -->|timeout, refused or 5xx| F[count one failure]
  F --> T{20 failures in 5 s?}
  T -->|yes| OP[open for 3 s]
  T -->|no| E[return the error]
```

## 18. Flowchart: sharing 100 database connections

```mermaid
flowchart TD
  S[process starts] --> M[ask Postgres for max_connections]
  M --> B[budget = DB_MAX_CONNS, or 70% of it]
  B --> W{pools of the services<br/>in this process fit?}
  W -->|yes| K[keep the default sizes]
  W -->|no: 145 wanted, 70 allowed| P[shrink every pool in proportion]
  P --> H[shrink the bulkheads to match, so confirming<br/>and releasing always have a connection]
  H --> G[start serving: at most 70 connections]
  K --> G2[start serving]
```

## 19. States: a reservation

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

## 20. States: an order

```mermaid
stateDiagram-v2
  [*] --> PENDING_PAYMENT: stock held
  PENDING_PAYMENT --> CONFIRMED: paid, stock sold
  PENDING_PAYMENT --> FAILED: declined, stock released
  PENDING_PAYMENT --> EXPIRED: no payment in 45 s, stock released
  PENDING_PAYMENT --> REFUNDED: paid, but the stock was lost
  FAILED --> REFUNDED: late money returned
  EXPIRED --> REFUNDED: late money returned
  CONFIRMED --> [*]
  FAILED --> [*]
  EXPIRED --> [*]
  REFUNDED --> [*]
```

## 21. Sequence: a server copy dies in the middle of a sale

```mermaid
sequenceDiagram
  participant U as Buyer
  participant G as gateway
  participant A as inventory copy A
  participant B as inventory copy B
  participant DB as Postgres
  U->>G: reserve
  Note over G: adds a key if the buyer sent none
  G->>A: reserve, key k7
  A->>DB: take 1 unit, save reservation with k7
  Note over A: killed before it can answer
  A--xG: connection broken
  Note over G: waits 20 ms, asks once more
  G->>B: reserve, key k7
  B->>DB: is there a reservation with k7?
  DB-->>B: yes
  B-->>G: the same reservation
  G-->>U: 200, and only 1 unit was taken
```

Try it: `bash scripts/crash.sh` kills a copy during a sale. CI does this on every push.

## 22. Flowchart: what Redis may forget

```mermaid
flowchart TD
  E[an event in a stream] --> C{confirmed by every<br/>consumer group?}
  C -->|no| K[keep it, however old]
  C -->|yes| O{older than 1 minute?}
  O -->|no| K
  O -->|yes| X[delete it from Redis]
  X -.-> H[(outbox table in Postgres<br/>still has it, for a rebuild)]
  K --> B{a group more than<br/>100,000 events behind?}
  B -->|no| P[publish new events as usual]
  B -->|yes| W[pause: new events wait<br/>in the outbox]
```

## 23. Flowchart: paid orders first

```mermaid
flowchart TD
  N[new checkout] --> Q{line longer than 400?}
  Q -->|yes| R[429 + Retry-After<br/>no database work]
  Q -->|no| S{one of 16 places free<br/>within 5 s?}
  S -->|no| R
  S -->|yes| O[hold stock, create order]
  W[payment webhook] --> V{this event already<br/>being handled?}
  V -->|yes| SH[wait, share its result]
  V -->|no| D[settle it with its own connections,<br/>even if the provider hangs up]
  O --> DB[(Postgres)]
  D --> DB
```

Before this, 120 orders a second on two cores ended with 1,979 paid orders refunded. The same test now confirms every order.
