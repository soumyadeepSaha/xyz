# Load test evidence

Environment: **one 2-vCPU sandbox VM** running *everything* at once — k6, Postgres 16, Redis 7 and the services as
5 Node processes (gateway | inventory | checkout | payment-mock | catalog+notification+ops-copilot).
Profiling showed ~40 % of checkout CPU inside `writev` syscalls (the sandbox makes syscalls expensive), so these
numbers are a floor, not a ceiling. All three runs: **0 server errors, 0 oversell, invariants intact**.

Reproduce: `k6 run -e BASE_URL=http://localhost:8080 <flags below> loadtest/flash-sale.js`

## Run A — the 8 PM spike: one product, one store, sell-out (PEAK_RPS=800 BROWSE_RPS=200 DURATION=60s STOCK=1000 USERS=1000)
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        1000
peak_target_rps              800
requests_total               63755
requests_per_sec             748.4
p95_ms_all                   346.9
p95_ms_reserve               222.8
p99_ms_reserve               1142.3
error_rate                   0
reserve_ok                   1035
reserve_sold_out_409         49940
reserve_shed_429             0
checkout_ok                  1035
units_reserved_by_clients    1035
units_sold_confirmed         1000
oversell_count               0
```
Earlier run of the same scenario with 3 processes (gateway | inventory | rest): 761.7 req/s, p95 195.6 ms, p95 reserve 127.5 ms, 0 errors, 0 oversell.

What it shows: 1000 units sold exactly once each (`units_sold_confirmed 1000`, `oversell_count 0`) while ~50k
"too late" requests got a cheap `409 sold_out` from the gateway's Redis fast path; the read model kept serving.
`reserve_ok` (1035) > stock because 5 % of payments are declined → the saga releases the units → other users reserve them again.

## Run B — sustained full saga (reserve → checkout → signed webhook → confirm) (PEAK_RPS=100 BROWSE_RPS=100 DURATION=45s STOCK=50000)
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        50000
peak_target_rps              100
requests_total               15625
requests_per_sec             194.8
p95_ms_all                   717.7
p95_ms_reserve               260.2
p99_ms_reserve               406.4
error_rate                   0
reserve_ok                   5299
reserve_sold_out_409         0
reserve_shed_429             0
checkout_ok                  5299
units_reserved_by_clients    5299
units_sold_confirmed         5071
oversell_count               0
```
After settling, every order is terminal: CONFIRMED + FAILED (5 % mock declines) = orders created; 0 left PENDING.

## Run C — saga saturation (PEAK_RPS=150, same as B)
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        50000
peak_target_rps              150
requests_total               19932
requests_per_sec             242.5
p95_ms_all                   3905.1
p95_ms_reserve               230.1
p99_ms_reserve               393.4
error_rate                   0
reserve_ok                   7328
reserve_sold_out_409         0
reserve_shed_429             25
checkout_ok                  7313
units_reserved_by_clients    7328
units_sold_confirmed         6942
oversell_count               0
```
At ~150 orders/s the box is CPU-saturated: reserve stays fast (p95 ~230 ms) but checkout + webhook settlement queue
(p95 ~3.9 s). Still 0 errors and 0 oversell — the system slows down, it does not break or oversell. See
docs/ARCHITECTURE.md → "What breaks first at 10x".
