# Load test evidence

**Where:** GitHub-hosted runner (4 vCPU, 16 GB), workflow `.github/workflows/loadtest.yml` (run
[50885717492](https://github.com/soumyadeepSaha/xyz/actions/runs/50885717492)). Postgres 16 and Redis 7 in Docker on
the same box, each service a separate `blinkut` process, k6 on the same machine too. Re-run any time from the
Actions tab (**loadtest → Run workflow**) or locally with the same flags.

Both runs: **0 server errors, 0 oversell, all stock invariants hold.**

## Run A — the 8 PM spike: one product, one store, sell-out
`PEAK_RPS=1500 BROWSE_RPS=300 DURATION=60s STOCK=2000 USERS=1000`
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        2000
peak_target_rps              1500
requests_total               121346
requests_per_sec             1427.2
p95_ms_all                   11.9
p95_ms_reserve               4.8
p99_ms_reserve               1513.9
error_rate                   0
reserve_ok                   2109
reserve_sold_out_409         57763
reserve_shed_429             41131
checkout_ok                  2109
units_reserved_by_clients    2109
units_sold_confirmed         2000
oversell_count               0
﻿2026-12-21T19:57:59.7490694Z ##[group]Run ./k6-v0.54.0-linux-amd64/k6 run -q --no-usage-report -e PEAK_RPS=300 -e BROWSE_RPS=100 -e DURATION=60s -e STOCK=100000 -e USERS=1000 -e SETTLE_SEC=20 loadtest/flash-sale.js | tee run-b.txt
```
* 2,000 units sold exactly once each (`units_sold_confirmed 2000`, audited `oversold 0`, `invariant_ok true`).
* ~1,430 req/s with **p95 11.9 ms** overall and **4.8 ms** for reserve.
* After sell-out, ~58k "too late" requests got a cheap `409 sold_out` from the gateway's Redis fast path;
  ~41k were held back by the FIFO waiting room (`429` + `Retry-After` + queue position) — protective, by design.
* `reserve_ok` (2,109) is above stock because 5 % of mock payments are declined → the saga releases those units →
  other users reserve them again. Sold never exceeds stock.

## Run B — sustained full saga on one hot SKU (reserve → checkout → signed webhook → confirm)
`PEAK_RPS=300 BROWSE_RPS=100 DURATION=60s STOCK=100000 USERS=1000 SETTLE_SEC=20`
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        100000
peak_target_rps              300
requests_total               44388
requests_per_sec             467.1
p95_ms_all                   1963.6
p95_ms_reserve               2049.5
p99_ms_reserve               2204.4
error_rate                   0
reserve_ok                   16694
reserve_sold_out_409         0
reserve_shed_429             3298
checkout_ok                  16694
units_reserved_by_clients    16694
units_sold_confirmed         15845
oversell_count               0
﻿2026-12-21T19:59:34.9425365Z ##[group]Run docker exec pg psql -U postgres -d blinkut -c "select status, count(*) from checkout.orders group by 1"
```
After settling, every order reached a terminal state — CONFIRMED or FAILED (the 5 % mock declines), **0 left
PENDING_PAYMENT** — and `sold == confirmed reservations`.

This run is deliberately past the knee: ~280 complete orders/s **on a single (store, product) row**, where every
reserve, confirm and release takes that row's lock. Reserve p95 rises to ~2 s, which is the per-SKU bulkhead's
max wait, and the overflow is shed with 429 + Retry-After instead of piling up. It never errors and never
oversells. This is the "what breaks first at 10x" bottleneck described in docs/ARCHITECTURE.md §7, together with its
fix: split the SKU's stock into buckets.

## Earlier TypeScript version (for reference)
Before the Go rewrite, the same Run A ran on a 2-vCPU sandbox that also hosted the load generator. It reached
~750 req/s, p95 196–347 ms, with 0 errors and 0 oversell. The two machines differ, so these numbers are not a
like-for-like benchmark.
