# Load test evidence

**Where:** GitHub-hosted runner, workflow `.github/workflows/loadtest.yml`, run [50993089893](https://github.com/soumyadeepSaha/xyz/actions/runs/50993089893) on commit
`6cc9922`. Postgres 16 and Redis 7 in Docker, each service a separate `blinkut` process and k6, all on the same machine.
Re-run any time from the Actions tab (**loadtest → Run workflow**) or locally with the same flags.

**0 oversell in every run, and every order settled.** Run A had 0 server errors. Run B had 2 in 39,968 requests: two
reservations hit the gateway's 3 s timeout and got `503` + `Retry-After`.

**Not yet done:** the brief asks for this test on the live deployment. Run it there and add the numbers:
`k6 run -e BASE_URL=https://<your-url> -e PEAK_RPS=300 -e BROWSE_RPS=50 -e STOCK=500 -e USERS=500 loadtest/flash-sale.js`

## Run A — the 8 PM spike: one product, one store, sell-out
`PEAK_RPS=1500 BROWSE_RPS=300 DURATION=60s STOCK=2000 USERS=1000`
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        2000
peak_target_rps              1500
requests_total               114790
requests_per_sec             1349.9
p95_ms_all                   368.6
p95_ms_reserve               315.3
p99_ms_reserve               1132.4
error_rate                   0
reserve_ok                   2102
reserve_sold_out_409         56477
reserve_shed_429             36379
checkout_ok                  2102
units_reserved_by_clients    2102
units_sold_confirmed         2000
oversell_count               0
```
* 2,000 units sold exactly once each, audited in the database.
* After the sell-out, about 56k "too late" requests got a cheap `409 sold_out` from Redis. About 36k were held back by the
  waiting room with `429`, `Retry-After` and a queue position.
* `reserve_ok` is above the stock because 5% of mock payments are declined. The saga releases those units and other
  buyers reserve them again. Sold never exceeds stock.
* p95 sits on an edge. Most requests take a few milliseconds, but the few percent that arrive in the opening burst queue
  for the hot row. When that share passes 5%, p95 jumps from milliseconds to hundreds of milliseconds.

## Run B — sustained full saga on one hot SKU (reserve → checkout → signed webhook → confirm)
`PEAK_RPS=300 BROWSE_RPS=100 DURATION=60s STOCK=100000 USERS=1000 SETTLE_SEC=20`
```
==== Blinkut flash-sale load test ====
base_url                     http://localhost:8080
product                      diwali-sweets-box
stock                        100000
peak_target_rps              300
requests_total               39968
requests_per_sec             419
p95_ms_all                   2199.8
p95_ms_reserve               2294
p99_ms_reserve               2501.6
error_rate                   0.00005
reserve_ok                   12789
reserve_sold_out_409         0
reserve_shed_429             7062
checkout_ok                  12789
units_reserved_by_clients    12789
units_sold_confirmed         12117
oversell_count               0
```
This run is deliberately past the knee: about 210 complete orders/s **on a single (store, product) row**, where every
reserve, confirm and release takes that row's lock. Reserve p95 rises to about 2.3 s, close to the per-SKU bulkhead's
2 s wait, and the overflow gets `429` + `Retry-After`. This is the "what breaks first at 10x" bottleneck in
docs/ARCHITECTURE.md §7, with its fix: split the SKU's stock into buckets. Afterwards every order was CONFIRMED or
FAILED, none left PENDING_PAYMENT.

## How much runs vary
| Run | Code | A: req/s | A: p95 all / reserve | B: orders/s | Oversell |
|---|---|---|---|---|---|
| [50885717492](https://github.com/soumyadeepSaha/xyz/actions/runs/50885717492) | before 22 Dec | 1,427 | 11.9 / 4.8 ms | ~280 | 0 |
| [50989447915](https://github.com/soumyadeepSaha/xyz/actions/runs/50989447915) | current | 1,358 | 191 / 149 ms | ~220 | 0 |
| [50993089893](https://github.com/soumyadeepSaha/xyz/actions/runs/50993089893) | current | 1,350 | 369 / 315 ms | ~210 | 0 |

The first run was an easier test. The mock provider was meant to send 10% of webhooks twice, but a bug meant it never
did. It does now, so the current code handles more work. Compared side by side on one machine, the old and new builds
perform the same with duplicates off, and within about 7% of each other at saturation. The rest is the shared runner.
Quote the current runs.
