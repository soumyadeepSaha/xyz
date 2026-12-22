# Load test evidence

**Where:** a GitHub-hosted machine (4 CPUs, 16 GB), run
[51191349944](https://github.com/soumyadeepSaha/xyz/actions/runs/51191349944) on 23 December. Postgres, Redis, every
service as its own process and the load generator all share that one machine. The test runs again on every change to the
services. Anyone can repeat it: Actions tab, **loadtest**, *Run workflow*, or `k6 run loadtest/flash-sale.js`.

**Still to do:** the brief asks for this test on the live deployment. After deploying, run `bash deploy/gcp/loadtest.sh` and add
its report here.

| Profile | What it does | At the peak | p95 all / reserve | Error rate | Sold / stock | Oversold |
|---|---|---|---|---|---|---|
| `small` (default) | what a judge can run anywhere, about a minute | 250 req/s | 1.6 / 1.4 ms | 0 | 200 / 200 | **0** |
| `full` | the brief's 3,000 req/s on one product, plus 500 browsing | **3,521 req/s** | 142 / 50 ms | 0 | 2,000 / 2,000 | **0** |
| `orders` | plenty of stock, nearly every buyer pays | 206 orders/s confirmed | 1,111 / 1,178 ms | 0 | 15,397 sold | **0** |

*Error rate* counts 5xx answers and network errors. `409 sold out` and `429 try again later` are correct answers in a sale.
*Oversold* is counted in the database, not by the test script.

## Full: the 8 PM spike
```
stock                        2000
requests_total               234572
requests_per_sec_at_peak     3520.8
offered_per_sec_at_peak      3500
not_sent_generator_busy      6749
p95_ms_all                   142
p95_ms_reserve               50.3
p99_ms_reserve               1054.9
error_rate                   0
reserve_ok                   2100
reserve_sold_out_409         60625
reserve_try_later_429        134791
checkout_ok                  2100
units_sold_confirmed         2000
oversell_count               0
result                       PASS
```
* 2,100 reservations for 2,000 units: 5% of the buyers use a card that is declined on purpose. Their units go back on sale
  and somebody else gets them.
* 134,791 answers were `429` with `Retry-After`: the waiting room lets in as many buyers as checkout can serve.
* The generator could not send 6,749 requests because it shares the machine with the shop.

## Orders: how fast one product can be sold
```
stock                        100000
requests_total               43800
p95_ms_all                   1111.3
p95_ms_reserve               1178.1
error_rate                   0
reserve_ok                   16205
reserve_try_later_429        2738
units_sold_confirmed         15397
oversell_count               0
result                       PASS
```
This run offers more than one product can take on purpose. Every reserve, confirm and release locks the same database row,
so about 206 orders a second is the limit here, buyers wait about a second, and the rest are asked to try again. It is
what breaks first at 10x; [ARCHITECTURE.md](../../ARCHITECTURE.md), section 9, has the fix. All 16,205 orders ended as
CONFIRMED (15,397) or FAILED (808 declined cards). None was refunded or left waiting.

## How much runs vary
GitHub's machines differ. Nearly the same code confirmed about 103 orders a second on a slow one an hour and a half earlier and 206
here, and the full profile's p95 was 94 ms then and 142 ms here. Oversold units and errors stayed at 0 in the full profile
both times. Quote a range, not the best number.
