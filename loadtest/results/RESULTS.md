# Load test evidence

**Where:** a GitHub-hosted machine (4 CPUs, 16 GB), run
[51191349944](https://github.com/soumyadeepSaha/xyz/actions/runs/51191349944) on 23 December. Postgres, Redis, every
service as its own process and the load generator all share that one machine. The test runs again on every change to the
services. Anyone can repeat it for free: fork the repo, open
the fork's Actions tab, choose **loadtest** and *Run workflow*. Or on a computer with 4 or more CPUs: `docker compose up --build`, then
`k6 run -e PROFILE=full loadtest/flash-sale.js`.

## On the live site
<https://blinkut-flash-sale-5c3a.onrender.com> is a free server in Singapore with a tenth of a CPU. These runs come from GitHub's
machines over the internet. The **live** workflow repeats them, together with the 23 checks, which all pass.

| Run on 23 December | Offered | At the peak | p95 all / reserve | Error rate | Sold / stock | Oversold |
|---|---|---|---|---|---|---|
| [first](https://github.com/soumyadeepSaha/xyz/actions/runs/51260058383) | 50/s | 54 req/s | 2,156 / 1,527 ms | 0.07% | 100 / 100 | **0** |
| first | 250/s | 216 req/s | 3,089 / 1,193 ms | 0.02% | 199 / 200 | **0** |
| [after tuning](https://github.com/soumyadeepSaha/xyz/actions/runs/51263772280) | 50/s | 55 req/s | 2,197 / 1,488 ms | 0.27% | 99 / 100 | **0** |
| after tuning | 250/s | 240 req/s | 1,666 / 1,486 ms | 0.02% | 200 / 200 | **0** |

All four runs are slower than the script's own limit (p95 under 1,500 ms), so it reported FAIL for speed. Stock and errors were
inside their limits every time. This server cannot show the brief's 3,000 requests a second; the numbers below can.

## On a bigger machine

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
GitHub's machines differ, and every run shares its machine with the load generator. All runs on 23 December:

| Run | Full: req/s at peak | Full: p95 | One product: orders/s | Errors (full) | Oversold |
|---|---|---|---|---|---|
| [51175419119](https://github.com/soumyadeepSaha/xyz/actions/runs/51175419119) | 3,501 | 94 ms | 103 | 0 | 0 |
| [51191349944](https://github.com/soumyadeepSaha/xyz/actions/runs/51191349944) | 3,521 | 142 ms | 206 | 0 | 0 |
| [51194998187](https://github.com/soumyadeepSaha/xyz/actions/runs/51194998187) | 3,515 | 143 ms | 195 | 0 | 0 |
| [51197825603](https://github.com/soumyadeepSaha/xyz/actions/runs/51197825603) | 3,468 | 138 ms | 197 | 0 | 0 |
| [51201455802](https://github.com/soumyadeepSaha/xyz/actions/runs/51201455802) | 3,270 | 355 ms | 148 | 0 | 0 |

Quote the range, not the best run. Oversold units and errors in the full profile were 0 every time.

## A server killed in the middle of a sale
CI starts the live setup on a clean machine, sends 300 buyers a second and kills one of the two inventory copies with
`kill -9`. In run [51201459628](https://github.com/soumyadeepSaha/xyz/actions/runs/51201459628) nothing was oversold, 0.025% of the requests failed, and the copy was back by
the end. Before callers asked a second copy, 0.99% failed.
