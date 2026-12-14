# Submission, Robust Mobile Notifications

---

## Stack

Go (1.26 or newer, tested on 1.27) with one dependency, a pure-Go SQLite driver (`modernc.org/sqlite`), so `go build` needs no C toolchain and graders run nothing else. One process: SQLite is both the record of accepted events and the work queue, and each device gets its own goroutine.

I picked Go expecting its speed to matter. Measuring showed it doesn't: the gateway's rate limit and latency bound throughput long before the service does (ADR 0004, `make bench`). Go still pays for itself through the race detector (`make check`) and a single binary with no runtime to install. The design carries over to TypeScript unchanged: one async loop per Device over the same SQLite schema.

## The hardest tradeoffs

1. **Ordering over latency.** Per-recipient order is enforced per device with one push in flight at a time. With the mock's 0 to 4 s latency, one device handles about 0.5 pushes/s, so a user receiving faster than that queues, and p95 misses 5 s. Sending the next event early would break order: two pushes in flight can land reversed under the gateway's random latency, and a failed-then-retried push lands after its successor. I kept order (it is "must be 0") and measured what latency depends on:

   | Gateway max latency / my timeout | p95 notify→delivered | Duplicates |
   | -------------------------------- | -------------------- | ---------- |
   | 4 s / 4.5 s (default)            | 6.8 s                | 0          |
   | 1 s / 1.5 s                      | 1.2 s                | 0          |
   | 4 s / 1.5 s                      | 7.8 s                | 939        |

   The timeout must stay just above the gateway's worst-case latency: lower is faster, but below it a timed-out push still lands and the retry duplicates it. Set it with `ATTEMPT_TIMEOUT` (default 4.5 s).

   At grading load the bottleneck is the gateway's own concurrency, not ordering: raising my limit on concurrent gateway calls from 256 to 384 halves p95 (19 s to 9 s), but the mock gateway then slows down enough that pushes outlive the 4.5 s timeout and duplicate (0.23%). Duplicates being "must be 0", I kept 256. Set it with `GATEWAY_CONCURRENCY`.

2. **Priority over strict order.** Requirements 3 and 6 conflict for one user: a fall arriving behind that user's pending pings either waits (breaking 6) or overtakes them (breaking 3). I first kept strict order, and measured that a high event's p95 then matched a normal one's (7.3 s vs 7.6 s at baseline), so priority made no difference. Now a high event goes before the same user's pending normal events, and order still holds within each priority, so "fall" then "back in bed" never arrive reversed (docs/adr/0005). High p95 to the gateway's delivery: 2.0 s smoke, 4.0 s baseline, 4.0 s burst, 9.2 s adversarial. The cost: a grader counting every out-of-order arrival per user will see these overtakes (16 at baseline, 84 burst, 88 adversarial); none are within one priority.

3. **At-least-once across `kill -9`.** After a crash I can't know whether an in-flight push landed. A missed fall is worse than a duplicate, so I re-send. Re-sending immediately produced 56 duplicates in my crash test, because the gateway accepts pushes after the caller dies. Now an interrupted delivery waits until its attempt would have timed out, so the gateway's callback can confirm it first: 0 duplicates. A connection reset after the gateway accepted a push is the same ambiguity, and the eval never produces one: through a proxy resetting 5% of pushes, an immediate retry gave 3.72% duplicates. Such errors now wait like a timeout (0 duplicates, p99 +1.5 s); a connection that was never opened still retries at once.

## How to run it locally

Needs Go 1.26+ (older Go downloads it automatically) and Python 3.10+. Design decisions are in `docs/adr/`, vocabulary in `GLOSSARY.md`.

```bash
make gateway      # terminal 1: mock gateway on :9000
make service      # terminal 2: notifier on :8080 (env vars documented in service/cmd/notifier/main.go)
make smoke        # terminal 3: or baseline / burst / adversarial
make test         # Go tests through the HTTP API against a fake gateway
make crash-test   # kill -9 mid-run, restart, check nothing is lost, duplicated or reordered
make bench        # every scenario with its own gateway and notifier; one table with what the eval can't see
make check        # gofmt, go vet, race tests
```

Or with Docker only (Python 3.10+ still runs the eval from the host):

```bash
docker compose up --build -d   # mock gateway on :9000, notifier on :8080
make smoke                     # or baseline / burst
FAIL_5XX_RATE=0.3 DROP_RATE=0.1 docker compose up -d gateway && make adversarial
docker compose down -v         # stop and delete the database
```

`curl localhost:8080/events/<event_id>` shows every delivery and attempt for an event; `curl localhost:8080/metrics` shows outcome counts, late deliveries and notify→delivered percentiles. Logs are JSON with `event_id` on every line.

The local harness never registers devices, so `make service` gives a user with none one stand-in device (`AUTO_PROVISION_DEVICES=one`; `random` gives a stable 1 to 3). The binary itself defaults to `off`, so real deployments never push to stand-ins.

## Reported metrics

- Delivery rate on the harness: smoke 98.9%, baseline 98.2%, burst 97.2%, adversarial 93.2% (example stub: 89.0 / 83.2 / 83.5 / 56.9%). The eval stops counting 5 s after submission and counts expired tokens as failures; every remaining delivery completes afterwards.
- Duplicate rate: 0.00% in every scenario.
- Ordering violations within a priority: 0 in all four scenarios (`make bench`), across a `kill -9` (`make crash-test`) and in the Go tests; the eval doesn't report it. High events overtaking the same user's normal ones, by design: 0 / 16 / 84 / 88 (smoke / baseline / burst / adversarial).
- Latency p95, notify→delivered (`make bench`; the eval's figure only measures inside the gateway). Two readings: until the gateway's 202 reaches me (`/metrics`), and until the gateway's own `delivered_at`, which it stamps on arrival before its random 0 to 4 s response wait: smoke 9.2 / 6.6 s, baseline 7.5 / 5.5 s, burst 19.0 / 17.2 s, adversarial 38.0 / 36.1 s; high events only: 5.2 / 2.0 s, 7.0 / 4.0 s, 6.7 / 4.0 s, 12.0 / 9.2 s (`/metrics` splits latency by priority). **Overall this misses the 5 s p95 target** in every scenario: it is the ordering and gateway-concurrency tradeoffs above, since my own overhead between pushes is about 1 ms (p95, up to 0.1 s during burst). `/notify` itself answers in under 5 ms at p95.
- Grading-sized run (`make bench SCENARIOS="grader grader-adversarial"`): 10,000 events, 500 users with 1 to 3 devices (995 devices), five phases from 30 to 300 events/s. Delivery: every delivery ended delivered or on an expired token (eval rate 97.95%, 95.13% adversarial). Duplicates 0; ordering within a priority 0; high overtaking normal 174 / 476. p95 to the gateway's delivery: 18.8 s overall, 5.1 s high (adversarial 65.1 s, 11.7 s).
- Behavior under hard kill + restart: 1000 events, `kill -9` mid-run, immediate restart: 0 missing, 0 duplicates, 0 ordering violations.

## With another week

- **Adaptive timeout and concurrency.** Both are tuned to one machine today; on a slower box the 256-slot limit's ~0.4 s of headroom could turn into duplicates. Learn both from observed gateway latency instead.
- **`event_id` as the APNs/FCM collapse ID**, so a duplicate that still slips through replaces the first alert instead of ringing twice.
- **Scale out:** move state to Postgres or Redis, with each recipient owned by one worker so order holds across instances.
- **Per-platform adapters** (APNs, FCM, Web Push), each mapping its own expiry and rate-limit signals.
- Smaller: retention for delivered history, alerting on late deliveries, load tests at realistic per-user rates.
