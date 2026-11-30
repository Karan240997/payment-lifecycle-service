# Payment Lifecycle Service

**Can a merchant safely retry a capture after the processor committed, but
before the service knew the result?** This synthetic Java 21/Spring Boot lab
demonstrates how to preserve one financial effect across timeouts and restarts.

## Run the two-minute walkthrough

Requires JDK 21, Maven and Python 3. No accounts, real payment data or
external processor are used.

```sh
./scripts/demo.sh
```

The demo builds the app, runs the invariant tests, then starts the real API on
loopback with a fresh file store. It authorizes a checkout, injects a lost
outcome, kills and restarts the JVM, and retries using the original key. It
then repeats the exercise after the downstream inbox accepts an outbox event
but the relay has not recorded its acknowledgement. The JSON report asserts
final ledger balance, capture/refund totals and downstream deduplication.

Use `mvn -q package`, then `PG_BIN=/path/to/pg/bin ./scripts/postgres-drill.sh`
to exercise the same HTTP drill on a disposable loopback PostgreSQL process
under a non-root OS account. The script enables trust authentication on a
temporary **local-only** fixture; don't use that configuration with real data.

## Boundaries worth reviewing

1. **Merchant intent.** A key is scoped to merchant and operation. It binds a
   canonical hash of payment ID, kind, currency and amount. An exact retry
   returns the same operation and a changed payload returns HTTP 409.
2. **Ambiguous processor effect.** Reserve funds and commit the operation ID
   before calling the simulator. A 202 carries the operation's status URL.
   Polling has no side effects; a matching retry or explicit recovery resumes.
3. **Accounting.** The final transition, equal-and-opposite cash postings and
   outbox insert commit together. Competing partial captures and refunds
   respect both completed operations and still-held budgets.
4. **Delivery.** The local inbox deduplicates by operation/event ID when
   delivery is retried before the relay can persist acknowledgement.

[HTTP contract](openapi.yaml) · [Design tradeoffs](docs/ADR-001.md) ·
[Failure drill](docs/incident.md)

The committed workflow reruns the baseline demo on GitHub Actions when
published. This lab intentionally exposes demo fault controls on loopback and
is not an authenticated ledger, an external payment integration, a deployed
Kafka consumer, production OpenTelemetry, or a performance benchmark. Use the
measured drill results, not hypothetical throughput targets, when presenting
it. PostgreSQL use is optional, not required for the local H2 walkthrough.

For the click-through local console, run `mvn -q package`, then
`java -jar target/payment-lifecycle-service-0.1.0.jar` and open
`http://127.0.0.1:8080/`. There is no login because this is an intentionally
local, invented checkout. The terminal drill handles the process restarts;
the console exercises the same API's pending, poll and retry states.

### Two-instance PostgreSQL baseline

Run `mvn -q package` and then `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --two-instance > baseline.json` under a non-root account with Python 3 and PostgreSQL available. GitHub Actions runs this drill and uploads the resulting JSON as `two-instance-postgres-baseline`.

The harness starts two Spring Boot JVMs against the same PostgreSQL database and one synthetic merchant. It prepares 64 authorizations, then times 128 capture submissions and 64 refunds with 16 client threads. The report includes client-side throughput, p95/p99, each individual latency and sampled counts of PostgreSQL sessions waiting on locks. Read the sampling caveat and baseline decision in [the concurrency experiment](docs/two-instance-baseline.md).
