# Baseline for narrower payment locking

The service currently locks the merchant row in each reservation, simulated processor commit and local finalization. That prevents races across JVMs but can serialize unrelated checkouts. This experiment measures the current strategy and records a reproducible control before changing lock order.

## Fixture and measurements

Use the two-instance command in the README. The fixture launches two separate Java processes against a fresh local PostgreSQL instance. Each JDBC pool has a distinct PostgreSQL application name. One merchant owns 64 payments. Authorizations happen before timing. Each JVM receives the same capture once per payment, followed by a separate refund wave. The simulated processor has zero added network delay. Wall-clock throughput includes HTTP round trips, duplicate responses and worker scheduling. The report records nearest-rank p95/p99, all 192 request latencies, logical CPU count, OS and database/JVM versions.

A sampler uses a third PostgreSQL client to count application sessions whose wait type is Lock. It runs approximately every 50 ms plus the time to start psql and execute the query. These counts are samples, not cumulative lock-wait duration. Short waits can be missed. Compare multiple runs on the same machine, then inspect requests and samples together. Shared-runner throughput alone cannot establish a production speedup.

## Accounting criteria

After the timed workload, another payment receives 100 requests with one capture key spread across both JVMs. They must return one operation ID. A payload mismatch must return 409. Separate two-client races over remaining capture and refund capacity must each produce one success and one conflict, with 8,500 cents captured and 5,000 refunded. A third payment simulates the processor committing before the first service replies definitively. The harness kills that JVM, polls and retries through its surviving peer, then replays delivery after a lost relay acknowledgment.

The database audit must see 198 finalized operations and simulated processor effects, 264 ledger lines, zero unbalanced operations, 198 unique inbox effects and zero pending outbox events. A failed invariant makes CI fail. The run artifact records actual observations.

## Decision

Keep merchant-level locking as the control. A future candidate should lock the idempotency key and payment row in a single documented order, then run the identical workload against both versions on the same PostgreSQL fixture. Require identical balances after process death and capture/refund races. Before adoption, also inject a deadlock, bound retries and measure the cost when one payment attracts most of a merchant's traffic. The baseline provides no evidence of a speedup from the candidate.
