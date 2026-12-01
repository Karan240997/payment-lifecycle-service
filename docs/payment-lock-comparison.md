# PostgreSQL payment-row locking comparison

The unchanged default, MERCHANT, takes a PostgreSQL row lock on the merchant for every reservation, processor simulation, finalization and consumer delivery. PAYMENT acquires a shared merchant lock and then a durable guard keyed by merchant, operation kind and client idempotency key. It checks for a matching previous operation before taking an exclusive lock on the payment whose budget is changing. A competing authorization for a new payment uses the unique payment key as its creation boundary. Guard rows are retained for the life of the fixture, just like operation history.

The simulator deduplicates commands by stable operation ID. Finalization locks the operation before updating the payment, both ledger entries and the outbox, in one transaction. The consumer uses a unique insert keyed by event ID. The shared merchant lock is compatible with other candidate writers and conflicts with an exclusive control writer. Only the distributed PostgreSQL fixture enables PAYMENT. The H2 demo uses MERCHANT.

## Matched comparison

On one runner, execute five pairs with mode order reversed on every other pair. Every trial starts a fresh PostgreSQL database and two new JVMs, then exercises two profiles with identical concurrency and operation mix. The first targets 64 independent payments on one merchant. The second sends all operations to one sufficiently funded payment. Each profile uses 16 workers, 128 capture/retry calls, 64 refunds and a simulated processor with zero added network delay. Profile order alternates across pairs and stays fixed within a pair. Client-side latency is end-to-end. Lock samples count PostgreSQL sessions waiting at each sample, not total wait duration. The raw report preserves per-request latencies, all waiter samples, environment data, cross-instance race results and the post-crash audit.

## A real deadlock

After timings and the original correctness audit, a test-only psql transaction locks an existing payment. A normal capture blocks on that payment after acquiring its idempotency guard. When the harness observes the blocked application backend, the psql transaction requests the guard and completes the cycle. PostgreSQL aborts the application's reservation transaction with SQLSTATE 40P01. The service retries only that aborted transaction, at most twice, before calling the processor. The check requires the blocker to commit, the PostgreSQL deadlock counter to increase by exactly one, the original HTTP request to succeed, and the processor and ledger to record one capture. Poll/retry, lost acknowledgment and process-kill checks remain independent of the timing window.

## Deployment decision

Keep the candidate opt-in while reviewing repeatability across workloads. A one-merchant test on a hosted runner measures fixture behavior. It cannot establish external processor latency, production throughput or a safe retention period for idempotency guards.

## Measured decision for issue #1

Five pairs on a four-logical-CPU GitHub-hosted runner used PostgreSQL 16.16 and OpenJDK 21.0.13.1. The 10 trials generated 3,840 timed HTTP requests. The table shows medians of the five run-level measurements for each strategy. Waiters is the median of each run's largest sampled number of PostgreSQL sessions waiting on a lock.

| Profile | Locking | Requests/s | p95 ms | p99 ms | Waiters |
|---|---|---:|---:|---:|---:|
| One merchant, 64 payments | Merchant | 53.17 | 404.17 | 474.43 | 11 |
| One merchant, 64 payments | Payment | 53.28 | 394.50 | 468.42 | 1 |
| One merchant, one payment | Merchant | 53.61 | 404.80 | 477.74 | 7 |
| One merchant, one payment | Payment | 53.36 | 384.16 | 453.35 | 3 |

The candidate had fewer peak waiters in all ten within-pair profile comparisons. Its throughput was higher in two of five pairs on independent payments and two of five on the single hot payment. Overall median throughput differed by less than 1% in both profiles. Keep the merchant lock as default. The more complex candidate stays available for follow-up tests with higher client concurrency, longer windows and representative processor latency.

Each trial returned one operation ID for 100 concurrent same-key captures and one success plus one conflict in each competing capture/refund race. After losing a processor acknowledgment and killing one service, every trial finished with 327 local completions, 327 external simulator effects, 327 inbox effects, 520 ledger lines, zero invalid ledger operations and zero pending outbox events. All five candidate trials independently produced one genuine PostgreSQL deadlock and one successful one-dollar capture, with one processor effect and two postings. These five extra drills run after the common audit.

[Complete raw timings and per-trial traces](../evidence/lock-comparison.json) · [Example deadlock trace](../evidence/deadlock-trace.json) · [Paired CI run](https://github.com/Karan240997/payment-lifecycle-service/actions/runs/46580442644)
