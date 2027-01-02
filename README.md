# Payment Lifecycle Service

**Can a merchant safely retry a capture after the processor committed, but
before the service knew the result?** This synthetic Java 21/Spring Boot lab
demonstrates how to preserve one financial effect across timeouts and restarts.

## Design decision and evidence

Use a durable operation ID and split reservation, simulated processor commit,
and local finalization into separate transactions. A merchant-level database
lock protects the budget across JVMs. It trades independent-payment concurrency
for an auditable correctness baseline: **a timeout is not a decline, and a
retry is not a new intent**.

| Invariant | Evidence to inspect |
| --- | --- |
| 100 concurrent same-key capture attempts resolve to one operation and processor effect. | [Concurrent tests](src/test/java/portfolio/payments/LifecycleTest.java) and [two-JVM experiment](docs/two-instance-baseline.md) |
| The capture/refund budget includes outstanding reservations, not just finalized amounts. | [Competing-key and pending recovery tests](src/test/java/portfolio/payments/LifecycleTest.java) |
| A successful capture/refund must post the exact accounts, signed amounts and currency. Pending operations and authorizations must remain unposted. | [Accounting regression](src/test/java/portfolio/payments/LifecycleTest.java) deliberately introduces zero-sum but incorrect entries and verifies the audit rejects them. |
| An acknowledgement loss can redeliver, but one event ID yields one inbox effect. | [Restart drill and raw local results](evidence/README.md) |

```text
Merchant retry ──> reserve intent + budget ──> commit simulated processor effect
   status poll <── PENDING / SUCCEEDED        └──> finalize + ledger + outbox
                                                           └──> relay + inbox
```

Each arrow across database commits is an independent failure boundary. The
processor and inbox implementations are intentionally local; this is not an
end-to-end exactly-once or distributed settlement guarantee.

## Incident drill: two identical 202s

A capture returns `PENDING` both when a restart occurs **before dispatch** and
when the processor **already committed** but local finalization did not. In
both cases 9,500 minor units remain reserved and nothing is locally captured.
A fresh key is not a recovery strategy: it can create a second effect at the
processor. The same durable operation ID recovers both cases without guessing
from the status code. Polling alone is read-only.

The [side-by-side restart drill](docs/two-pending-states.md) shows both
boundaries, the naive failure, and what external processor guarantees are still
needed. GitHub Actions runs both variants.

The [processor receipt drift drill](docs/processor-receipt-drift.md) swaps the amounts on two pending captures while preserving their total and original request fingerprints. It exercises both explicit recovery and same-key retry.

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

## Operational review

Start with the [recovery runbook](docs/recovery-runbook.md): follow the status
URI for a pending operation, keep the original key across retries, and verify
the monetary projection and outbox state after recovery. Observability and
escalation rules there are production design proposals, not lab SLOs. The
`unbalanced` audit field also catches a zero-sum posting with the wrong
accounts, currency, amount or status; zero sum is necessary, not sufficient.

For a scale candidate, retain the existing coarse-locked measurements as a
control. Narrow locking only with an explicit acquisition order for the
idempotency key and payment row, then rerun the same two-instance workload
with a hot-payment case and a bounded deadlock-retry budget. Require the same
outcomes after process death before comparing p95/p99 or lock waits.

### Two-instance PostgreSQL baseline

Run `mvn -q package` and then `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --two-instance > baseline.json` under a non-root account with Python 3 and PostgreSQL available. GitHub Actions runs this drill and uploads the resulting JSON as `two-instance-postgres-baseline`.

The harness starts two Spring Boot JVMs against the same PostgreSQL database and one synthetic merchant. It prepares 64 authorizations, then times 128 capture submissions and 64 refunds with 16 client threads. The report includes client-side throughput, p95/p99, each individual latency and sampled counts of PostgreSQL sessions waiting on locks. Read the sampling caveat and baseline decision in [the concurrency experiment](docs/two-instance-baseline.md).

### Payment-row locking experiment

An opt-in PostgreSQL candidate acquires the merchant-scoped idempotency guard and payment row in order. The default remains the original merchant lock. Run `mvn -q package`, then `PG_BIN=/path/to/postgres/bin python3 scripts/compare_locks.py > lock-comparison.json` as a non-root user. The runner executes five paired trials with alternating strategy order and separate 192-request profiles for one hot merchant and one hot payment on fresh databases. Each candidate trial also induces a real PostgreSQL deadlock and verifies that the original client receives one successful capture. See [the design and decision](docs/payment-lock-comparison.md).

### Longer workload with a delayed processor

The comparison also runs six counterbalanced pairs with 256 payment intents
per profile and a fixed 20 ms response delay after the simulated processor
commits and before local finalization. Each delayed trial times 768 requests on
independent payments and 768 on one hot payment, with 16 client threads.
Both profiles must preserve balances through duplicate requests and a JVM kill.
The JSON artifact keeps this experiment under `delayed_processor` and preserves
the original five-pair baseline at the top level. Compare strategies within a
scenario. Size and delay both change between scenarios, so the difference
between them cannot isolate either variable. This is synthetic fixed work on
one host; the delay represents neither a real processor nor a network trace.

## Repeatability of delayed-response gains

The [six-pair protocol](https://github.com/Karan240997/payment-lifecycle-service/issues/3#issuecomment-7368354327) fixes a 20 ms simulated processor delay, 256 payments and 16 workers. Every fresh database runs both profiles and an exact ledger and recovery audit. Read `delayed_processor.paired_screen` in the CI comparison artifact for all within-pair throughput and p99 changes. A passing screen earns another rollout experiment. The default remains the merchant lock.

```sh
mvn -q package
PG_BIN=/usr/lib/postgresql/16/bin python3 scripts/compare_locks.py > comparison.json
python3 -c "import json; print(json.load(open('comparison.json'))['delayed_processor']['paired_screen'])"
```

### Reconcile receipts after an operation succeeds

A simulator receipt can change after the client has already received success. A trusted operator can run
`psql -X -v ON_ERROR_STOP=1 -f sql/reconcile_finalized_receipts.sql` with read access to the database.
The statement compares each successful operation's identifier, intent fingerprint and minor units with its receipt,
and also reports receipts without an operation. A pending operation may legitimately have no receipt or one receipt
after a lost response. Pending recovery and ledger checks remain separate controls.

For the isolated synthetic demo, run `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --reconcile-finalized`.
The fixture seeds 10,000 finalized operation rows and two pending rows. Swap two receipt amounts, move a third receipt
to an unknown identifier and change a fourth fingerprint. The receipt count and total still agree. The read-only
query returns the affected identifiers and fields. The demo rolls back the fixture. It models the simulator's local
receipt table; independent settlement records, repairs and alerts would need their own integration.

### Reconcile finalized ledger lines

Two ledger lines can balance and still book the wrong amount, account or currency.
The Java service reports an invalid-operation count. For a line-level diagnosis, run
`psql -X -v ON_ERROR_STOP=1 -f sql/reconcile_ledger.sql` with read access. The query
compares both lines of each successful capture or refund with the operation's intent
in one PostgreSQL statement. Each finding includes the line number and expected and
actual values. A posting attached to a pending operation or authorization is unexpected.

Reproduce the rollback-only synthetic drill with
`PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --reconcile-ledger`.
It checks 20,000 clean postings in USD and EUR, then injects amount swaps, account and
currency errors, and lines transferred to operations that should have none. The
[expected output](evidence/finalized-ledger.json) lists 18 affected lines. Each
currency retains its original row count, gross positive amount and gross negative
amount. The audit uses the stored operation as its source of intent. Correlated
errors in both intent and postings require independent settlement evidence.

### Reconcile balances and pending reservations

For each merchant and payment, the service materializes captured and refunded amounts
from successful operations and holds from pending captures and refunds. Two payment
rows can exchange balances and still satisfy every budget constraint. Run
`psql -X -v ON_ERROR_STOP=1 -f sql/reconcile_payment_counters.sql` with read access
to see each affected counter alongside its expected and actual minor units.

Reproduce with `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --reconcile-counters`.
The [frozen fixture](docs/payment-counter-protocol.md) includes the same payment IDs
at two merchants, two currencies, successful operations, open holds and pending
authorizations. The [expected output](evidence/payment-counters.json) compares aggregate
totals before and after the injected swap. Add `COUNTER_BENCHMARK=1` to report seven
warm PostgreSQL execution times. The audit assumes valid operation kinds and currencies
and trusts the payment's stored operation history. Independent authorization evidence,
processor settlement, and automatic repairs are separate controls.

### Check authorization intent

The read-only [authorization query](sql/reconcile_authorizations.sql) compares each
payment with authorize operations sharing its merchant and payment ID. One successful
authorization should match the payment amount and currency. One pending authorization
should match the currency with a zero authorized balance. Missing operations and
multiple authorizations are reported explicitly. Duplicate records with the same
state, currency and amount have a separate finding from records that disagree.

Run `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --reconcile-authorizations`.
The [fixture protocol](docs/authorization-audit-protocol.md) and
[expected findings](evidence/authorization-findings.json) cover reused IDs at two
merchants, opposite currencies, a balanced amount swap and a pending authorization.
Set `AUTH_BENCHMARK=1` for seven warm PostgreSQL query execution samples.
The query checks local consistency. Independent validation requires a separately
obtained processor authorization record with the reference, merchant, amount,
currency and final status.

### Run all four audits against one PostgreSQL snapshot

With libpq connection settings (`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`) for
an account with read access, run:

```sh
python3 -m pip install -r requirements-audit.txt
python3 scripts/snapshot_audit.py
```

The JSON report identifies the PostgreSQL version, transaction isolation and
read-only setting. Each check returns its full findings and client-observed
query time in milliseconds. A single repeatable-read transaction keeps the
receipt, posting, counter and authorization queries on the same committed
state even if a writer finalizes a capture between queries.

To reproduce the two-connection experiment, run
`PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --audit-snapshot`
with the Python dependency installed. The writer commits before the reader
continues. The receipt-only state before commit and the posting-only state
after commit each contain one finding. A read-committed transaction reports
both in its combined output. The repeatable-read report retains the original
receipt finding. [Protocol](docs/snapshot-audit-protocol.md) ·
[Expected findings](evidence/snapshot-audit.json)

Set `SNAPSHOT_BENCHMARK=1` for seven warm report timings. The audit trusts the
local simulated processor receipts, operation history and financial records.
The default JSON report materializes findings in memory. Both output modes keep
the read-only transaction open until all four queries finish.

### Stream and verify a snapshot export

With the same libpq connection settings as the JSON report, run:

```sh
python3 scripts/snapshot_audit.py --ndjson --fetch-size 128 > audit.ndjson
python3 scripts/snapshot_audit.py --verify-ndjson < audit.ndjson
```

A PostgreSQL server cursor fetches each ordered check in batches. Each NDJSON finding
names its check. A successful transaction ends with a completion record containing
counts for all four checks and the SHA-256 of the preceding finding lines, including
their LF terminators. The verifier requires that record at EOF even when there are
zero findings. Verify the completed file before treating it as a usable report.
The digest checks stream integrity; independent authentication needs an external trust anchor.

Run `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --audit-export` with
the audit dependency installed. The synthetic drill compares all 20,000 findings
with the JSON report, closes a pipe mid-export and checks that its transaction
exits, then finalizes a capture on another connection during redelivery.
The running export stays byte-identical to the original. A fresh export sees
19,999 receipt findings and one posting discrepancy.

Set `EXPORT_BENCHMARK=1` for three alternating pairs of fresh Linux processes
writing to local files. At 128 rows per fetch, median peak client RSS was
30,096 KiB streaming and 64,716 KiB materializing the JSON. Median elapsed
time was 667 ms and 632 ms respectively. These figures include interpreter startup,
queries, encoding, commit and file writes; server memory, harness memory and
durable disk sync are outside the measurement. Slow consumers extend the snapshot
lifetime. Memory per fetch also depends on individual finding size.

[Experiment protocol](docs/audit-export-protocol.md) · [Parity and cancellation evidence](evidence/audit-export.json) · [Raw paired samples](evidence/audit-export-local-benchmark.json)

### Release an idle snapshot when an export reader stops

For pipes or slow destinations, choose a database idle budget for the NDJSON export:

```sh
python3 scripts/snapshot_audit.py --ndjson --fetch-size 128 --snapshot-idle-timeout-ms 5000 > audit.ndjson
python3 scripts/snapshot_audit.py --verify-ndjson < audit.ndjson
```

PostgreSQL times the idle interval between cursor operations inside the read-only
transaction. While the exporter is blocked writing a fetched batch, the server
can end the session and release the pinned snapshot. A stricter existing session
timeout takes precedence. Omitting the option uses the existing connection policy.
An active query and a reader that keeps fetching batches can exceed the idle budget
in total duration. Choose a budget that covers normal downstream pauses and the
time to consume an entire batch. A blocked exporter may remain alive until its
pipe drains or closes. On timeout, discard the partial file and start a fresh export.

Run `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --audit-stall`
on Linux with the audit dependency installed. The drill reads the first finding
through a 4 KiB OS pipe and keeps the read end open. A second connection samples
the exporter's transaction and pinned snapshot every 25 ms. Local PostgreSQL 16.2
first showed the snapshot released 604.1–613.6 ms after the first finding in
three runs with a 600 ms budget. Without the cap it still held the snapshot at
1,205.6 ms. After the pipe drained, all three capped exporters exited with an
error and their partial files failed verification. A fresh export and a paced
reader taking 2.22 s both reproduced the complete 20,000-finding reference.
The observations include polling and scheduling delay. The GitHub Actions
`stalled-export` artifact records the measurements from each hosted run.

[Local observations](evidence/stalled-export-local.json)

### Publish a verified audit file atomically

```sh
python3 scripts/snapshot_audit.py --ndjson --publish ./reports/current.ndjson
```

Use an existing, trusted directory on a local filesystem with atomic replacement
and directory fsync support. Each publisher streams into a unique mode-0600
temporary file in that directory, closes its read-only database snapshot, verifies
the file's completion trailer and SHA-256, fsyncs the file, replaces the named
destination, then fsyncs the directory. Success writes nothing to stdout. A
replacement carries the private staging file's permissions and ownership. Existing
readers keep their open inode. New opens see the last successful rename. An older
database snapshot can finish last and replace a newer export.

A failure before replacement leaves the last published file accessible and the
publisher cleans up its staging file on handled errors. SIGKILL or a system
crash can leave a private `.snapshot-audit-*.tmp` file. After confirming the
writer has exited, remove its abandoned file. A directory-sync failure returns
an error after replacement: the verified new file is visible and its survival
across a crash is uncertain. Successful fsync calls request persistence from
the operating system. The drill tests live process death and visibility; physical
power loss, network filesystems and object storage require separate validation.

Use `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --audit-publish`
on Linux. Set `TMPDIR` to an existing directory on the chosen filesystem.
The drill blocks the second audit query after staging has begun, terminates
a database backend, kills a publisher, and lets two concurrent publishers
finish in reverse snapshot order. The benchmark alternates three pairs of
verified publication and ordinary stdout redirection on 20,000 synthetic
findings. Redirection skips verification and fsync. The `atomic-publish` CI
artifact records the hosted runner's independent observations.

[Local publication measurements](evidence/atomic-publish-local.json)

### Publish only if the expected generation is still current

```sh
python3 scripts/snapshot_audit.py --ndjson --publish ./reports/current.ndjson --expect-generation missing
# Before starting work that depends on this report, remember its complete-file digest.
previous=$(sha256sum ./reports/current.ndjson | cut -d' ' -f1)
python3 scripts/snapshot_audit.py --ndjson --publish ./reports/current.ndjson --expect-generation "$previous"
```

The precondition uses the lowercase SHA-256 of **all file bytes, including the
trailer**. The trailer's internal digest covers only the finding lines. Use
`missing` to create the first report. Exit 0 means publication succeeded. Exit 3
means the expected content or absence no longer matched. A conflict preserves
the installed inode and removes the unpublished stage. Re-open the current
report and decide whether that version can be superseded before retrying.

Each writer verifies and syncs its private stage before taking an exclusive
advisory lock on the destination **directory inode**. All publishers from this
version, including unconditional ones, hold that lock through the expectation
check, rename and directory sync. Different destinations sharing one directory
also serialize this part of publication. Readers and database queries run
outside the lock. A conditional write hashes an existing regular file under
the lock; symlinks and other nonregular destinations are rejected. Linux releases
the lock on process exit, including SIGKILL. A killed process can leave a stage.

Generations identify content. Identical-byte replacements keep the same
generation and can both succeed. Restoring A after A→B also restores A's
digest. The precondition detects changed bytes at publication time; it does
not order database snapshots or count intervening writes. All writers must
honor the directory lock for serialization. Older binaries, direct writes and
renames by other programs can bypass it. These tests cover a trusted local
Linux filesystem, with no changes to the directory pathname during publication.

Run `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --audit-generation`
on Linux after installing the audit dependency. Set `TMPDIR` to exercise a
specific filesystem. The drill overlaps separate PostgreSQL snapshots, retries
stale preconditions, and uses a test-only pause immediately before rename in a
real publisher. A separate process confirms it holds the kernel lock before
SIGKILL. The workflow saves the results in the `generation-results` artifact.

[Local race and timing results](evidence/conditional-publish-local.json)

### Recover an outbox relay across two service instances

Build the app and install the audit dependency, then run the disposable drill:

```sh
mvn -q package
python3 -m pip install -r requirements-audit.txt
PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --relay-recovery
```

Two Spring Boot JVMs share one local PostgreSQL database in payment-lock mode.
The drill authorizes 240 payments for one merchant and 117 for a second merchant
through the HTTP API. Each successful authorization produces one outbox event.
Every final check compares operation, outbox and inbox IDs with the identifiers
returned by the API. The receiver and processor use the lab's simulated stores.

In the recovery case, the first worker deliberately loses an acknowledgement.
A database row lock then pauses both workers on a different event after the
inbox has committed but before the outbox can record its acknowledgement.
The drill confirms both SQL waits, kills the first JVM, releases the row lock
and drains the first tenant through the survivor. A disposable trigger counts
attempted inbox inserts, including conflicts on an existing event ID. The
second tenant is checked before its own drain runs.

The benchmark runs before the trigger is installed. Both JVMs remain warm.
It restores the same 240 primary event IDs between trials, warms up both modes,
then alternates three pairs of single- and dual-relay drains. Each dual round
starts one HTTP call per JVM. Wall time includes the final empty poll. Setup,
backlog resets and correctness checks are outside the timer. The service keeps
its existing batch size of 100. Workload size, the shared host and simulated
downstream latency limit how far these timings generalize.

[Local relay observations](evidence/relay-recovery-local.json) ·
[Two-instance relay milestone](https://github.com/Karan240997/payment-lifecycle-service/issues/24)

On local PostgreSQL 16.2, the recovery run recorded 242 delivery attempts for
240 primary events, with exactly 240 inbox effects and 240 acknowledgements.
All 117 peer events remained pending until their own relay ran. On the same
240-event backlog, median drain time was 68.77 ms with one worker and 209.92 ms
with two. The two-worker run issued eight HTTP calls versus four per single
run. These timings measure the current overlapping batch selection and shared
database under this fixture; they do not establish a throughput advantage.

### Compare bounded PostgreSQL relay leases

The existing overlap strategy remains the default. To enable leases, run the
PostgreSQL-backed service with `--payments.relay-mode=LEASED`. Each relay call
selects up to 100 pending events for its merchant in event-ID order, skips
rows locked by another claim transaction, assigns a fresh UUID, and commits
before contacting the receiving inbox. The lease expires on PostgreSQL's clock.
`--payments.relay-lease-ms=30000` is the default duration. A claim has no
heartbeat or renewal. A later relay call may claim expired events with a new
token. The HTTP relay remains caller-driven: when all pending events have live
claims, a zero-ack response is an idle poll and the caller must poll again
after expiry if a worker died.

The inbox commits independently and deduplicates by event ID. Acknowledgement
locks the outbox row, checks its token and expiry against database time, and
clears the lease when it succeeds. A worker that loses ownership stops its
batch on the first rejected acknowledgement. It can still reach the sink
before learning it lost ownership, so duplicate delivery attempts are expected.
The default relay from this version skips live leases; the experiment uses
one configured strategy at a time. Existing outbox rows start without a lease
through an additive schema migration. Old binaries that ignore lease columns
should be drained before enabling leases.

```sh
mvn -q package
python3 -m pip install -r requirements-audit.txt
PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --relay-leases
```

Four JVMs serve two strategies against one disposable PostgreSQL database in
payment-lock mode. For 240 and 960 HTTP-created payment events, the drill warms
every configuration and runs three matched blocks with rotating order. Each
configuration drains the same event IDs with one worker or two, including the
final empty poll. All timed paths have the same receiver-side attempt counter;
an additional observer records lease writes. A second connection samples lock
waiters every 25 ms. Samples can miss short waits; they do not measure total
time blocked. The processor and downstream inbox are lab simulations on the
same host. The drill also kills a JVM immediately after claim and again after
one sink commit, then lets a delayed old owner return during a replacement
claim. Each recovery checks outbox and inbox IDs and preserves the peer tenant's
117 pending events until its explicit drain. After SIGKILL, PostgreSQL can still
finish an acknowledgement it had already received. The drill observes its
commit status before retrying and checks the remaining redeliveries against
that observed outcome.

[Local paired trials and fault evidence](evidence/relay-leases-local.json)

Local PostgreSQL 16.2 median wall times in milliseconds (three trials):

| Events | Overlap, one worker | Leased, one worker | Overlap, two workers | Leased, two workers |
| ---: | ---: | ---: | ---: | ---: |
| 240 | 117.42 | 156.51 | 153.07 | 144.01 |
| 960 | 335.18 | 490.09 | 421.74 | 318.19 |

At 960 events, median two-worker sink attempts fell from 1,918 to 960 with
leases. Single-worker elapsed time increased at both sizes. The default stays
on overlap given that tradeoff, three trials per configuration, and the
same-host synthetic sink. In the nine-event stale-owner drill, the returning
worker acknowledged zero events and the replacement acknowledged all nine.

### Keep slow sink calls inside a fixed relay lease

For a PostgreSQL service using `--payments.relay-mode=LEASED`, set
`--payments.relay-claim-size=4` to acquire at most four events in one call.
The allowed range is 1–100, with 100 as the default. The claim size applies
only to leased relay calls. Take more batches by polling the same endpoint.
The tradeoff is more HTTP calls and claim transactions for a shorter queue
of sink calls behind each database-clock deadline.

Each batch gets one token and one fixed expiry. No worker can extend the
deadline. After a crash, the extra time until an abandoned row becomes
eligible is at most the remainder of its configured lease. The next polling
interval, database work and sink latency add to time until acknowledgement.
A worker whose individual sink call outlasts the lease can still deliver an
effect, then fail its acknowledgement. The successor may redeliver using
the same inbox deduplication key.

```sh
mvn -q package
python3 -m pip install -r requirements-audit.txt
PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --relay-slow-sink
```

The drill warms both claim sizes and runs three alternating pairs using
identical sets of 32 synthetic payment events, a 400 ms lease, and an injected
35 ms delay on every attempted inbox insert. A database observer records each
event's committed invocation count, expired reclaims and acknowledgement
update timestamp. Per-event acknowledgement lag starts at the database
timestamp before the first drain request; drain time is measured independently
by the HTTP client. The observer and same-host PostgreSQL sleep are active for
both modes. An external sink can have variable latency and independent failure
modes.

Separate four-event cases use a two-second lease. One JVM is killed before
sink commit and a second case resumes a stalled live worker after a new token
is installed. Each case verifies the final event IDs and keeps the peer
merchant's 11 events pending until its own drain. The hosted workflow stores
its raw observations in the `relay-slow-sink` artifact.

Local PostgreSQL 16.2 medians across three paired runs were:

| Claim cap | HTTP calls | Attempted inserts | Expired row reclaims | p95 acknowledgement lag | Drain time |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 4 | 35 | 36 | 1,295.74 ms | 1,333.93 ms |
| 4 | 8 | 32 | 0 | 1,228.83 ms | 1,267.59 ms |

Each run produced 32 unique effects. A row can be reclaimed multiple times
while waiting behind other events; reclaim count includes those rows even
before their first sink attempt. The smaller cap doubled HTTP requests here.
After SIGKILL, 1,920.89 ms remained on the fault lease. The first replacement
claim was observed 8.84 ms after database expiry. The stalled owner
acknowledged zero and its replacement acknowledged all four events.

[Local observations, including per-event timings](evidence/relay-slow-sink-local.json)

### Replay a merchant settlement projection

The opt-in downstream consumer accepts NDJSON events from a trusted synthetic
feed. Each record contains exactly six fields:

```json
{"merchant":"demo-merchant","event_id":"capture-1","payment":"p1","currency":"USD","kind":"capture","minor":450}
```

```sh
python3 scripts/settlement_projection.py accept --db settlement.db --merchant demo-merchant < events.ndjson
python3 scripts/settlement_projection.py apply --db settlement.db --merchant demo-merchant
python3 scripts/settlement_projection.py show --db settlement.db --merchant demo-merchant
python3 scripts/settlement_projection.py totals --db settlement.db --merchant demo-merchant
python3 scripts/settlement_projection.py rebuild --db settlement.db --merchant demo-merchant
```

The lab supports USD and EUR integer minor units. Authorization establishes a
zero settlement row. Capture adds to captured, refund adds to refunded, and
net is captured minus refunded for each merchant, payment and currency. Delivery
is unordered: a refund arriving first may produce a negative interim net.
Final balances assume complete delivery of committed operations. A duplicate
merchant/event ID must match its original payload. Conflicts, invalid fields
and arithmetic overflow roll back the affected transaction.

Acceptance commits an immutable event payload to a SQLite journal before
projection. Apply updates balances and consumption markers in one write
transaction. Rebuild discards and recreates only that merchant's projected
rows from the journal in one transaction. SQLite serializes writers and
the caller supplies tenant scope; this standalone CLI assumes a trusted local
database. The event source for the drill is PostgreSQL's committed operations
joined to the outbox. The oracle independently records HTTP requests and their
successful returned operation IDs.

Run `mvn -q package`, install `requirements-audit.txt`, then use
`PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --settlement-projection`.
The drill replays three shuffle seeds, checks a refund-first interim balance,
kills a separate process after durable acceptance inside the projection
transaction, and verifies recovery, duplicate replay and rebuild. Timings
cover local SQLite ingestion plus apply, or a separate merchant rebuild.
They exclude HTTP fixture creation, PostgreSQL reads and oracle checks.

[Local replay measurements and currency totals](evidence/settlement-projection-local.json)

### Restart an immutable settlement feed

Use `replay` to accept up to a configured number of records per SQLite
transaction. Each event and its next byte offset commit together. After a
restart the reader seeks to the last committed boundary. Exact redeliveries
are accepted as duplicates. A conflict rolls back its whole batch. Run
`apply` separately to update balances from the journal.

```sh
python3 scripts/settlement_projection.py replay --db settlement.db --merchant demo-merchant --feed events.ndjson --batch-size 128 --max-batches 2
python3 scripts/settlement_projection.py replay --db settlement.db --merchant demo-merchant --feed events.ndjson --batch-size 128
python3 scripts/settlement_projection.py apply --db settlement.db --merchant demo-merchant
python3 -m unittest discover -s scripts -p test_checkpoint.py -v
python3 scripts/checkpoint_drill.py
```

Supply a trusted immutable regular file on a local Linux filesystem, with one
UTF-8 JSON object per LF-terminated line and a 1 MiB limit including LF.
The checkpoint key uses the merchant and absolute path. Device, inode, size,
mtime_ns and ctime_ns must match on each batch. Changed, truncated or replaced
files at that path stop the run. File identity relies on the filesystem
metadata and immutability contract; there is no content hash. Publish a new
feed at a new path. Appending to an active feed is unsupported.
Concurrent workers on the same SQLite database read the latest checkpoint
under a write transaction. The journal and database grow on disk.

The Linux drill SIGKILLs a separate interpreter just before and just after
the middle batch commits. It counts decoded records, compares payment and
currency totals with a fresh full acceptance, and verifies a peer merchant.
Elapsed time covers opening SQLite and replaying the remaining feed, excluding
fixture generation, projection and result comparison. Peak RSS is the worker
process high-water mark. Disk and SQLite cache effects influence elapsed time.
Byte read-ahead by the kernel or buffered I/O is outside the decoded-record count.

[Local observations](evidence/checkpoint-local.json)

### Verify every segment in a merchant settlement generation

The manifest consumer accepts a trusted producer's ordered list of segment files.
Each manifest contains a merchant, a generation identifier, and a nonempty
`segments` array. For each entry supply `file` (a unique basename beside the
manifest), `records` (delivery count, including duplicates), and `sha256`
(lowercase hex over the exact bytes including LF). An empty segment has a
zero count and the SHA-256 of empty input. For example:

```json
{"merchant":"demo-merchant","generation":"close-001","segments":[{"file":"part-01.ndjson","records":0,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}]}
```

```sh
python3 scripts/settlement_manifest.py --db settlement.db --merchant demo-merchant --manifest manifest.json
python3 scripts/settlement_projection.py apply --db settlement.db --merchant demo-merchant
python3 -m unittest discover -s scripts -p test_manifest.py -v
python3 scripts/manifest_drill.py
```

The first attempt pins the canonical manifest digest for that merchant and
generation, even when the first segment is missing. A reordered or revised
manifest for the same key fails. A missing segment returns exit 2, its
filename and the durable verified prefix. Supply the missing file and rerun
the same command. Invalid content, counts, merchant or conflicting event IDs
fail the current segment and preserve earlier commits. Each segment uses
one SQLite write transaction, including its journal writes and progress
advance. Concurrent workers serialize at segment boundaries. Larger segments
increase writer lock time and rollback cost.

A successful response with `complete=true` certifies acceptance of every
listed segment. A retry skips segments previously verified; it also works
after those files have been archived. Read the durable `verified_deliveries`
for the generation and `accepted_this_run` for new unique journal rows in this
invocation. Merchant projections include all previously accepted events and
may be updated while a generation is partial. Run `apply` after completion
when the caller requires a complete generation before updating balances.

Use immutable regular files in a trusted local Linux directory. The consumer
hashes the same bytes it decodes and refuses symlink input files. SHA-256
checks bytes against the producer-supplied manifest. Verification depends on
the producer correctly enumerating every expected segment. The manifest is
unsigned.

[Local gap, retry and full-replay comparison](evidence/manifest-local.json).
Timings cover in-process verification, journal writes and SQLite commits.
Fixture creation, balance projection and oracle comparison are outside the
timed interval.

### Publish a generation settlement statement

After the manifest consumer accepts the last segment, publish the generation's
statement to SQLite and write its canonical JSON envelope to stdout:

```sh
python3 scripts/settlement_statement.py --db settlement.db --merchant demo-merchant --manifest manifest.json
python3 -m unittest discover -s scripts -v
python3 scripts/statement_drill.py
```

The statement identifies the merchant, generation and pinned manifest hash.
For each currency it records the distinct event count and captured, refunded
and net integer minor units. Authorization events count as events with zero
settlement movement. Duplicate deliveries within one generation count once
toward amounts. If two generations declare the same event, each statement
includes that event once. The cumulative merchant journal counts it once
overall, so summing overlapping statements can double-count it.

SQLite commits membership with segment acceptance. Publication requires every
segment in the pinned manifest and atomically stores the envelope before
returning it. Retries with the matching manifest return the stored bytes.
The envelope SHA-256 covers the UTF-8 JSON of its `statement` member, with
sorted keys, ASCII escapes, compact separators and no trailing newline.
The entire output envelope ends with one LF. This digest verifies integrity
against a known hash. The trusted local database is the publication boundary.

For generations accepted by the older consumer, the first publication needs
the original files for previously accepted segments lacking membership data.
It verifies their counts, byte hashes and journal receipts in the publication
transaction. Missing or invalid inputs leave publication pending. Restore
the matching files and retry. For segments accepted by the current version,
membership survives archival of the segment files. Keep the trusted manifest
for retrieval. Currency sums must fit SQLite signed 64-bit integers.

The Linux drill interleaves overlapping generations and a peer merchant,
compares each statement with a separate in-memory calculation, then SIGKILLs
a publisher before and after commit. Each timing covers a local SQLite call
including manifest checks. Fixture creation, acceptance and correctness
checks run outside the timed interval.
[Raw local observations](evidence/statement-local.json)

## Export a consistent PostgreSQL settlement snapshot

The producer opens a read-only repeatable-read transaction, pins its MVCC
snapshot, then streams one merchant's succeeded operations in operation-ID
order (C collation). Each operation must have its matching outbox ID. Records
carry that ID, payment, merchant, operation kind, currency and integer minor
units. Authorizations count as events. Only captures and refunds affect net
settlement. A named cursor bounds each fetch to the chosen segment size.

Using the service's database with standard PostgreSQL connection environment
variables, install the pinned driver and export into a trusted local directory:

```bash
python3 -m pip install -r requirements-audit.txt
python3 scripts/settlement_export.py --directory export-opening --merchant demo-merchant --generation opening --segment-rows 256
python3 scripts/settlement_manifest.py --db settlement.db --merchant demo-merchant --manifest export-opening/manifest.json
python3 scripts/settlement_statement.py --db settlement.db --merchant demo-merchant --manifest export-opening/manifest.json
```

Segments are content-addressed within the directory. The final hard link
publishes the manifest without overwriting an existing one. Reuse the completed
files for replay. A failed exporter can leave unreachable stage files and
segments. A fresh attempt pins a new snapshot and publishes only its own list.
Use a fresh directory and generation identifier for each intended statement.
The directory must support same-filesystem hard links. This demonstrates process
termination on a trusted local host. Durability through power loss would
require additional file and directory synchronization. Long exports retain a
database snapshot until segment enumeration finishes.

Build the Java service with `mvn -B package`, install the driver above, then run
`PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --settlement-export`.
The drill compares every exported record and the resulting currency totals
with successful HTTP requests to two service instances. It pauses a pinned
reader while writers commit another payment, replays completed files and kills
a publisher immediately before manifest publication. Hosted CI retains the
per-size counts and timing in the `settlement-export` artifact. The opening
wall time includes worker startup and deliberate HTTP work during the pause.

### Reconcile opening and closing settlement statements

Supply both full manifests and the canonical manifest digests from the two
trusted statements. The bridge replays every segment into a temporary SQLite
journal, validates duplicate payloads and checks that every opening ID still
exists in the closing generation. It returns sorted added operation IDs and
opening, change and closing figures per currency in integer minor units.

```sh
python3 scripts/settlement_bridge.py --merchant demo-merchant \
  --opening opening/manifest.json --opening-pin "$OPENING_PIN" \
  --closing closing/manifest.json --closing-pin "$CLOSING_PIN"
PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --settlement-bridge
```

The caller supplies chronological order and trusted pins. The input generations
are distinct and must retain all segments. The algorithm reads both full feeds,
uses local temporary disk proportional to their membership, and returns every
added ID in memory. The two-instance drill checks the result against successful
HTTP operations, including a pending capture finalized by the other instance.
CI archives per-currency bridges, scanned rows, added IDs and the full local
bridge-call duration in `settlement-bridge`. The timed interval excludes HTTP
workload generation, snapshot export and original statement publication.

### Query a published pair after archiving segments

Run the same manifest pair and pin arguments from the preceding example with
`python3 scripts/indexed_bridge.py --db settlement.db --merchant demo-merchant ...`.
The database must contain both published statements, all segment coverage markers
and accepted event membership. A read-only transaction checks pins, statement
contents, coverage ordinals and membership counts, then probes the membership
primary key to find lost or added operations. It uses amounts from the verified
published statements. The caller trusts the local acceptance database, which
enforces immutable event payloads at ingestion. Retain the two manifest files.
Raw segments can be archived once acceptance is complete. Use full replay to
audit the source bytes independently. A historical generation missing coverage
requires recovery of its membership before using this reader.

Run `python3 scripts/indexed_bridge_drill.py` to compare six alternating pairs
per size. In the [local observations](evidence/indexed-bridge-local.json), the
4,096-to-4,100 event comparison returned the same four added IDs and currency
changes in every trial. Median read time was 7.575 ms from accepted membership
and 169.605 ms for full replay. First-time acceptance and statement publication
took 133.718 ms. The indexed read requires both manifest descriptors and zero
source segment bytes. Replay reads 921,769 segment bytes. Both methods inspect
membership across both generations, including rows with no changes. The measures
cover one host with uncontrolled OS caches. Physical database page reads and
production concurrency remain unmeasured. [Protocol](docs/indexed-bridge-protocol.md)

### Review three successive PostgreSQL settlements

With the built service JAR and the Python requirements for the PostgreSQL audit,
run `PG_BIN=/path/to/postgres/bin bash scripts/postgres-drill.sh --three-statements`.
Two service instances process synthetic main and peer merchant operations. The
first interval includes a previously pending capture recovered by the peer JVM.
The drill compares both adjacent intervals and the full span to the successful
HTTP calls and full segment replay. It then moves all source segments to an
archive and checks each indexed result three more times. All three original
statement documents must remain byte-identical.

The CI artifact `three-statements` includes descriptor pins, PostgreSQL
snapshot identifiers, recovered operation IDs, per-currency amounts, and
separate export, acceptance/publication, replay and indexed-read measurements.
The three generations describe controlled operation boundaries on a single
disposable host with a trusted acceptance database and uncontrolled caches.
[Experiment protocol](docs/three-statement-protocol.md)

### Measure capture latency during snapshot export

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --export-foreground`
after building the service JAR and installing the PostgreSQL audit requirements.
The drill releases four HTTP workers when the overlapping export pins its snapshot.
Matched control arms finish the export before releasing those workers. Each arm
checks the two busy-merchant statements and operation-ID bridge against HTTP
results. The CI artifact `export-foreground` includes raw latencies, measured
overlap counts and paired p95 ratios. With 16 calls per arm, nearest-rank p95
and p99 are both the slowest call. [Protocol](docs/export-foreground-protocol.md)

### Comparing export segment sizes under a longer capture workload

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --export-batching`
after building the jar and installing `requirements-audit.txt`. Six blocks compare
one-row segments, 64-row segments and a control with no concurrent export. Each
arm measures 128 captures through two service instances. The CI artifact
`export-batching` includes per-request latencies and real overlap, statement
bridges, segment bytes and all block ratios. See the
[frozen protocol](docs/foreground-batching-protocol.md) for the decision rule
and interpretation of small per-merchant tails.

### Foreground latency during repeated settlement exports

Build the service JAR, install the audit requirements, and run
`PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --sustained-export`.
The command runs eight real PostgreSQL-backed workload arms across two service
instances. Each treatment publishes eight snapshots while four foreground
workers capture payments. Independent controls use the same elapsed-time
windows during analysis. Inspect `comparisons` for the matched request counts,
duty cycle and supported latency estimates. The CI artifact `sustained-export`
retains the individual HTTP request intervals, verified statement digests and
publication measurements. [Study protocol](docs/sustained-export-protocol.md)

### Which requests start inside a settlement export?

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --request-start`
after the usual build and audit setup. An independent eight-export pilot calibrates
a back-to-back publication count. Four matched blocks compare requests starting
inside pin-to-publication intervals with requests overlapping those intervals in
a fixed 300 ms horizon. Each raw record includes the per-merchant counts, request
membership, duration, duty and counts outside each group (whole minus group).
[Protocol](docs/request-start-protocol.md). GitHub Actions archives the raw JSON
as `request-start`.

### Size the observation window from an independent arrival-rate pilot

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --arrival-rate`
after building the JAR and installing the audit dependencies. Calibration measures
foreground start rates on separate merchants and export duty on 16 snapshots.
Four fresh matched blocks use the resulting fixed horizon, capture count and
export count. Compare predicted and realized block support, whole-arm latency,
start-window latency and per-merchant counts in the `arrival-rate` CI artifact.
[Protocol](docs/arrival-rate-protocol.md)

### Does replenishing each merchant sustain the observation window?

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --duration-control`
after the normal build and audit setup. The fixed and duration-controlled arms use
two workers per merchant with IDs authorized before timing. The raw CI artifact
records lane caps, starts and completions per second, merchant-level support,
and window and whole-arm p95 for each matched pair.
[Protocol](docs/duration-control-protocol.md)

### What happens at a matched offered capture rate?

Build the JAR, install the audit dependencies, and run
`PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --fixed-offered-rate`.
An independent two-second pilot chooses a common merchant rate. Four six-second
arms alternate export/control order across two service instances. Each merchant
has two staggered workers, one preauthorized payment per slot and no retry.
A worker skips a slot after one lane interval of lateness or at the horizon.
The JSON artifact records every deadline, skip, actual request timing and event
ID, per-lane rates, both closes, and intermediate export checks. Merchant p95
comparisons require 40 exposed starts on each side and both lanes covering their
first and last scheduled slots. See issue #58 for the prespecified pilot rule.

### Can the export train cover the scheduled horizon?

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --export-budget`
after the usual build and Python dependency setup. A separate 32-export pilot
at the calibrated foreground rate estimates mean export cycle time and pinned
snapshot duty. Two fresh paired trials use a budget of 1.5 times the estimated
six-second export count, bounded to 32–2,048. The `export-budget` CI artifact
contains both pilots, raw slots, reconciled snapshots, forecast and observed
merchant support, and flags for early exhaustion. The end of the export train
and the fraction of time inside snapshot windows are separate measurements.

### Do support forecasts transfer across merchant loads?

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --held-out-rates`
after building the service and installing the audit dependencies. One rate pilot
sets low, baseline and high arrival schedules. Each has its own 32-export pilot.
All three budgets and forecasts are frozen before six held-out paired blocks.
The second round reverses profile and arm order. In the `held-out-rates` CI
artifact, each merchant's `checks` include observed minus predicted starts,
count and lane-boundary eligibility, missed boundary slots, and observed rates.
The same artifact retains the source slots, snapshots and verified closes.

### How reliable is a forecast near 40 exposed starts?

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --threshold-rates`
after the usual service build and Python dependency setup. A separate 32-export
pilot at 16 starts/s per merchant sets the export budget and estimates exposure
over an even grid of offered rates. Two adjacent rates bracket the exported
merchant's predicted 40-start cutoff when the grid permits. Four paired blocks
per rate alternate arm order on fresh merchants. The `threshold-rates` artifact
retains every candidate forecast, merchant offsets, raw observations, slot misses,
and confusion counts for both the count gate and final latency eligibility.

### When should a 40-start forecast abstain?

Run `PG_BIN=/path/to/postgresql/bin bash scripts/postgres-drill.sh --pilot-band`
after building the service and installing the audit dependencies. Three fresh
six-second pilots estimate the count at each held-out offered rate. Pilot one
fixes the point forecast, rates and export budget. The range rule abstains
when pilots disagree on eligibility. The `pilot-band` artifact retains the
three pilot records, frozen predictions, raw trial arms and separate count-only
and boundary-aware decisions. Its scores give coverage, conditional accuracy
and correct predictions across all pairs, including abstentions in the denominator.

The same `--pilot-band` run also evaluates a preregistered two-start margin.
The buffered rule predicts eligible only when all three counts exceed 42 and
ineligible only when all three fall below 38. Otherwise it abstains. Read
`comparison.scores.final` for positive, negative, wrong and abstained decisions
on identical merchant pairs. `extra_abstentions` counts correct and incorrect
range-rule decisions withheld by the buffer. The report separately counts
pairs with sufficient observations that failed a lane-boundary check.

### Replay an archived eligibility report

Extract `pilot-band.json` from the workflow artifact. Run
`python3 scripts/replay_report.py pilot-band.json` using the Python standard
library. Replay returns the input SHA-256, schema version and verified counts.
It recomputes point and range decisions from pilot snapshots and scheduled
requests. Version 2 also checks the two-start buffer. Unmarked historical
reports are recognized by their model set. A mismatch exits nonzero.
The verifier accepts one raw JSON file up to 32 MiB and the published six-second,
four-round protocol. It checks decision consistency within the artifact;
the live PostgreSQL drill performs the original settlement integrity checks.
Run `python3 scripts/challenge_replay.py pilot-band.json` to repeat four
isolated corruption regressions without modifying the artifact.
