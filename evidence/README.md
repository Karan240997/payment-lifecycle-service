# Reproduced release evidence

Code under test: `24a433d` (initial release implementation).
Linux x86-64, OpenJDK 21.0.13.1, Apache Maven 3.9.11, Spring Boot 3.5.10.
The deterministic scenario is specified in [the incident drill](../docs/incident.md)
and executed by [the HTTP harness](../scripts/drill.py). No throughput or latency
claim is made. Random operation IDs are deliberately omitted from JSON output;
the harness verifies the original ID is reused before recording that outcome.

- [H2 file store](http-drill-h2.json), with writes flushed at commit.
- [PostgreSQL 16.11 disposable local process](http-drill-postgres16.json).
  The two JSON reports match byte for byte.
- [JUnit summary](junit-summary.txt) includes 100 same-key concurrent calls
  and races for competing capture and refund requests.
- The live local console passed the full checkout path in Chromium
  158.0.8127.0 at 1280 × 800 and 390 × 844 without layout overflow or runtime
  errors. The browser smoke did not exercise touch hardware or other engines.

The processor and relay sink are simulations with independent transaction
boundaries. The real artifacts are the JVM process, HTTP exchange, JDBC
transactions, physical restarts, and database-side reconciliation.

## Two-instance merchant-lock control

[Raw measurements](two-instance-baseline.json) are from the [successful PostgreSQL CI run](https://github.com/Karan240997/payment-lifecycle-service/actions/runs/46385148548) at `cb473b4`. GitHub artifact `15359684698` had archive SHA-256 `4065a5dc7e2ad2bae095385459937d5feba22d1e9255fede1649cd776b19f442`. A four-logical-CPU hosted runner running PostgreSQL 16.16 processed 192 mixed capture/replay/refund requests at 57.59 requests/s. End-to-end client p95 was 392.012 ms and p99 was 443.752 ms. Nineteen samples observed lock waiters, with at most nine at once. In the separate failover and integrity checks, 100 same-key capture requests returned one ID, and killing one JVM left 198 finalized operations, zero unbalanced operations and zero pending outbox events after recovery. This is one synthetic control run. See [experiment design](../docs/two-instance-baseline.md) for the request mix and sampling limits.

## Five-pair lock comparison

[Raw hosted run](lock-comparison.json) from [GitHub Actions 46580442644](https://github.com/Karan240997/payment-lifecycle-service/actions/runs/46580442644), code `3e8064ebac1dbfc0233514a5bc0180d885326d7d`. Archive 15454662384 SHA-256 `9decce55fa8d799aff4e0a5b2cabd80bb4067e8b5bbfe33b0ebe844c8012bc42`. The JSON was extracted directly from that verified archive. It includes all 3,840 client latency samples, raw PostgreSQL waiter samples and five deadlock traces. [Decision and profile medians](../docs/payment-lock-comparison.md).
