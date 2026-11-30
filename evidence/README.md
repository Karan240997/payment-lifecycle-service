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
