# Recovery when two receipt amounts trade places

A processor committed two synthetic captures of 250 and 350 USD minor units, but neither response reached finalization. The fixture then swapped the two stored receipt amounts. Their IDs and original request fingerprints stayed unchanged. Counting receipts or summing their amounts still gives two captures totaling 600.

| PostgreSQL 16.2 observation | Original recovery | With the receipt check |
| --- | --- | --- |
| Explicit recovery of the first operation and same-key retry of the second | Both returned HTTP 200 | Both returned HTTP 502 |
| State before repair | Captured 600, held 0, four capture postings | Captured 0, held 600, zero capture postings |
| After fixture repair and retry of both original IDs | Already finalized | Captured 600, held 0, four capture postings, zero ledger audit errors |

Both lock strategies produced the same results in separate process runs. The control used main at `b189cdc`. The bad state was deliberately injected into a local processor simulator. No external processor failure rate or latency is estimated here.

## Reproduce

With JDK 21, Maven and a local PostgreSQL 16 installation:

```sh
mvn -q package
for mode in MERCHANT PAYMENT; do
  PAYMENTS_LOCK_MODE="$mode" PG_BIN=/usr/lib/postgresql/16/bin bash scripts/postgres-drill.sh --receipt-drift
done
```

Each command starts a private disposable PostgreSQL instance and a Spring Boot HTTP service. It asserts that a current reservation and an existing processor receipt agree on the ID, original intent fingerprint and amount before collection, ledger postings and capture outbox events may advance. The service leaves the conflicting receipts intact. It only repeats finalization after the fixture operator restores the independently known values. The three pending outbox rows at the end are the authorization and two successful captures waiting for relay.

**Operator boundary.** A 502 here requires independent reconciliation. An immediate retry encounters the same conflicting evidence. The check covers recovery of pending operations and does not periodically rescan previously finalized receipts. It assumes an authoritative receipt remains stable between validation and local finalization.
