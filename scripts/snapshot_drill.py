"""Replay a committed capture between two audit checks on a disposable database."""
import json
import os
from statistics import median
from time import perf_counter

import psycopg
from psycopg.rows import dict_row

from snapshot_audit import CHECKS, ROOT, audit, iter_checks, snapshot

SEED = """
INSERT INTO payments(merchant,id,currency,authorized,capture_held)
SELECT 'demo-merchant','p'||i,'USD',1000,CASE WHEN i=1 THEN 80 ELSE 0 END
FROM generate_series(1,1000) i;
INSERT INTO operations
SELECT 'a'||id,merchant,id,'authorize',id,repeat('a',64),currency,authorized,'SUCCEEDED'
FROM payments;
INSERT INTO processor_effects SELECT id,fingerprint,minor FROM operations;
INSERT INTO operations VALUES ('c','demo-merchant','p1','capture','capture-1',repeat('b',64),'USD',80,'PENDING');
"""
FINALIZE = """
UPDATE operations SET operation_state='SUCCEEDED' WHERE id='c';
UPDATE payments SET captured=80,capture_held=0 WHERE id='p1';
INSERT INTO processor_effects SELECT id,fingerprint,minor FROM operations WHERE id='c';
INSERT INTO ledger VALUES ('c',1,'USD','PROCESSOR_CLEARING',80),
                          ('c',2,'USD','WRONG_ACCOUNT',-80);
"""
EXPECTED = {"operation_id": "c", "line": 2, "finding": "mismatch",
            "expected_account": "MERCHANT_PAYABLE", "actual_account": "WRONG_ACCOUNT",
            "expected_currency": "USD", "actual_currency": "USD",
            "expected_minor": -80, "actual_minor": -80}


def state(reader):
    return list(reader.execute("""
        SELECT o.operation_state,p.captured,p.capture_held FROM operations o
        JOIN payments p ON (p.merchant,p.id)=(o.merchant,o.payment) WHERE o.id='c'
    """).fetchone())


ORPHAN = {"operation_id": "unlinked", "finding": "orphan_receipt", "intended_minor": None,
          "receipt_minor": 17, "fingerprint_mismatch": None}


def verify(reader, name, result, expected):
    with reader.cursor(row_factory=dict_row) as cursor:
        rows = cursor.execute((ROOT / 'sql' / CHECKS[name]).read_text()).fetchall()
    if rows != expected or result['findings'] != rows:
        raise AssertionError((name, expected, rows, result))
    return len(rows)


def reopened():
    with snapshot() as reader:
        observed = state(reader)
        counts = {name: verify(reader, name, result, [EXPECTED] if name == 'postings' else [])
                  for name, result in iter_checks(reader)}
    if observed != ['SUCCEEDED', 80, 0]:
        raise AssertionError(observed)
    return {"state": observed, "findings": counts}


def experiment(isolation, initialize=False, orphan=False):
    # Both sessions are open concurrently. A successful writer commit is the
    # barrier between calling next() for the first and second audit query.
    with psycopg.connect(autocommit=True) as writer, snapshot() as reader:
        if initialize:
            if writer.execute("SELECT count(*) FROM pg_tables WHERE schemaname=current_schema()").fetchone()[0]:
                raise RuntimeError("Snapshot drill requires an empty disposable schema")
            writer.execute((ROOT / 'src/main/resources/schema.sql').read_text())
        writer.execute("TRUNCATE payments,operations,processor_effects,ledger,outbox,inbox")
        writer.execute(SEED)
        if orphan:
            writer.execute("INSERT INTO processor_effects VALUES ('unlinked',repeat('a',64),17)")
        reader.isolation_level = isolation
        before = state(reader)
        results = iter_checks(reader)
        name, result = next(results)
        if name != 'receipts':
            raise AssertionError(name)
        counts = {name: verify(reader, name, result, [ORPHAN] if orphan else [])}
        with writer.transaction():
            writer.execute(FINALIZE)
            if orphan:
                writer.execute("DELETE FROM processor_effects WHERE id='unlinked'")
        after = state(reader)
        sees_commit = isolation == psycopg.IsolationLevel.READ_COMMITTED
        for name, result in results:
            expected = [EXPECTED] if name == 'postings' and sees_commit else []
            counts[name] = verify(reader, name, result, expected)
        if before != ['PENDING', 0, 80] or after != (['SUCCEEDED', 80, 0] if sees_commit else before):
            raise AssertionError((before, after))
    return {"before_commit": before, "after_commit": after, "findings": counts}


def main():
    # postgres-drill.sh configures a newly initialized, disposable cluster.
    if os.environ.get("SNAPSHOT_DRILL_DISPOSABLE") != "1":
        raise SystemExit("Run via scripts/postgres-drill.sh --audit-snapshot")
    rr = psycopg.IsolationLevel.REPEATABLE_READ
    rc = psycopg.IsolationLevel.READ_COMMITTED
    repeatable = experiment(rr, initialize=True)
    new_snapshot = reopened()
    control = experiment(rc)
    before_only = experiment(rr, orphan=True)["findings"]
    after_only = reopened()["findings"]
    impossible = experiment(rc, orphan=True)["findings"]
    report = audit()
    if not report["read_only"] or report["isolation"] != "repeatable read":
        raise AssertionError(report)
    if any(check["findings"] != ([EXPECTED] if name == 'postings' else [])
           for name, check in report["checks"].items()):
        raise AssertionError(report)
    evidence = {"repeatable_read": repeatable, "new_snapshot": new_snapshot,
                "read_committed_control": control, "posting_discrepancy": EXPECTED,
                "split_report": {"repeatable_read": before_only, "new_snapshot": after_only,
                                 "read_committed": impossible}}
    if os.environ.get("SNAPSHOT_BENCHMARK") == "1":
        samples = []
        for _ in range(7):
            start = perf_counter()
            audit()
            samples.append(round((perf_counter()-start)*1000,3))
        evidence.update(postgresql=report["postgresql"], warm_report_ms=samples, median_ms=median(samples))
    print(json.dumps(evidence, indent=2))


if __name__ == '__main__':
    main()
