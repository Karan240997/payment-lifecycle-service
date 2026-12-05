"""Check finalized-operation reconciliation on an isolated PostgreSQL fixture."""
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def main():
    schema = (ROOT / "src/main/resources/schema.sql").read_text()
    audit = (ROOT / "sql/reconcile_finalized_receipts.sql").read_text().rstrip().removesuffix(";")
    # One transaction owns the synthetic schema and rolls it back on exit.
    fixture = """
        CREATE SCHEMA receipt_audit_fixture;
        SET LOCAL search_path TO receipt_audit_fixture;
    """
    seed = """
        INSERT INTO payments(merchant,id,currency,authorized,captured,capture_held)
        VALUES ('demo-merchant','demo','USD',50005003,50005000,3);
        INSERT INTO operations
        SELECT 'capture-' || i,'demo-merchant','demo','capture','k-' || i,
               repeat(md5(i::text),2),'USD',i,'SUCCEEDED'
        FROM generate_series(1,10000) i;
        INSERT INTO operations VALUES
        ('pending-before','demo-merchant','demo','capture','before',repeat('a',64),'USD',1,'PENDING'),
        ('pending-after','demo-merchant','demo','capture','after',repeat('b',64),'USD',2,'PENDING');
        INSERT INTO processor_effects SELECT id,fingerprint,minor FROM operations WHERE id<>'pending-before';
        ANALYZE operations;
        ANALYZE processor_effects;
    """
    baseline = "SELECT json_build_object('clean_rows',count(*)) FROM (" + audit + ") f;"
    # All injected changes preserve processor row count and the sum of minor units.
    faults = """
        UPDATE processor_effects SET minor=3-minor WHERE id IN ('capture-1','capture-2');
        UPDATE processor_effects SET id='unlinked' WHERE id='capture-3';
        UPDATE processor_effects SET fingerprint=repeat('f',64) WHERE id='capture-4';
    """
    totals = "SELECT json_build_array(count(*),sum(minor)) FROM processor_effects;"
    findings = ("SELECT coalesce(jsonb_agg(f ORDER BY operation_id),'[]'::jsonb) FROM (" + audit + ") f;")
    cmd = ["BEGIN;", fixture, schema, seed, baseline, totals, faults, totals, findings, "ROLLBACK;"]
    proc = subprocess.run(
        [os.environ.get("PSQL_BIN", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
        input="\n".join(cmd), text=True, capture_output=True
    )
    if proc.returncode:
        raise RuntimeError(proc.stderr)
    clean, before, after, rows = map(json.loads, proc.stdout.splitlines())
    expected = [
        ("capture-1","receipt_mismatch",1,2,False),
        ("capture-2","receipt_mismatch",2,1,False),
        ("capture-3","missing_receipt",3,None,None),
        ("capture-4","receipt_mismatch",4,4,True),
        ("unlinked","orphan_receipt",None,3,None),
    ]
    keys = ("operation_id","finding","intended_minor","receipt_minor","fingerprint_mismatch")
    observed = [tuple(row[key] for key in keys) for row in rows]
    if clean != {"clean_rows": 0} or before != after or after != [10001,50005002] or observed != expected:
        raise AssertionError((clean, before, after, observed))
    print(json.dumps({"finalized_operations": 10000, "pending_operations": 2,
                      "clean_findings": 0, "processor_rows": after[0], "processor_minor_sum": after[1],
                      "findings": rows}, indent=2))


if __name__ == "__main__":
    main()
