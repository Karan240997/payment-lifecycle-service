"""Demonstrate balanced but incorrect postings in a disposable PostgreSQL transaction."""
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]

SEED = """
INSERT INTO payments(merchant,id,currency,authorized,captured,refunded,capture_held)
SELECT 'demo-merchant', c, c, 3376251, 3376250, 3126250, 1
FROM (VALUES ('USD'),('EUR')) v(c);
INSERT INTO operations
SELECT concat_ws('-',c,k,i), 'demo-merchant', c, k, concat_ws('-',c,k,i),
       repeat('f',64), c, CASE WHEN k='capture' THEN i+100 ELSE i END, 'SUCCEEDED'
FROM (VALUES ('USD'),('EUR')) v(c) CROSS JOIN (VALUES ('capture'),('refund')) kinds(k)
CROSS JOIN generate_series(1,2500) i;
INSERT INTO operations
SELECT c||'-'||k, 'demo-merchant', c, k, c||'-'||k, repeat('a',64), c, n, state
FROM (VALUES ('USD'),('EUR')) v(c)
CROSS JOIN (VALUES ('authorize',3376251,'SUCCEEDED'),('capture',1,'PENDING')) s(k,n,state);
INSERT INTO ledger
SELECT id, 1, currency, 'PROCESSOR_CLEARING', CASE kind WHEN 'capture' THEN minor ELSE -minor END
FROM operations WHERE operation_state='SUCCEEDED' AND kind IN ('capture','refund');
INSERT INTO ledger
SELECT operation_id, 2, currency, 'MERCHANT_PAYABLE', -signed_minor FROM ledger;
"""
FAULTS = """
UPDATE ledger SET signed_minor=sign(signed_minor)*(203-abs(signed_minor))
WHERE operation_id IN ('USD-capture-1','USD-capture-2');
UPDATE ledger SET account=CASE line WHEN 1 THEN 'MERCHANT_PAYABLE' ELSE 'PROCESSOR_CLEARING' END
WHERE operation_id='EUR-refund-2';
UPDATE ledger SET currency=CASE currency WHEN 'USD' THEN 'EUR' ELSE 'USD' END
WHERE operation_id IN ('USD-refund-3','EUR-refund-3');
UPDATE ledger SET operation_id='EUR-authorize' WHERE operation_id='EUR-capture-4';
UPDATE ledger SET operation_id='USD-capture' WHERE operation_id='USD-refund-5';
"""
TOTALS = """
SELECT json_agg(t ORDER BY currency)::jsonb FROM (
    SELECT currency, count(*) AS lines, sum(greatest(signed_minor,0)) AS positive_minor,
           sum(least(signed_minor,0)) AS negative_minor
    FROM ledger GROUP BY currency
) t;
"""


def main():
    schema = (ROOT / 'src/main/resources/schema.sql').read_text()
    audit = (ROOT / 'sql/reconcile_ledger.sql').read_text().rstrip().removesuffix(';')
    findings = f"SELECT coalesce(json_agg(f ORDER BY operation_id,line), '[]')::jsonb FROM ({audit}) f;"
    script = '\n'.join(["BEGIN; CREATE SCHEMA ledger_drill; SET LOCAL search_path TO ledger_drill;",
                        schema, SEED, findings, TOTALS, FAULTS, TOTALS, findings, "ROLLBACK;"])
    output = subprocess.check_output([os.getenv('PSQL_BIN','psql'), '-XqAt', '-v', 'ON_ERROR_STOP=1'],
                                     input=script, text=True)
    clean, before, after, rows = map(json.loads, output.splitlines())
    expected = {
        'USD-capture-1': 'minor', 'USD-capture-2': 'minor', 'EUR-refund-2': 'account',
        'USD-refund-3': 'currency', 'EUR-refund-3': 'currency',
        'EUR-capture-4': 'missing', 'USD-refund-5': 'missing',
        'EUR-authorize': 'unexpected', 'USD-capture': 'unexpected',
    }
    observed = {}
    for row in rows:
        fields = [f for f in ('minor','account','currency') if row['expected_'+f] != row['actual_'+f]]
        observed[(row['operation_id'], row['line'])] = (
            ','.join(fields) if row['finding']=='mismatch' else row['finding'])
    if clean or before != after or observed != {(k,line): v for k,v in expected.items() for line in (1,2)}:
        raise AssertionError((clean,before,after,rows))
    print(json.dumps({'clean_findings': len(clean), 'before': before, 'after': after, 'findings': rows}, indent=2))


if __name__ == '__main__':
    main()
