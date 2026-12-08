"""Run the frozen, rollback-only authorization audit in a disposable PostgreSQL cluster."""
import json
import os
from pathlib import Path
from statistics import median
import subprocess

ROOT = Path(__file__).resolve().parents[1]
SEED = """
INSERT INTO merchants VALUES ('merchant-a'), ('merchant-b');
INSERT INTO payments(merchant,id,currency,authorized)
SELECT merchant, 'p'||i, CASE WHEN (i+offset_i)%2=0 THEN 'USD' ELSE 'EUR' END,
       CASE WHEN i=0 THEN 0 ELSE 1000+i END
FROM (VALUES ('merchant-a',0), ('merchant-b',1)) AS merchants(merchant,offset_i)
CROSS JOIN generate_series(0,1000) AS i;
INSERT INTO operations
SELECT merchant||'-'||id,merchant,id,'authorize',id,repeat('a',64),
       currency,CASE WHEN id='p0' THEN 250 ELSE authorized END,
       CASE WHEN id='p0' THEN 'PENDING' ELSE 'SUCCEEDED' END
FROM payments;
"""
MUTATE = """
UPDATE payments p SET authorized=other.authorized FROM payments other
WHERE p.merchant='merchant-a' AND p.merchant=other.merchant
  AND (p.id, other.id) IN (('p2','p4'),('p4','p2'));
UPDATE operations SET currency='EUR' WHERE id='merchant-a-p6';
UPDATE payments SET authorized=1 WHERE merchant='merchant-a' AND id='p0';
DELETE FROM operations WHERE id='merchant-a-p8';
INSERT INTO operations
SELECT id||'-alt', merchant, payment, kind, idem_key||'-alt', fingerprint,
       CASE WHEN payment='p12' THEN 'EUR' ELSE currency END,
       CASE WHEN payment='p12' THEN minor+1 ELSE minor END,
       CASE WHEN payment='p12' THEN 'PENDING' ELSE operation_state END
FROM operations WHERE id IN ('merchant-a-p10','merchant-a-p12');
"""
SWAP_TOTAL = """
SELECT jsonb_agg(to_jsonb(g) ORDER BY merchant,currency) FROM (
    SELECT merchant,currency,sum(authorized) AS authorized_minor
    FROM payments WHERE id IN ('p2','p4') GROUP BY merchant,currency
) g;
"""
EXPECTED = [('p0','pending_balance'), ('p10','duplicate_authorization'),
            ('p12','conflicting_authorizations'), ('p2','amount_mismatch'),
            ('p4','amount_mismatch'), ('p6','currency_mismatch'), ('p8','missing_authorization')]


def main():
    schema = (ROOT / 'src/main/resources/schema.sql').read_text()
    query = (ROOT / 'sql/reconcile_authorizations.sql').read_text().rstrip().removesuffix(';')
    report = f"SELECT coalesce(jsonb_agg(f ORDER BY merchant,payment,finding),'[]') FROM ({query}) f;"
    commands = ['BEGIN; CREATE SCHEMA auth_drill; SET LOCAL search_path TO auth_drill;',
                schema, SEED, report, SWAP_TOTAL, MUTATE, SWAP_TOTAL, report]
    benchmark = os.environ.get('AUTH_BENCHMARK') == '1'
    if benchmark:
        commands.extend(['ANALYZE payments; ANALYZE operations;',
                         'CREATE TEMP TABLE timings(sample integer, elapsed_ms numeric);',
                         f"""DO $bench$ DECLARE plan json; BEGIN
                           FOR i IN 0..7 LOOP
                             EXECUTE $query$EXPLAIN (ANALYZE, FORMAT JSON) {query}$query$ INTO plan;
                             INSERT INTO timings VALUES(i,(plan->0->>'Execution Time')::numeric);
                           END LOOP; END $bench$;""",
                         'SELECT json_agg(elapsed_ms ORDER BY sample) FROM timings WHERE sample>0;'])
    commands.append('ROLLBACK;')
    raw = subprocess.check_output([os.getenv('PSQL_BIN','psql'),'-XqAt','-v','ON_ERROR_STOP=1'],
                                  input='\n'.join(commands), text=True)
    clean, before, after, findings, *timing = map(json.loads,raw.splitlines())
    if clean or before != after or any(r['merchant'] != 'merchant-a' for r in findings):
        raise AssertionError((clean,before,after,findings))
    if [(r['payment'],r['finding']) for r in findings] != EXPECTED:
        raise AssertionError(findings)
    result = dict(clean_findings=len(clean), swapped_pair_totals_before=before,
                  swapped_pair_totals_after=after, findings=findings)
    if benchmark:
        result.update(warm_query_ms=timing[0], median_ms=median(timing[0]))
    print(json.dumps(result,indent=2))


if __name__ == '__main__':
    main()
