"""Compare per-payment balances with operations inside a rollback-only synthetic fixture."""
import json
import os
from pathlib import Path
from statistics import median
import subprocess

ROOT = Path(__file__).resolve().parents[1]
SEED = """
INSERT INTO merchants VALUES ('merchant-a'), ('merchant-b');
INSERT INTO payments(merchant,id,currency,authorized,captured,refunded,capture_held,refund_held)
SELECT merchant, 'p'||i, CASE WHEN i%2=0 THEN 'USD' ELSE 'EUR' END,
       20000, 5000+i+offset_minor, 500+i, 20+i, 10+i
FROM (VALUES ('merchant-a',0), ('merchant-b',100)) v(merchant,offset_minor)
CROSS JOIN generate_series(1,1000) i;
INSERT INTO operations
SELECT concat_ws('-',merchant,id,suffix), merchant,id,kind,id||suffix,repeat('f',64),currency,n,state
FROM payments CROSS JOIN LATERAL (VALUES
  ('A','authorize','SUCCEEDED',authorized), ('C','capture','SUCCEEDED',captured),
  ('R','refund','SUCCEEDED',refunded), ('HC','capture','PENDING',capture_held),
  ('HR','refund','PENDING',refund_held)
) o(suffix,kind,state,n);
INSERT INTO payments(merchant,id,currency)
SELECT id,'awaiting','USD' FROM merchants WHERE id IN ('merchant-a','merchant-b');
INSERT INTO operations
SELECT merchant||'-awaiting',merchant,id,'authorize','awaiting',repeat('f',64),currency,900,'PENDING'
FROM payments WHERE id='awaiting';
"""
SWAP = """
UPDATE payments p SET (captured,refunded,capture_held,refund_held)=
    (other.captured,other.refunded,other.capture_held,other.refund_held)
FROM payments other
WHERE p.merchant='merchant-a' AND other.merchant=p.merchant
  AND (p.id,other.id) IN (('p2','p4'),('p4','p2'));
"""
TOTALS = """
SELECT jsonb_agg(to_jsonb(t) ORDER BY merchant,currency) FROM (
  SELECT merchant,currency,count(*) AS payments,sum(captured) AS captured,sum(refunded) AS refunded,
         sum(capture_held) AS capture_held,sum(refund_held) AS refund_held
  FROM payments GROUP BY merchant,currency
) t;
"""


def main():
    schema = (ROOT / "src/main/resources/schema.sql").read_text()
    audit = (ROOT / "sql/reconcile_payment_counters.sql").read_text().rstrip().removesuffix(';')
    report = f"SELECT coalesce(jsonb_agg(f ORDER BY merchant,payment,counter),'[]') FROM ({audit}) f;"
    script = ["BEGIN; CREATE SCHEMA counter_drill; SET LOCAL search_path TO counter_drill;",
              schema, SEED, report, TOTALS, SWAP, TOTALS, report]
    benchmark = os.environ.get("COUNTER_BENCHMARK") == "1"
    if benchmark:
        script.extend(["ANALYZE payments; ANALYZE operations;",
                       "CREATE TEMP TABLE timings(sample integer, elapsed_ms numeric);",
                       f"""DO $bench$ DECLARE plan json; BEGIN
                        FOR i IN 0..7 LOOP
                          EXECUTE $query$EXPLAIN (ANALYZE, FORMAT JSON) {audit}$query$ INTO plan;
                          INSERT INTO timings VALUES(i,(plan->0->>'Execution Time')::numeric);
                        END LOOP; END $bench$;""",
                       "SELECT json_agg(elapsed_ms ORDER BY sample) FROM timings WHERE sample>0;"])
    script.append("ROLLBACK;")
    output = subprocess.check_output([os.getenv("PSQL_BIN","psql"), "-XqAt", "-v", "ON_ERROR_STOP=1"],
                                     input="\n".join(script), text=True)
    clean, before, after, rows, *samples = map(json.loads, output.splitlines())
    base_amounts = {"captured": 5000, "refunded": 500, "capture_held": 20, "refund_held": 10}
    expected = [{"merchant":"merchant-a", "payment":f"p{i}", "currency":"USD", "counter":k,
                 "expected_minor":base_amounts[k]+i, "actual_minor":base_amounts[k]+other}
                for i, other in ((2,4),(4,2)) for k in sorted(base_amounts)]
    if clean or before != after or rows != expected:
        raise AssertionError((clean,before,after,rows))
    result = {"clean_findings":len(clean), "before":before, "after":after, "findings":rows}
    if benchmark:
        result.update(warm_query_ms=samples[0], median_ms=median(samples[0]))
    print(json.dumps(result,indent=2))


if __name__ == "__main__":
    main()
