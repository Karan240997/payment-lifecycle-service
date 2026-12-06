-- Compare posting intent and actual lines in one read-only PostgreSQL snapshot.
WITH expected AS (
    SELECT o.id AS operation_id, rule.line, rule.account, o.currency,
           CASE WHEN o.kind = 'capture' THEN rule.sign * o.minor
                ELSE -rule.sign * o.minor END AS signed_minor
    FROM operations o
    CROSS JOIN (VALUES (1,'PROCESSOR_CLEARING',1), (2,'MERCHANT_PAYABLE',-1))
        AS rule(line, account, sign)
    WHERE o.operation_state = 'SUCCEEDED' AND o.kind IN ('capture','refund')
)
SELECT operation_id, line,
       CASE WHEN e.operation_id IS NULL THEN 'unexpected'
            WHEN l.operation_id IS NULL THEN 'missing'
            ELSE 'mismatch' END AS finding,
       e.account AS expected_account, l.account AS actual_account,
       e.currency AS expected_currency, l.currency AS actual_currency,
       e.signed_minor AS expected_minor, l.signed_minor AS actual_minor
FROM expected e FULL OUTER JOIN ledger l USING (operation_id,line)
WHERE e.operation_id IS NULL OR l.operation_id IS NULL
   OR (e.account,e.currency,e.signed_minor)
        IS DISTINCT FROM (l.account,l.currency,l.signed_minor)
ORDER BY operation_id,line;
