-- Verify each existing payment against its merchant-scoped authorization history.
WITH authorizations AS (
    SELECT merchant, payment, count(*) AS records,
           count(DISTINCT (operation_state, currency, minor)) AS distinct_intents,
           min(operation_state) AS state, min(currency) AS currency, min(minor) AS minor
    FROM operations
    WHERE kind = 'authorize'
    GROUP BY merchant, payment
)
SELECT p.merchant, p.id AS payment, f.finding, coalesce(a.records, 0) AS records,
       p.authorized AS payment_minor, p.currency AS payment_currency,
       CASE WHEN a.records = 1 THEN a.state END AS operation_state,
       CASE WHEN a.records = 1 THEN a.minor END AS operation_minor,
       CASE WHEN a.records = 1 THEN a.currency END AS operation_currency
FROM payments p
LEFT JOIN authorizations a ON a.merchant = p.merchant AND a.payment = p.id
CROSS JOIN LATERAL (VALUES
    ('missing_authorization', a.records IS NULL),
    ('duplicate_authorization', a.records > 1 AND a.distinct_intents = 1),
    ('conflicting_authorizations', a.distinct_intents > 1),
    ('currency_mismatch', a.records = 1 AND p.currency <> a.currency),
    ('amount_mismatch', a.records = 1 AND a.state = 'SUCCEEDED' AND p.authorized <> a.minor),
    ('pending_balance', a.records = 1 AND a.state = 'PENDING' AND p.authorized <> 0)
) f(finding, violated)
WHERE f.violated
ORDER BY p.merchant, p.id, f.finding;
