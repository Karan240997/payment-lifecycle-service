-- Compare four materialized payment counters with operation history at one instant.
WITH totals AS (
    SELECT merchant, payment,
           sum(minor) FILTER (WHERE kind='capture' AND operation_state='SUCCEEDED') AS captured,
           sum(minor) FILTER (WHERE kind='refund' AND operation_state='SUCCEEDED') AS refunded,
           sum(minor) FILTER (WHERE kind='capture' AND operation_state='PENDING') AS capture_held,
           sum(minor) FILTER (WHERE kind='refund' AND operation_state='PENDING') AS refund_held
    FROM operations
    GROUP BY merchant, payment
)
SELECT p.merchant, p.id AS payment, p.currency, d.counter,
       coalesce(d.expected,0) AS expected_minor, d.actual AS actual_minor
FROM payments p
LEFT JOIN totals t ON (t.merchant,t.payment)=(p.merchant,p.id)
CROSS JOIN LATERAL (VALUES
    ('captured',t.captured,p.captured), ('refunded',t.refunded,p.refunded),
    ('capture_held',t.capture_held,p.capture_held), ('refund_held',t.refund_held,p.refund_held)
) d(counter,expected,actual)
WHERE coalesce(d.expected,0) <> d.actual
ORDER BY p.merchant,p.id,d.counter;
