-- Run as a trusted operator over one consistent PostgreSQL statement snapshot.
SELECT coalesce(o.id, e.id) AS operation_id,
       CASE WHEN o.id IS NULL THEN 'orphan_receipt'
            WHEN e.id IS NULL THEN 'missing_receipt'
            ELSE 'receipt_mismatch' END AS finding,
       o.minor AS intended_minor,
       e.minor AS receipt_minor,
       CASE WHEN o.id IS NOT NULL AND e.id IS NOT NULL
            THEN o.fingerprint <> e.fingerprint END AS fingerprint_mismatch
FROM operations o
FULL OUTER JOIN processor_effects e ON e.id = o.id
WHERE o.id IS NULL
   OR (o.operation_state = 'SUCCEEDED'
       AND (e.id IS NULL OR e.minor <> o.minor OR e.fingerprint <> o.fingerprint))
ORDER BY operation_id;
