# Ambiguous outcome and outbox recovery

This runbook describes the **local synthetic drill**, not a production processor procedure.
Only operate on a disposable loopback checkout. Never recreate a payment to recover a
timeout: the new operation can represent a new financial intent.

| Signal | Check before acting | Safe drill action | Exit check |
| --- | --- | --- | --- |
| Client times out or receives HTTP 202 | Copy the operation ID and original intent; poll the status URI. Poll is read-only and does not release held budget. | Resume through the original idempotency key and unchanged payload or explicitly recover the same operation ID. | Same operation ID settles once; verify capture/refund totals and held amount released. |
| HTTP 409 on retry | Determine whether the key is bound to a different payment, amount or currency, or the requested action exceeds budget. | Stop automatic retries. Compare with the original intent; do not create a new key to silence the conflict. | A matching retry returns the original operation. Changed intent requires a business decision. |
| Inbox applied an event but outbox still pending | Confirm the pending event ID matches the sink's durable inbox receipt. | Rerun relay; the same event ID is eligible again. | Alternate delivery is acknowledged and no second business effect is recorded. |
| Audit reports posting mismatch | Compare accounts, currency, direction, amount and lifecycle state for that operation. A zero sum alone is insufficient. | Stop export and rerun the fixture; do not hand-edit ledger rows as a recovery step. | Restore a clean projection from verified operation history before resuming downstream use. |

For a production candidate, expose time-in-state for pending operations, reserved
minor units by currency, oldest outbox age, relay attempts per event and posting
mismatch count. Page on a nonzero posting mismatch; calibrate pending age and
outbox alerts against processor-specific success and redelivery windows. Do not
auto-release an old reservation until the processor declares a safe terminal
state. Budget independent retry queues and investigate repeated conflicts,
rather than retrying every 409. These signals are proposed, not instrumented
or backed by production SLOs in this lab.

## Evidence and limits

[The HTTP restart drill](incident.md) exercises ambiguity after simulator commit and
relay acknowledgement loss. The `unbalanced` audit field retains its existing API
name but now counts any operation whose ledger differs from its expected
posting template, including a premature posting. It is a diagnostic—not a
transactional ledger repair routine or a proof of external delivery. The
demo audit scans the unbounded synthetic ledger; use scoped, checkpointed
reconciliation with a point-in-time snapshot in a production candidate. The
prototype deliberately lacks durable queue workers and an external processor
with a contract for idempotency expiration and reconciliation.
