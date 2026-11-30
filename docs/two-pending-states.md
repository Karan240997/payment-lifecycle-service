# Incident: Two identical 202s, different processor reality

**Question.** A merchant received an HTTP 202 for a 9,500-minor-unit capture but
the service restarted. Can it safely decide that no external effect occurred?

No. The local operation can be `PENDING` both before dispatch and after an
external effect commits but before local finalization. Refunding or releasing
the hold based on that status guesses wrong in one case. Waiting without
recovery leaves both cases stranded. Dispatching with a new operation ID can
create a second processor effect in the already-committed case.

## Recipe

Build the JAR with JDK 21 and Maven, then run the two cuts against separate
fresh stores:

```sh
mvn -q package
python3 scripts/drill.py --capture-cut before-processor
python3 scripts/drill.py --capture-cut before-finalize
```

Each script kills and restarts the real JVM twice. The first restart verifies
that polling does not dispatch or finalize the pending capture. It retries the
original capture key and asserts the same operation ID returns `SUCCEEDED`.
The second restart exercises the existing lost relay acknowledgement path.
The stores, merchant and processor are local synthetic fixtures.

| First crash cut | 202 returned | Capture held / captured | Capture processor effects before retry | Same key after restart |
| --- | --- | ---: | ---: | --- |
| Reservation committed, no dispatch | Pending | 9,500 / 0 | 0 | One capture effect; hold released at finalization |
| Processor committed, no local finalization | Pending | 9,500 / 0 | 1 | Existing effect reused; hold released at finalization |

[Captured pre-dispatch output](../evidence/http-drill-before-processor-h2.json) and
[the post-processor control](../evidence/http-drill-h2.json) are from local H2
fixtures. The post-processor control reproduced byte-for-byte.

Each capture effect count is the global simulator count minus the one preceding
authorization. Both drills assert three total finalized operations and three
unique inbox effects across authorization, capture and refund; four posting
lines; zero posting mismatches and no pending outbox rows.

## Operational decision

Preserve the reserved amount until the same durable operation is reconciled.
Read-only polling tells the client whether local finalization is done, not
whether an external side effect exists. The retry uses the canonical intent and
same stable operation ID. In an external integration, this decision depends on
a documented processor lookup or idempotency contract and a known expiration
window. Outside that window, reconcile against processor data before any
re-dispatch. The lab simulates neither that provider contract nor automatic
recovery for an indefinitely unresolved operation.
