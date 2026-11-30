# Incident drill: a checkout timed out after the processor committed

Starting from a disposable database, authorize 12,500 USD minor units and
capture 9,500. Stop the flow after the processor simulator commits and before
the service finalizes locally. The service returns 202 with a status URL.

| Observation | What the operator should expect |
| --- | --- |
| Before restart | Processor has two effects (authorize and capture), one local operation finalized, zero ledger lines, 9,500 capture units reserved. |
| After restart and matching retry | Same capture operation ID, one capture movement, 9,500 captured, no outstanding hold. Reusing the key with a different amount is rejected. |
| After 2,000 refund | Two balanced posting pairs: capture and refund. Authorization itself is non-cash. |
| Lost relay acknowledgement | First inbox receipt commits, but the corresponding outbox row remains available. |
| After second restart | Only two *new* inbox effects; all three outbox events acknowledged; three total inbox effects. |
| Final audit | Three processor effects, three finalized operations, four postings, zero unbalanced transactions, zero pending outbox rows, three unique downstream effects. |

`scripts/drill.py` performs actual HTTP requests, kills the JVM twice and starts
a new process on the same temporary store. It checks state at each boundary.
A 202 is not evidence of a settlement or a statement about a real processor.
The two injected response modes converge to the same durable midpoint; the
restart proof does not simulate separately failure-prone external networks.
