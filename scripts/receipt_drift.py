"""Exercise a matching processor ID and hash with a mismatched posted amount."""
import json
import os
from pathlib import Path
import tempfile

from two_instance import expect, require, send, service, sql, write


def run(port):
    require(sql("SELECT count(*) FROM operations") == "0", "drill requires an empty fixture")
    expect(write(port, "receipt", "authorize", "a", 1000))
    ids = []
    for key, amount in (("first", 250), ("second", 350)):
        receipt = expect(write(port, "receipt", "capture", key, amount, "processor-reply-lost"), 202)
        ids.append(receipt["operationId"])

    # Track both rows by operation ID. Swapping the amounts preserves count, sum and hashes.
    def capture_effects():
        return sql("SELECT count(*), sum(e.minor) FROM processor_effects e "
                   "JOIN operations o ON o.id=e.id WHERE o.kind='capture'")

    original = capture_effects()
    sql("UPDATE processor_effects SET minor=600-minor WHERE id IN "
        "(SELECT id FROM operations WHERE kind='capture')")
    require(original == capture_effects() == "2|600", "aggregate control changed")
    for reply in (send(port, f"/operations/{ids[0]}/recover", "POST"),
                  write(port, "receipt", "capture", "second", 350)):
        message = expect(reply, 502)
        require("reconcile" in message["error"], message)
    for operation in ids:
        require(expect(send(port, f"/operations/{operation}"))["state"] == "PENDING", operation)
    state = expect(send(port, "/payments/receipt"))
    require((state["captureHeld"], state["captured"]) == (600, 0), state)
    require(sql("SELECT count(*) FROM ledger") == "0", "premature postings")
    require(sql("SELECT count(*) FROM outbox") == "1", "premature capture events")
    require(sql("SELECT string_agg(CAST(e.minor AS varchar),',' ORDER BY o.idem_key) "
                "FROM processor_effects e JOIN operations o ON e.id=o.id WHERE o.kind='capture'")
            == "350,250", "recovery rewrote the conflicting receipts")

    # Only the fixture operator restores the independently known original amounts.
    sql("UPDATE processor_effects SET minor=600-minor WHERE id IN "
        "(SELECT id FROM operations WHERE kind='capture')")
    for operation in ids:
        complete = expect(send(port, f"/operations/{operation}/recover", "POST"))
        require(complete["operationId"] == operation and complete["state"] == "SUCCEEDED", complete)
    state = expect(send(port, "/payments/receipt"))
    audit = expect(send(port, "/demo/audit"))
    require((state["captureHeld"], state["captured"]) == (0, 600), state)
    require((audit["processorEffects"], audit["ledgerLines"], audit["unbalanced"],
             audit["pendingOutbox"]) == (3, 4, 0, 3), audit)
    return {"lock_mode": os.environ.get("PAYMENTS_LOCK_MODE", "MERCHANT"),
            "blocked_retries": len(ids), "held_before_repair": 600,
            "capture_postings_before_repair": 0, "captured_after_repair": state["captured"],
            "audit_after_repair": audit}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        with service(Path(tmp), "drift") as (port, _):
            print(json.dumps(run(port), indent=2))
