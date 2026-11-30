#!/usr/bin/env python3
"""Run a real HTTP/Java process-restart drill against a fresh temporary data store."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "target/payment-lifecycle-service-0.1.0.jar"
M = "/v1/merchants/demo-merchant"
def main(capture_cut):
    if not JAR.exists():
        raise SystemExit("Build the app first with mvn -q package")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    base = f"http://127.0.0.1:{port}{M}"
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def call(path, method="GET", payload=None, key=None, fault=None, status=200):
        headers = {}
        wire = None
        if payload is not None:
            wire = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        if key is not None:
            headers["Idempotency-Key"] = key
        if fault is not None:
            headers["X-Demo-Fault"] = fault
        req = urllib.request.Request(base + path, method=method, data=wire, headers=headers)
        try:
            with client.open(req, timeout=8) as resp:
                current, raw = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            current, raw = e.code, e.read()
        if status != current:
            raise AssertionError((status, current, raw, path))
        return json.loads(raw)
    def transact(kind, key, amount, fault=None, status=200):
        return call(f"/payments/checkout-17/{kind}", "POST",
                    {"amountMinor": amount, "currency": "USD"}, key, fault, status)
    proc = None
    with tempfile.TemporaryDirectory(prefix="payment-drill-") as d, open(Path(d) / "server.log", "w+") as log:
        def launch():
            nonlocal proc
            proc = subprocess.Popen([os.getenv("JAVA","java"), "-jar", str(JAR),
                                     f"--server.port={port}"], cwd=d, stdout=log, stderr=subprocess.STDOUT)
            for _ in range(140):
                if proc.poll() is not None:
                    break
                try:
                    call("/demo/audit")
                    return
                except OSError:
                    time.sleep(.15)
            log.seek(0)
            raise RuntimeError(log.read()[-6000:])
        def stop(hard=False):
            if proc is not None and proc.poll() is None:
                proc.kill() if hard else proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        try:
            launch()
            authorize = transact("authorize", "auth-17", 12_500)
            # Same durable reservation, with or without a committed processor effect.
            uncertain = transact("capture", "capture-17", 9_500, capture_cut, 202)
            snapshot = call("/payments/checkout-17")
            assert (snapshot["captureHeld"], snapshot["captured"]) == (9500, 0), snapshot
            before = call("/demo/audit")
            expected_effects = 1 if capture_cut == "before-processor" else 2
            assert (before["processorEffects"], before["finalized"], before["ledgerLines"]) == (
                expected_effects, 1, 0
            ), before
            assert authorize["operationId"] != uncertain["operationId"]
            # Kill the real JVM with outstanding durable work; the restart uses the same disk DB.
            stop(hard=True)
            launch()
            polled = call(f"/operations/{uncertain['operationId']}")
            assert polled["state"] == "PENDING", polled
            assert call("/demo/audit") == before, "poll must not dispatch or finalize work"
            recovered = transact("capture", "capture-17", 9_500)
            assert recovered["operationId"] == uncertain["operationId"] and recovered["state"] == "SUCCEEDED"
            transact("capture", "capture-17", 9_000, status=409)
            refund = transact("refund", "refund-17", 2_000)
            assert refund["state"] == "SUCCEEDED"
            drop = call("/demo/relay?loseAck=true", "POST")
            assert drop == {"newEffects": 1, "acknowledged": 0, "ackDropped": True}, drop
            stop(hard=True)
            launch()
            relay = call("/demo/relay", "POST")
            assert relay == {"newEffects": 2, "acknowledged": 3, "ackDropped": False}, relay
            after = call("/demo/audit")
            assert after == {"processorEffects": 3, "finalized": 3, "ledgerLines": 4,
                             "unbalanced": 0, "pendingOutbox": 0, "inboxEffects": 3}, after
            final = call("/payments/checkout-17")
            assert (final["captured"], final["refunded"], final["captureHeld"], final["refundHeld"]) == (9500,2000,0,0)
            print(json.dumps({"scenario": "synthetic processor ambiguity and lost relay acknowledgment",
                **({"capture_cut": capture_cut} if capture_cut == "before-processor" else {}),
                "process_restarts": 2, "before_capture_finalization": before,
                "capture_retry_kept_operation_id": True, "relay_after_restart": relay,
                "final_audit": after, "final_payment": final}, indent=2, sort_keys=True))
        finally:
            stop()
if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--capture-cut", choices=("before-finalize", "before-processor"), default="before-finalize")
    main(cli.parse_args().capture_cut)
