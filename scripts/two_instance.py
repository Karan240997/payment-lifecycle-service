#!/usr/bin/env python3
"""Measure the existing merchant lock with two real HTTP services and one disposable PostgreSQL."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import deadlock_drill
import json
import math
import os
from pathlib import Path
import platform
import socket
import subprocess
import tempfile
from threading import Barrier, Event, Thread
import time
from urllib import error, request

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "target/payment-lifecycle-service-0.1.0.jar"
PAYMENTS = int(os.environ.get("DRILL_PAYMENT_COUNT", "64"))
DELAY_MS = int(os.environ.get("DRILL_PROCESSOR_DELAY_MS", "0"))
WORKERS = 16
DEFAULT_MERCHANT = "demo-merchant"


def require(test, reason):
    if not test:
        raise AssertionError(str(reason))


def quantile(values, q):
    return sorted(values)[math.ceil(len(values) * q) - 1]


def send(port, path, method="GET", payload=None, key=None, fault=None, merchant=DEFAULT_MERCHANT):
    headers = {}
    if key is not None:
        headers["Idempotency-Key"] = key
    if fault:
        headers["X-Demo-Fault"] = fault
    if payload is not None:
        headers["Content-Type"] = "application/json"
    body = json.dumps(payload).encode() if payload is not None else None
    call = request.Request(f"http://127.0.0.1:{port}/v1/merchants/{merchant}{path}", data=body, method=method, headers=headers)
    client = request.build_opener(request.ProxyHandler({}))
    try:
        with client.open(call, timeout=30) as result:
            return result.status, json.load(result)
    except error.HTTPError as failure:
        return failure.code, json.load(failure)


def expect(response, status=200):
    actual, data = response
    require(actual == status, (actual, status, data))
    return data


def write(port, p, kind, key, amount, fault=None):
    return send(port, f"/payments/{p}/{kind}", "POST", {"amountMinor": amount, "currency": "USD"}, key, fault)


def terminate(process, hard=False):
    if process.poll() is None:
        process.kill() if hard else process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


@contextmanager
def service(log_dir, name, *options):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = dict(os.environ)
    env["SPRING_DATASOURCE_URL"] += "?ApplicationName=payment-drill-" + name
    log = log_dir / (name + ".log")
    with log.open("w") as output:
        proc = subprocess.Popen(["java", "-jar", str(JAR), f"--server.port={port}",
                                 "--payments.lock-mode="+env.get("PAYMENTS_LOCK_MODE","MERCHANT"),
                                 f"--payments.demo-processor-reply-delay-ms={DELAY_MS}", *options], env=env, cwd=log_dir,
                                stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 70
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    ready = send(port, "/demo/audit")[0] == 200
                except (OSError, error.URLError):
                    ready = False
                if ready:
                    break
                time.sleep(.2)
            else:
                raise RuntimeError(log.read_text()[-7000:])
            yield port, proc
        finally:
            terminate(proc)


def sql(statement):
    out = subprocess.check_output([os.environ["PSQL_BIN"], "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
                                  text=True, timeout=5)
    return out.strip()


def sample_locks(stop, samples, errors):
    query = """SELECT count(*) FILTER (WHERE wait_event_type='Lock')
                 FROM pg_stat_activity WHERE application_name IN ('payment-drill-a','payment-drill-b')"""
    try:
        while not stop.is_set():
            samples.append(int(sql(query)))
            stop.wait(.05)
    except Exception as exc:
        errors.append(str(exc))


def measure(ports,hot_payment=False):
    if hot_payment:
        expect(write(ports[0], "bench-hot", "authorize", "hot-auth", 1000*PAYMENTS))
    else:
        for i in range(PAYMENTS):
            expect(write(ports[i % 2], f"bench-{i}", "authorize", f"ba-{i}", 1000))
    started = time.monotonic_ns()
    latencies = []
    outcomes = []
    def timed(item):
        port, i, kind, prefix, cents = item
        tick = time.monotonic_ns()
        payment = "bench-hot" if hot_payment else f"bench-{i}"
        key = f"hot-{prefix}-{i}" if hot_payment else f"{prefix}-{i}"
        op = expect(write(port,payment,kind,key,cents))
        return op["operationId"], (time.monotonic_ns() - tick) / 1e6

    samples, errors = [], []
    stop = Event()
    sampler = Thread(target=sample_locks, args=(stop, samples, errors))
    sampler.start()
    try:
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            # Both instances receive the identical capture on the same key.
            captures = [(p, i, "capture", "bc", 600) for i in range(PAYMENTS) for p in ports]
            refunds = [(ports[i % 2], i, "refund", "br", 100) for i in range(PAYMENTS)]
            for phase in (captures, refunds):
                for identifier, duration in pool.map(timed, phase):
                    outcomes.append(identifier)
                    latencies.append(duration)
        elapsed = (time.monotonic_ns() - started) / 1e9
    finally:
        stop.set()
        sampler.join()
    require(not errors and samples, errors or "no PostgreSQL samples")
    require(len(set(outcomes)) == PAYMENTS * 2, "unexpected unique operation count")
    if hot_payment:
        state=expect(send(ports[1],"/payments/bench-hot"))
        require((state["captured"],state["refunded"],state["captureHeld"],state["refundHeld"]) ==
                (600*PAYMENTS,100*PAYMENTS,0,0),state)
    return {"payments":1 if hot_payment else PAYMENTS, "workers":WORKERS, "requests":len(outcomes),
            "distinct_operations":len(set(outcomes)), "elapsed_seconds":round(elapsed,4),
            "requests_per_second":round(len(outcomes)/elapsed,2),
            "p95_client_ms":round(quantile(latencies,.95),3), "p99_client_ms":round(quantile(latencies,.99),3),
            "raw_latency_ms":[round(t,3) for t in latencies],
            "raw_lock_waiter_samples":samples, "samples_with_waiters":sum(s > 0 for s in samples),
            "max_sampled_waiters":max(samples)}


def races(ports):
    a,b = ports
    p = "race-one"
    expect(write(a,p,"authorize","race-a",10000))
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        ops = list(pool.map(lambda i: expect(write(ports[i%2],p,"capture","race-shared",4000)), range(100)))
        require(len({o["operationId"] for o in ops}) == 1, "one key returned multiple operation IDs")
        for kind, amount in (("capture",4500),("refund",5000)):
            gate = Barrier(2, timeout=10)
            def submit(i):
                gate.wait()
                return write(ports[i],p,kind,f"race-{kind}-{i}",amount)[0]
            require(sorted(pool.map(submit, range(2))) == [200,409], f"two {kind} requests both spent funds or both failed")
    require(write(b,p,"capture","race-shared",4001)[0] == 409, "payload conflict not detected")
    state = expect(send(a,"/payments/" + p))
    require((state["captured"],state["refunded"],state["captureHeld"],state["refundHeld"]) == (8500,5000,0,0),state)
    return {"same_key_requests":100, "result_ids":1, "capture_minor":8500, "refund_minor":5000,
            "distinct_key_capture_statuses":[200,409], "distinct_key_refund_statuses":[200,409]}


def recover_and_drain(a,b,process_a,with_hot):
    p = "lost-outcome"
    expect(write(a,p,"authorize","lost-a",1000))
    pending = expect(write(a,p,"capture","lost-c",600,"processor-reply-lost"),202)
    op = "/operations/" + pending["operationId"]
    terminate(process_a,hard=True)
    require(expect(send(b,op))["state"] == "PENDING","poll must preserve uncertainty")
    retry = expect(write(b,p,"capture","lost-c",600))
    require(retry["operationId"] == pending["operationId"] and retry["state"] == "SUCCEEDED",retry)
    drop = expect(send(b,"/demo/relay?loseAck=true","POST"))
    require(drop == {"ackDropped":True,"newEffects":1,"acknowledged":0},drop)
    final = PAYMENTS*3 + 6 + (PAYMENTS*2+1 if with_hot else 0)
    for _ in range(math.ceil(final/100) + 1):
        if expect(send(b,"/demo/relay","POST"))["acknowledged"] == 0:
            break
    audit = expect(send(b,"/demo/audit"))
    ledger_lines=PAYMENTS*4+8 + (PAYMENTS*4 if with_hot else 0)
    expected = {"processorEffects":final,"finalized":final,"ledgerLines":ledger_lines,
                "unbalanced":0,"pendingOutbox":0,"inboxEffects":final}
    require(audit == expected,(audit,expected))
    return audit


def main():
    require(1 <= PAYMENTS <= 4096 and 0 <= DELAY_MS <= 1000, "invalid drill size or delay")
    url = os.environ.get("SPRING_DATASOURCE_URL","")
    require(url.startswith("jdbc:postgresql://127.0.0.1:") and "?" not in url,
            "Use scripts/postgres-drill.sh --two-instance with a fresh local database")
    require(JAR.is_file(), "Run mvn -q package first.")
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        log_dir = Path(directory)
        a, first = stack.enter_context(service(log_dir,"a"))
        b, second = stack.enter_context(service(log_dir,"b"))
        require(a != b and first.pid != second.pid,"need two distinct services")
        require(expect(send(a,"/demo/audit"))["finalized"] == 0,"fresh fixture required")
        report = {"locking_strategy":os.environ.get("PAYMENTS_LOCK_MODE","MERCHANT"),
                  "environment":{"platform":platform.platform(), "logical_cpus":os.cpu_count(),
                                 "postgres":sql("SHOW server_version"), "java":subprocess.check_output(
                                     ["java","-version"],stderr=subprocess.STDOUT,text=True).splitlines()[0]},
                  "workload":"one merchant; two identical captures per payment, then one refund; fixed processor reply delay"}
        report["processor_reply_delay_ms"] = DELAY_MS
        report["payment_count"] = PAYMENTS
        with_hot = os.environ.get("COMPARE_BOTH_PROFILES") == "1"
        if with_hot and os.environ.get("HOT_PROFILE_FIRST") == "1":
            report["hot_payment"] = measure([a,b],hot_payment=True)
        report["baseline"] = measure([a,b])
        if with_hot and "hot_payment" not in report:
            report["hot_payment"] = measure([a,b],hot_payment=True)
        report["cross_instance_races"] = races([a,b])
        report["after_killing_first_instance"] = recover_and_drain(a,b,first,with_hot)
        if report["locking_strategy"] == "PAYMENT":
            report["deadlock_retry"] = deadlock_drill.exercise(b,sql,write,expect,send)
        print(json.dumps(report,indent=2))


if __name__ == "__main__":
    main()
