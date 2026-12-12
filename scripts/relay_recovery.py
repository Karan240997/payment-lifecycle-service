"""Exercise actual relay endpoints and exact event identities across two local service processes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import RemoteDisconnected
import json
import os
from pathlib import Path
import platform
import subprocess
from statistics import median
from tempfile import TemporaryDirectory
from threading import Barrier
from time import monotonic, sleep

import psycopg

from two_instance import DEFAULT_MERCHANT, JAR, expect, require, send, service, terminate

OTHER = "relay-second-merchant"
PRIMARY_COUNT, OTHER_COUNT = 240, 117


def seed(port, merchant, count):
    ids = set()
    for i in range(count):
        op = expect(send(port, f"/payments/p-{i}/authorize", "POST",
                         {"amountMinor": 100 + i, "currency": "USD"}, key=f"a-{i}", merchant=merchant))
        require(op["state"] == "SUCCEEDED", "Seed operation did not finalize")
        ids.add(op["operationId"])
    require(len(ids) == count, "Seed returned duplicate identifiers")
    return ids


def check(db, expected, delivered):
    rows = db.execute("""
        SELECT o.id, o.operation_state, b.acknowledged, i.event_id IS NOT NULL
        FROM operations o LEFT JOIN outbox b ON b.event_id=o.id LEFT JOIN inbox i ON i.event_id=o.id
    """).fetchall()
    require(len(rows) == len(expected) and {r[0] for r in rows} == expected, "Unexpected operation IDs")
    for event_id, state, ack, accepted in rows:
        wanted = event_id in delivered
        require(state == "SUCCEEDED" and ack is wanted and accepted == wanted,
                f"Outbox or inbox mismatch for {event_id}: {state}, {ack}, {accepted}")
    inbox = db.execute("SELECT event_id FROM inbox").fetchall()
    require(len(inbox) == len(delivered) and {r[0] for r in inbox} == delivered, "Unexpected inbox effects")


def reset_primary(db, primary):
    with db.transaction():
        db.execute("DELETE FROM inbox WHERE event_id = ANY(%s)", (list(primary),))
        db.execute("UPDATE outbox SET acknowledged=false WHERE event_id = ANY(%s)", (list(primary),))


def relay(port, merchant=DEFAULT_MERCHANT, drop=False):
    return expect(send(port, "/demo/relay" + ("?loseAck=true" if drop else ""), "POST", merchant=merchant))


def drain(ports, merchant=DEFAULT_MERCHANT):
    rounds, effects, acks = 0, 0, 0
    start = monotonic()
    with ThreadPoolExecutor(max_workers=len(ports)) as pool:
        while rounds < 12:
            gate = Barrier(len(ports), timeout=10)

            def submit(port):
                gate.wait()
                return relay(port, merchant)

            answers = list(pool.map(submit, ports))
            rounds += 1
            new = sum(r["newEffects"] for r in answers)
            acknowledged = sum(r["acknowledged"] for r in answers)
            effects += new
            acks += acknowledged
            if not (new or acknowledged):
                break
        else:
            raise AssertionError("Relay did not drain the bounded fixture")
    return {"wall_ms": round((monotonic()-start)*1000, 2), "rounds_including_empty_probe": rounds,
            "relay_calls": rounds*len(ports), "new_effects": effects, "acknowledgements": acks}


def bench(db, ports, primary, all_ids):
    samples = {"single": [], "dual": []}
    for iteration in range(4):
        order = ("single", "dual") if iteration % 2 else ("dual", "single")
        for mode in order:
            reset_primary(db, primary)
            check(db, all_ids, set())
            run = drain(ports[:1] if mode == "single" else ports)
            require(run["new_effects"] == run["acknowledgements"] == len(primary), run)
            check(db, all_ids, primary)
            if iteration:
                samples[mode].append(run)
    reset_primary(db, primary)
    return {mode: {"trials": runs, "median_wall_ms": median(r["wall_ms"] for r in runs)}
            for mode, runs in samples.items()}


def observe_ack_wait(db, worker):
    deadline = monotonic()+15
    while monotonic() < deadline:
        row = db.execute("""SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name=%s
            AND wait_event_type='Lock' AND lower(query) LIKE 'update outbox set acknowledged%%')""",
                         ("payment-drill-"+worker,)).fetchone()
        if row[0]:
            return
        sleep(.015)
    raise AssertionError(f"Worker {worker} did not block in acknowledgement")


def recovery(db, a, b, first_proc, primary, others):
    all_ids = primary | others
    check(db, all_ids, set())
    # Log every attempted insert, including ON CONFLICT DO NOTHING, in the same sink transaction.
    db.execute("""CREATE TABLE relay_attempts(event_id text, worker text);
        CREATE FUNCTION record_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO relay_attempts VALUES (NEW.event_id, current_setting('application_name')); RETURN NEW; END $$;
        CREATE TRIGGER trace_attempt BEFORE INSERT ON inbox FOR EACH ROW EXECUTE FUNCTION record_attempt()""")
    first, second = sorted(primary)[:2]
    dropped = relay(a, drop=True)
    require(dropped == {"newEffects":1, "acknowledged":0, "ackDropped":True}, dropped)
    require(db.execute("SELECT event_id FROM inbox").fetchall() == [(first,)], "Wrong lost-ack identity")
    with ThreadPoolExecutor(max_workers=2) as pool:
        with psycopg.connect() as blocker:
            blocker.execute("SELECT event_id FROM outbox WHERE event_id=%s FOR UPDATE", (second,))
            stuck = pool.submit(relay, a)
            observe_ack_wait(db, "relay-a")
            survivor = pool.submit(relay, b)
            observe_ack_wait(db, "relay-b")
            workers = db.execute("SELECT worker FROM relay_attempts WHERE event_id=%s ORDER BY worker",
                                 (second,)).fetchall()
            require(workers == [("payment-drill-relay-a",), ("payment-drill-relay-b",)], workers)
            state = db.execute("""SELECT acknowledged, EXISTS(SELECT FROM inbox WHERE event_id=%s)
                                 FROM outbox WHERE event_id=%s""", (second, second)).fetchone()
            require(state == (False, True), "Missing post-acceptance pre-acknowledgement cut")
            terminate(first_proc, hard=True)
            require(first_proc.returncode == -9, "Expected a SIGKILL")
        try:
            stuck.result(timeout=10)
        except (RemoteDisconnected, OSError):
            pass
        else:
            raise AssertionError("Killed relay returned an HTTP response")
        survivor.result(timeout=30)
    drain([b])
    check(db, all_ids, primary)
    counts = dict(db.execute("SELECT event_id, count(*) FROM relay_attempts GROUP BY event_id").fetchall())
    require(set(counts) == primary and counts[first] == counts[second] == 2, "Missing or extra delivery")
    require(sum(counts.values()) == len(primary)+2, "Unexpected duplicate attempts")
    other_drain = drain([b], OTHER)
    check(db, all_ids, all_ids)
    return {"deliberate_lost_ack": dropped, "workers_blocked_after_sink_commit": len(workers),
            "killed_worker_exit": first_proc.returncode, "primary_delivery_attempts": sum(counts.values()),
            "primary_distinct_effects": len(counts), "primary_acknowledgements": len(primary),
            "other_effects_after_primary_drain": 0, "other_acknowledgements_after_primary_drain": 0,
            "other_tenant_final_drain": other_drain, "final_exact_event_ids_checked": len(all_ids)}


if __name__ == "__main__":
    require(os.environ.get("RELAY_DRILL_DISPOSABLE") == "1" and os.environ.get("PAYMENTS_LOCK_MODE") == "PAYMENT",
            "Use scripts/postgres-drill.sh --relay-recovery with a disposable database")
    require(JAR.is_file(), "Run mvn -q package first")
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        a, first_proc = stack.enter_context(service(Path(tmp), "relay-a"))
        b, second_proc = stack.enter_context(service(Path(tmp), "relay-b"))
        require(first_proc.pid != second_proc.pid and a != b, "Expected distinct service instances")
        db = stack.enter_context(psycopg.connect(autocommit=True, client_encoding="UTF8"))
        db.execute("INSERT INTO merchants(id) VALUES (%s)", (OTHER,))
        primary = seed(a, DEFAULT_MERCHANT, PRIMARY_COUNT)
        others = seed(b, OTHER, OTHER_COUNT)
        require(primary.isdisjoint(others), "Tenants shared an event ID")
        check(db, primary | others, set())
        pairs = bench(db, [a,b], primary, primary | others)
        result = {"postgres":db.info.server_version, "java":subprocess.check_output(
                      ["java", "-version"], stderr=subprocess.STDOUT, text=True).splitlines()[0],
                  "kernel":platform.release(), "lock_mode":"PAYMENT", "primary_backlog":len(primary),
                  "other_backlog":len(others), "batch_limit":100, "paired_drains":pairs,
                  "recovery":recovery(db, a, b, first_proc, primary, others)}
        print(json.dumps(result, indent=2))
