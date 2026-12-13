"""Measure bounded outbox claims under delayed sink inserts and actual worker failure."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import RemoteDisconnected
import json
import math
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import psycopg

from relay_leases import FAULT, await_gate, claims, gate, install_gates, wait_expiry
from relay_recovery import OTHER, check, drain, relay, reset_primary, seed
from two_instance import DEFAULT_MERCHANT, JAR, require, service, terminate

SINK_MS = 35
LEASE_MS = 400
FAULT_LEASE_MS = 2000
SMALL_CAP = 4
POLL = .025


def install_observer(db):
    db.execute("""CREATE TABLE slow_trace(id text, kind text, observed timestamptz NOT NULL,
                      token text, deadline timestamptz);
        CREATE FUNCTION trace_slow_relay() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE action text;
        BEGIN
            IF TG_TABLE_NAME = 'inbox' THEN
                PERFORM pg_sleep(TG_ARGV[0]::double precision / 1000);
                INSERT INTO slow_trace VALUES(NEW.event_id,'attempt',clock_timestamp(),NULL,NULL);
            ELSIF NEW.acknowledged AND NOT OLD.acknowledged THEN
                INSERT INTO slow_trace VALUES(NEW.event_id,'ack',clock_timestamp(),OLD.lease_token,OLD.lease_until);
            ELSIF NEW.lease_token IS DISTINCT FROM OLD.lease_token AND NEW.lease_token IS NOT NULL THEN
                action := CASE WHEN OLD.lease_token IS NULL THEN 'claim' ELSE 'reclaim' END;
                INSERT INTO slow_trace VALUES(NEW.event_id,action,clock_timestamp(),NEW.lease_token,NEW.lease_until);
            END IF;
            RETURN NEW;
        END $$""")
    db.execute(f"""CREATE TRIGGER slow_sink BEFORE INSERT ON inbox FOR EACH ROW
                   EXECUTE FUNCTION trace_slow_relay('{SINK_MS}')""")
    db.execute("""CREATE TRIGGER slow_outbox AFTER UPDATE ON outbox FOR EACH ROW
                  EXECUTE FUNCTION trace_slow_relay()""")


def options(cap, lease_ms):
    return ("--payments.relay-mode=LEASED", f"--payments.relay-claim-size={cap}",
            f"--payments.relay-lease-ms={lease_ms}")


def trial(db, port, ids, others):
    reset_primary(db, ids)
    db.execute("TRUNCATE slow_trace")
    started = db.execute("SELECT clock_timestamp()").fetchone()[0]
    wall = monotonic()
    calls = 0
    while True:
        result = relay(port)
        calls += 1
        if db.execute("SELECT count(*) FROM outbox WHERE event_id=ANY(%s) AND NOT acknowledged",
                      (list(ids),)).fetchone()[0] == 0:
            break
        require(monotonic()-wall < 30, "Slow worker failed to clear backlog")
        if not result["acknowledged"]:
            sleep(POLL)
    wall_ms = round((monotonic()-wall)*1000, 2)
    check(db, ids | others, ids)
    rows = db.execute("""SELECT id, count(*) FILTER (WHERE kind='attempt'),
        count(*) FILTER (WHERE kind='reclaim'), count(*) FILTER (WHERE kind='ack'),
        max(observed) FILTER (WHERE kind='ack') FROM slow_trace GROUP BY id ORDER BY id""").fetchall()
    require({r[0] for r in rows} == ids, "Mismatched trace identities")
    events = []
    for event_id, attempts, reclaims, acknowledgements, ack_time in rows:
        require(acknowledgements == 1 and attempts >= 1, "Invalid per-event trace")
        events.append({"id":event_id, "attempts":attempts, "expired_reclaims":reclaims,
                       "ack_ms":round((ack_time-started).total_seconds()*1000, 2)})
    ordered = sorted(e["ack_ms"] for e in events)
    return {"calls":calls, "drain_ms":wall_ms, "unique_effects":len(ids),
            "attempts":sum(e["attempts"] for e in events),
            "expired_reclaims":sum(e["expired_reclaims"] for e in events),
            "p95_ack_ms":ordered[math.ceil(.95*len(ordered))-1], "events":events}


def compare(db, ports, ids, others):
    runs = {name:[] for name in ports}
    for pair in range(4):
        order = list(ports) if pair % 2 else list(reversed(ports))
        for name in order:
            observed = trial(db, ports[name], ids, others)
            if pair:
                runs[name].append(observed)
    require(all(r["expired_reclaims"] > 0 for r in runs["cap100"]), "Baseline did not exercise expiry")
    return {name:{"trials":samples, "medians":{field:median(r[field] for r in samples)
                 for field in ("attempts","expired_reclaims","drain_ms","p95_ack_ms")}} for name,samples in runs.items()}


def owned_claim(db, ids):
    rows = claims(db, ids)
    tokens = {r[1] for r in rows}
    require(len(tokens) == 1 and None not in tokens and all(not r[2] and r[3] for r in rows),
            "Expected a live claim covering the fault fixture")
    token = tokens.pop()
    deadline = db.execute("SELECT min(lease_until) FROM outbox WHERE lease_token=%s",(token,)).fetchone()[0]
    return token, deadline


def killed(db, folder, survivor, ids):
    name = "small-crash"
    with service(folder,name,*options(SMALL_CAP,FAULT_LEASE_MS)) as (port,proc):
        with ThreadPoolExecutor(max_workers=1) as pool, gate(db,"payment-drill-"+name,"before_sink",7201):
            call = pool.submit(relay,port,FAULT)
            await_gate(db,"payment-drill-"+name)
            _, expires = owned_claim(db, ids)
            terminate(proc, hard=True)
            require(proc.returncode == -9, "Expected hard process termination")
            killed_at = db.execute("SELECT clock_timestamp()").fetchone()[0]
            try:
                call.result(timeout=10)
            except (RemoteDisconnected,OSError):
                pass
            else:
                raise AssertionError("Killed worker unexpectedly returned a response")
            early = relay(survivor,FAULT)
            require(early["acknowledged"] == early["newEffects"] == 0, "Abandoned live claim was stolen")
    start = monotonic()
    while not relay(survivor,FAULT)["acknowledged"]:
        require(monotonic()-start < 10, "Survivor did not recover expired claim")
        sleep(POLL)
    first_reclaim, last_ack, attempts = db.execute("""SELECT min(observed) FILTER (WHERE kind='reclaim'),
        max(observed) FILTER (WHERE kind='ack'), count(*) FILTER (WHERE kind='attempt') FROM slow_trace""").fetchone()
    require(first_reclaim >= expires and attempts == len(ids), "Incorrect recovery timing or effects")
    return {"killed_exit":proc.returncode, "early_acknowledgements":early["acknowledged"],
            "remaining_lease_ms_when_death_observed":round((expires-killed_at).total_seconds()*1000,2),
            "reclaim_after_db_expiry_ms":round((first_reclaim-expires).total_seconds()*1000,2),
            "last_ack_after_death_ms":round((last_ack-killed_at).total_seconds()*1000,2),
            "committed_delivery_attempts":attempts}


def stalled(db, folder, survivor, ids):
    with service(folder,"small-stall",*options(SMALL_CAP,FAULT_LEASE_MS)) as (port,_):
        with ThreadPoolExecutor(max_workers=2) as pool:
            with gate(db,"payment-drill-small-survivor","before_sink",7203):
                with gate(db,"payment-drill-small-stall","before_sink",7202):
                    stale = pool.submit(relay,port,FAULT)
                    await_gate(db,"payment-drill-small-stall")
                    old_token,expires = owned_claim(db,ids)
                    wait_expiry(db,ids)
                    current = pool.submit(relay,survivor,FAULT)
                    await_gate(db,"payment-drill-small-survivor")
                    new_token,_ = owned_claim(db,ids)
                    require(new_token != old_token, "Expired token reused")
                prior = stale.result(timeout=10)
                require(prior["acknowledged"] == 0 and prior["newEffects"] == 1, "Stale acknowledgement succeeded")
                require(all(r[1]==new_token and not r[2] for r in claims(db,ids)), "Stale owner changed replacement")
            fresh = current.result(timeout=10)
            require(fresh["acknowledged"] == len(ids), fresh)
    reclaims, attempts, observed = db.execute("""SELECT count(*) FILTER (WHERE kind='reclaim'),
        count(*) FILTER (WHERE kind='attempt'), min(observed) FILTER (WHERE kind='reclaim')
        FROM slow_trace""").fetchone()
    require(reclaims == len(ids) and attempts == len(ids)+1 and observed >= expires, "Unexpected stale retry trace")
    return {"stale_acknowledgements":0, "replacement_acknowledgements":fresh["acknowledged"],
            "committed_delivery_attempts":attempts, "expired_reclaims":reclaims}


def run():
    require(os.environ.get("RELAY_DRILL_DISPOSABLE")=="1" and os.environ.get("PAYMENTS_LOCK_MODE")=="PAYMENT",
            "Use scripts/postgres-drill.sh --relay-slow-sink")
    require(JAR.is_file(), "Build the service first")
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        folder = Path(tmp)
        def start(name, cap, lease_ms):
            return stack.enter_context(service(folder,name,*options(cap,lease_ms)))[0]
        fixed = start("slow-default",100,LEASE_MS)
        small = start("slow-four",SMALL_CAP,LEASE_MS)
        survivor = start("small-survivor",SMALL_CAP,FAULT_LEASE_MS)
        db = stack.enter_context(psycopg.connect(autocommit=True,client_encoding="UTF8"))
        db.execute("INSERT INTO merchants(id) VALUES (%s),(%s)", (OTHER,FAULT))
        primary = seed(fixed,DEFAULT_MERCHANT,32)
        peers = seed(small,OTHER,11)
        install_observer(db)
        measured = compare(db,{"cap100":fixed,"cap4":small},primary,peers)
        faults = seed(small,FAULT,SMALL_CAP)
        all_ids = primary | peers | faults
        install_gates(db)
        db.execute("TRUNCATE slow_trace")
        crash = killed(db,folder,survivor,faults)
        check(db,all_ids,primary|faults)
        reset_primary(db,faults)
        db.execute("TRUNCATE slow_trace")
        paused = stalled(db,folder,survivor,faults)
        check(db,all_ids,primary|faults)
        drain([survivor],OTHER)
        check(db,all_ids,all_ids)
        return {"postgres":db.info.server_version, "sink_delay_ms":SINK_MS, "lease_ms":LEASE_MS,
                "fault_lease_ms":FAULT_LEASE_MS, "idle_poll_ms":POLL*1000,"paired_comparison":measured,
                "killed_before_sink":crash, "stalled_then_resumed":paused,
                "peer_events_untouched_until_own_drain":len(peers), "exact_final_event_ids":len(all_ids)}


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
