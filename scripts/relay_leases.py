"""Compare PostgreSQL outbox claims and exercise ownership transfer at actual JVM failure cuts."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.client import RemoteDisconnected
import json
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep

import psycopg

from relay_recovery import OTHER, check, drain, relay, reset_primary, seed
from two_instance import DEFAULT_MERCHANT, JAR, require, service, terminate

FAULT = "lease-recovery"
FAULT_MS = 2500
POLL = .025


def install_counters(db):
    db.execute("""CREATE TABLE relay_trace(kind text, id text, worker text);
        CREATE FUNCTION observe_lease_relay() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_TABLE_NAME='inbox' THEN
                INSERT INTO relay_trace VALUES ('attempt',NEW.event_id,current_setting('application_name'));
            ELSIF NEW.lease_token IS NOT NULL AND NEW.lease_token IS DISTINCT FROM OLD.lease_token THEN
                INSERT INTO relay_trace VALUES (CASE WHEN OLD.lease_token IS NULL THEN 'claim' ELSE 'reclaim' END,
                                                NEW.event_id,current_setting('application_name'));
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER attempts BEFORE INSERT ON inbox FOR EACH ROW EXECUTE FUNCTION observe_lease_relay();
        CREATE TRIGGER claims AFTER UPDATE OF lease_token ON outbox FOR EACH ROW EXECUTE FUNCTION observe_lease_relay()""")


def stats(db):
    totals = dict(db.execute("SELECT kind,count(*) FROM relay_trace GROUP BY kind").fetchall())
    shared = db.execute("""SELECT count(*) FROM
        (SELECT id FROM relay_trace WHERE kind='attempt' GROUP BY id HAVING count(DISTINCT worker)>1) s""").fetchone()[0]
    return {"attempts":totals.get("attempt",0), "first_claims":totals.get("claim",0),
            "expired_reclaims":totals.get("reclaim",0), "ids_attempted_by_both_workers":shared}


def sample_waits(stop, samples, errors):
    try:
        with psycopg.connect(autocommit=True) as conn:
            while not stop.is_set():
                n = conn.execute("""SELECT count(*) FROM pg_stat_activity
                    WHERE application_name LIKE 'payment-drill-%' AND wait_event_type='Lock'""").fetchone()[0]
                samples.append(n)
                stop.wait(POLL)
    except Exception as exc:
        errors.append(str(exc))


def compare(db, primary, others, modes):
    runs = {name:[] for name in modes}
    names = list(modes)
    for pair in range(4):
        # Both modes get untimed warmups; rotate/reverse measured order across the three blocks.
        order = names[pair:] + names[:pair]
        if pair % 2:
            order = list(reversed(order))
        for name in order:
            reset_primary(db, primary)
            db.execute("TRUNCATE relay_trace")
            check(db, primary | others, set())
            samples, errors, stop = [], [], Event()
            sampler = Thread(target=sample_waits, args=(stop,samples,errors))
            sampler.start()
            try:
                result = drain(modes[name])
            finally:
                stop.set()
                sampler.join()
            require(samples and not errors, errors or "Missing observer samples")
            check(db, primary | others, primary)
            result.update(stats(db))
            require(result["attempts"] >= len(primary) and result["expired_reclaims"] == 0, result)
            require(result["first_claims"] == (len(primary) if name.startswith("leased") else 0), result)
            result.update({"attempts_per_event":round(result["attempts"]/len(primary), 4),
                           "lock_samples":len(samples), "samples_with_lock_waiters":sum(n>0 for n in samples),
                           "max_lock_waiters":max(samples)})
            if pair:
                runs[name].append(result)
    return {k:{"trials":v, "median_ms":median(r["wall_ms"] for r in v),
               "median_attempts":median(r["attempts"] for r in v)} for k,v in runs.items()}


def install_gates(db):
    # Fault instrumentation only. Pause an independently committed sink or ack in a specific worker.
    db.execute("""CREATE TABLE lease_gate(worker text, phase text, gate_id integer);
        CREATE FUNCTION gate_lease_worker() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE gate_key integer;
        BEGIN
            SELECT gate_id INTO gate_key FROM lease_gate
            WHERE worker=current_setting('application_name') AND phase=TG_ARGV[0];
            IF FOUND THEN PERFORM pg_advisory_xact_lock(gate_key); END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER wait_before_delivery BEFORE INSERT ON inbox FOR EACH ROW
            EXECUTE FUNCTION gate_lease_worker('before_sink');
        CREATE TRIGGER wait_before_ack BEFORE UPDATE OF acknowledged ON outbox FOR EACH ROW
            WHEN (NEW.acknowledged AND NOT OLD.acknowledged) EXECUTE FUNCTION gate_lease_worker('after_sink')""")


@contextmanager
def gate(db, worker, phase, key):
    with psycopg.connect(autocommit=True) as blocker:
        blocker.execute("SELECT pg_advisory_lock(%s)", (key,))
        db.execute("INSERT INTO lease_gate VALUES (%s,%s,%s)", (worker,phase,key))
        try:
            yield
        finally:
            db.execute("DELETE FROM lease_gate WHERE gate_id=%s", (key,))
            blocker.execute("SELECT pg_advisory_unlock(%s)", (key,))


def await_gate(db, worker):
    deadline = monotonic()+15
    while monotonic()<deadline:
        if db.execute("""SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name=%s
            AND wait_event_type='Lock' AND wait_event='advisory')""", (worker,)).fetchone()[0]:
            return
        sleep(.01)
    raise AssertionError(f"Worker failed to reach gate: {worker}")


def claims(db, ids):
    return db.execute("""SELECT event_id, lease_token, acknowledged,
        lease_until > clock_timestamp() AS active FROM outbox WHERE event_id=ANY(%s) ORDER BY event_id""",
                      (list(ids),)).fetchall()


def wait_expiry(db, ids):
    deadline = monotonic()+10
    while monotonic()<deadline:
        if all(not row[3] for row in claims(db,ids)):
            return
        sleep(.015)
    raise AssertionError("Database-clock lease did not expire")


def restart_fixture(db, ids):
    reset_primary(db, ids)
    db.execute("TRUNCATE relay_trace")


def kill_cut(db, log_dir, survivor, ids, phase):
    name = "fault-"+phase.replace("_","-")
    worker = "payment-drill-"+name
    with service(log_dir,name,"--payments.relay-mode=LEASED",f"--payments.relay-lease-ms={FAULT_MS}") as (port,proc):
        with ThreadPoolExecutor(max_workers=1) as pool, gate(db,worker,phase,7101):
            lost = pool.submit(relay,port,FAULT)
            await_gate(db,worker)
            owned = claims(db,ids)
            require(all(x[1] and not x[2] and x[3] for x in owned), "Missing committed live claim")
            count = db.execute("SELECT count(*) FROM inbox WHERE event_id=ANY(%s)", (list(ids),)).fetchone()[0]
            require(count == int(phase=="after_sink"), "Incorrect sink cut")
            terminate(proc, hard=True)
            require(proc.returncode == -9, "Expected actual JVM SIGKILL")
            try:
                lost.result(timeout=10)
            except (RemoteDisconnected,OSError):
                pass
            else:
                raise AssertionError("Killed relay returned an HTTP response")
            early = relay(survivor,FAULT)
            require(early["newEffects"] == early["acknowledged"] == 0, "Survivor stole live lease")
    # SIGKILL closes a client socket, but PostgreSQL can finish an already-submitted
    # autocommit acknowledgement after the test gate opens. Observe that outcome.
    deadline = monotonic()+10
    while db.execute("""SELECT EXISTS(SELECT FROM pg_stat_activity
        WHERE application_name=%s AND state='active')""", (worker,)).fetchone()[0]:
        require(monotonic()<deadline, "Killed client still has an active database command")
        sleep(.015)
    committed_ack = sum(r[2] for r in claims(db,ids))
    require(committed_ack <= count, "Unexpected acknowledgement before retry")
    wait_expiry(db,ids)
    drain([survivor],FAULT)
    require(all(x[1] is None and x[2] for x in claims(db,ids)), "Uncleared lease after recovery")
    result = stats(db)
    require(result["expired_reclaims"] == len(ids)-committed_ack
            and result["attempts"] == len(ids)+count-committed_ack, result)
    return {**result, "inbox_effects_before_kill":count, "acks_committed_before_retry":committed_ack, "killed_exit":proc.returncode}


def stale_return(db, log_dir, survivor, ids):
    worker = "payment-drill-stale"
    options = ("--payments.relay-mode=LEASED", f"--payments.relay-lease-ms={FAULT_MS}")
    with service(log_dir,"stale",*options) as (port,_), ThreadPoolExecutor(max_workers=2) as pool:
        # Release A while B still holds the *replacement* claim and cannot have acknowledged anything.
        with gate(db,"payment-drill-leased-b","before_sink",7103):
            with gate(db,worker,"before_sink",7102):
                stale = pool.submit(relay,port,FAULT)
                await_gate(db,worker)
                first_owner = {r[1] for r in claims(db,ids)}
                wait_expiry(db,ids)
                fresh = pool.submit(relay,survivor,FAULT)
                await_gate(db,"payment-drill-leased-b")
                new_rows = claims(db,ids)
                new_owner = {r[1] for r in new_rows}
                require(len(first_owner)==len(new_owner)==1 and None not in new_owner
                        and new_owner.isdisjoint(first_owner), "Claim token did not rotate")
            stale_result = stale.result(timeout=15)
            require(stale_result["newEffects"] == 1 and stale_result["acknowledged"] == 0, stale_result)
            require(all(r[1] in new_owner and not r[2] for r in claims(db,ids)), "Stale owner modified newer lease")
        success = fresh.result(timeout=15)
        require(success["acknowledged"]==len(ids), success)
    result = stats(db)
    require(result["expired_reclaims"] == len(ids) and result["attempts"]==len(ids)+1, result)
    return {**result, "stale_acknowledgements":stale_result["acknowledged"], "replacement_acknowledgements":success["acknowledged"]}


def run():
    require(os.environ.get("RELAY_DRILL_DISPOSABLE")=="1" and os.environ.get("PAYMENTS_LOCK_MODE")=="PAYMENT",
            "Use scripts/postgres-drill.sh --relay-leases")
    require(JAR.is_file(), "Build the application first")
    with TemporaryDirectory() as directory, ExitStack() as stack:
        log_dir = Path(directory)
        def start(name, mode):
            return stack.enter_context(service(log_dir,name,"--payments.relay-mode="+mode))[0]
        a,b = start("base-a","OVERLAP"),start("base-b","OVERLAP")
        c,d = start("leased-a","LEASED"),start("leased-b","LEASED")
        db = stack.enter_context(psycopg.connect(autocommit=True,client_encoding="UTF8"))
        db.execute("INSERT INTO merchants(id) VALUES (%s),(%s)", (OTHER,FAULT))
        others = seed(b,OTHER,117)
        install_counters(db)
        modes = {"overlap_single":[a],"overlap_dual":[a,b],"leased_single":[c],"leased_dual":[c,d]}
        reports = {}
        for size in (240,960):
            primary = seed(a,DEFAULT_MERCHANT,size)
            reports[str(size)] = compare(db,primary,others,modes)
        install_gates(db)
        faults = seed(a,FAULT,9)
        all_ids = primary|others|faults
        cuts = {}
        for phase in ("before_sink","after_sink"):
            restart_fixture(db,faults)
            cuts[phase] = kill_cut(db,log_dir,d,faults,phase)
            check(db,all_ids,primary|faults)
        restart_fixture(db,faults)
        cuts["stale_return"] = stale_return(db,log_dir,d,faults)
        check(db,all_ids,primary|faults)
        drain([d],OTHER)
        check(db,all_ids,all_ids)
        return {"postgres":db.info.server_version,"batch_limit":100,"benchmark_lease_ms":30000,
                "failure_lease_ms":FAULT_MS,"lock_poll_ms":POLL*1000,"comparisons":reports,
                "cuts":cuts,"peer_events_untouched_until_explicit_drain":len(others),
                "exact_final_event_ids_checked":len(all_ids)}


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
