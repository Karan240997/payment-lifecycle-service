"""Exercise PostgreSQL 40P01 with a real wait cycle and the service's bounded reservation retry."""
from concurrent.futures import ThreadPoolExecutor
import os
import subprocess
import time


def exercise(port, sql, write, expect, send):
    merchant = "demo-merchant"
    guard = f"merchant='{merchant}' AND kind='capture' AND idem_key='deadlock-capture'"
    payment = f"merchant='{merchant}' AND id='bench-0'"
    count_sql = "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()"
    before_deadlocks = int(sql(count_sql))
    before = expect(send(port,"/demo/audit"))
    sql(f"INSERT INTO payment_intent_locks VALUES ('{merchant}','capture','deadlock-capture')")
    args = [os.environ["PSQL_BIN"], "-XqAt", "-v", "ON_ERROR_STOP=1"]
    env = dict(os.environ, PGAPPNAME="payment-drill-blocker")
    blocker = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               text=True, env=env)
    try:
        # The blocker holds the payment first. The service acquires the idempotency guard first.
        blocker.stdin.write(f"BEGIN; SET LOCAL deadlock_timeout='15s'; SET LOCAL statement_timeout='20s'; "
                            f"SELECT id FROM payments WHERE {payment} FOR UPDATE;\n")
        blocker.stdin.flush()
        if blocker.stdout.readline().strip() != "bench-0":
            raise RuntimeError("blocker failed to lock the prepared payment")
        with ThreadPoolExecutor(max_workers=1) as worker:
            capture = worker.submit(write,port,"bench-0","capture","deadlock-capture",100)
            try:
                waiting = """SELECT count(*) FROM pg_stat_activity app
                    WHERE app.application_name='payment-drill-b' AND EXISTS
                    (SELECT 1 FROM pg_stat_activity blocker WHERE blocker.application_name='payment-drill-blocker'
                     AND blocker.pid=ANY(pg_blocking_pids(app.pid)))"""
                deadline = time.monotonic() + 7
                while int(sql(waiting)) == 0:
                    if time.monotonic() > deadline:
                        raise TimeoutError("application did not wait on the blocker")
                    time.sleep(.03)
                observed = sql("""SELECT app.wait_event_type || '/' || app.wait_event
                    FROM pg_stat_activity app WHERE app.application_name='payment-drill-b'
                    AND EXISTS (SELECT 1 FROM pg_stat_activity blk WHERE blk.application_name='payment-drill-blocker'
                      AND blk.pid=ANY(pg_blocking_pids(app.pid))) LIMIT 1""")
                # The app is already blocked on the payment. The second wait closes the actual cycle.
                out, err = blocker.communicate(f"SELECT idem_key FROM payment_intent_locks WHERE {guard} FOR UPDATE; COMMIT;\n",timeout=12)
                if blocker.returncode or "deadlock-capture" not in out:
                    raise RuntimeError("wrong deadlock victim or blocker failed: " + err)
                result = expect(capture.result(timeout=12))
            finally:
                if blocker.poll() is None:
                    blocker.kill()
                    blocker.wait()
    finally:
        if blocker.poll() is None:
            blocker.kill()
            blocker.wait()
    deadline = time.monotonic()+5
    while int(sql(count_sql)) == before_deadlocks and time.monotonic() < deadline:
        time.sleep(.1)
    delta = int(sql(count_sql))-before_deadlocks
    if delta != 1 or result["state"] != "SUCCEEDED":
        raise AssertionError((delta,result))
    after = expect(send(port,"/demo/audit"))
    state = expect(send(port,"/payments/bench-0"))
    if (after["processorEffects"]-before["processorEffects"],after["ledgerLines"]-before["ledgerLines"],
        after["unbalanced"],state["captured"],state["captureHeld"]) != (1,2,0,700,0):
        raise AssertionError((before,after,state))
    replay = expect(write(port,"bench-0","capture","deadlock-capture",100))
    if replay != result:
        raise AssertionError("retry changed result")
    return {"trace":{"operation_id":result["operationId"],
                     "observed_wait_before_cycle":observed,"database_deadlocks_before":before_deadlocks,
                     "database_deadlocks_after":before_deadlocks+delta,"api_final_state":result["state"],
                     "input_cents":100,"extra_ledger_lines":after["ledgerLines"]-before["ledgerLines"]},
            "database_deadlocks":delta,"client_submissions_before_success":1,
            "operation_id_preserved_on_replay":True,"extra_processor_effects":1,"extra_ledger_lines":2,
            "unbalanced_after_retry":after["unbalanced"]}
