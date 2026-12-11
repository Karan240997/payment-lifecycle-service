"""Observe server snapshot release while the exporter remains blocked on a Linux pipe."""
from contextlib import contextmanager
import fcntl
from io import BytesIO
import json
import os
import platform
from select import select
import subprocess
from time import monotonic, sleep

import psycopg

from export_drill import CLI, ROOT, ROWS, STREAM, require
from snapshot_audit import limit_snapshot_idle, verify_export
from snapshot_drill import SEED

BUDGET_MS = 600
POLL = 0.025
CAPPED = [*STREAM, "--snapshot-idle-timeout-ms", str(BUDGET_MS)]


def elapsed_ms(start):
    return round((monotonic() - start) * 1000, 1)


@contextmanager
def producer(command):
    env = {**os.environ, "PGAPPNAME": "stall-probe"}
    with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          bufsize=0, pipesize=4096) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


def owns_snapshot(db):
    return db.execute("""SELECT EXISTS (SELECT FROM pg_stat_activity
        WHERE application_name = 'stall-probe' AND xact_start IS NOT NULL
          AND backend_xmin IS NOT NULL)""").fetchone()[0]


def stalled(db, reference, capped):
    with producer(CAPPED if capped else STREAM) as proc:
        require(select([proc.stdout], [], [], 10)[0], "No export output")
        first = proc.stdout.readline()
        start = monotonic()
        require(json.loads(first)["type"] == "finding", "Expected finding")
        require(owns_snapshot(db), "Missing pinned snapshot before stall")
        pipe_bytes = fcntl.fcntl(proc.stdout.fileno(), fcntl.F_GETPIPE_SZ)
        require(len(reference) > 100 * pipe_bytes, "Fixture must exceed pipe capacity")
        if capped:
            while owns_snapshot(db):
                require(elapsed_ms(start) < 3000, "Stalled snapshot exceeded test tolerance")
                sleep(POLL)
        else:
            sleep(2 * BUDGET_MS / 1000)
            require(owns_snapshot(db), "Control lost its snapshot")
        observed = elapsed_ms(start)
        require(proc.poll() is None, "Exporter exited before pipe was drained")
        drain_start = monotonic()
        rest, error = proc.communicate(timeout=15)
        result = {"observed_ms_from_first_finding": observed,
                  "exit_ms_after_drain_started": elapsed_ms(drain_start),
                  "pipe_bytes": pipe_bytes, "exit_code": proc.returncode}
        if capped:
            require(proc.returncode != 0 and b"idle-in-transaction timeout" in error,
                    f"Expected server idle timeout, got {error!r}")
            verify = subprocess.run([*CLI, "--verify-ndjson"], input=first+rest,
                                    capture_output=True, timeout=10)
            require(verify.returncode != 0 and b"Missing completion record" in verify.stderr,
                    "Partial stream did not fail verification as an incomplete export")
        else:
            require(proc.returncode == 0 and first+rest == reference, "Control export changed")
        return result


def paced(reference):
    with producer(CAPPED) as proc:
        chunks = bytearray()
        start = monotonic()
        while True:
            require(select([proc.stdout], [], [], 10)[0], "Slow reader stopped receiving output")
            chunk = proc.stdout.read(4096)
            if not chunk:
                break
            chunks.extend(chunk)
            sleep(.002)
        ms = elapsed_ms(start)
        require(proc.wait(timeout=10) == 0 and chunks == reference, "Paced export changed")
        require(ms > BUDGET_MS, "Paced run did not span the idle budget")
        return ms


def run(db):
    db.execute((ROOT / "src/main/resources/schema.sql").read_text())
    db.execute(SEED)
    db.execute("""INSERT INTO processor_effects
        SELECT 'orphan-'||lpad(i::text,5,'0'), repeat('c',64), i
        FROM generate_series(1,%s) i""", (ROWS,))
    with db.transaction():
        db.execute("SET LOCAL idle_in_transaction_session_timeout = '350ms'")
        limit_snapshot_idle(db, BUDGET_MS)
        require(db.execute("""SELECT setting::int FROM pg_settings
            WHERE name='idle_in_transaction_session_timeout'""").fetchone()[0] == 350,
                "Existing stricter timeout was relaxed")
    reference = subprocess.check_output(STREAM, timeout=15)
    trailer = verify_export(BytesIO(reference))
    require(trailer["counts"]["receipts"] == ROWS, "Unexpected finding count")
    control = stalled(db, reference, False)
    trials = [stalled(db, reference, True) for _ in range(3)]
    require(subprocess.check_output(CAPPED, timeout=15) == reference, "Fresh export changed")
    return {"postgres": db.info.server_version, "linux_release": platform.release(),
            "idle_budget_ms": BUDGET_MS, "observation_poll_ms": int(POLL * 1000),
            "fetch_size": 128, "export_bytes": len(reference), "reference": trailer,
            "uncapped_still_pinned": control, "capped_first_observed_released": trials,
            "paced_reader_complete_ms": paced(reference)}


if __name__ == "__main__":
    if os.environ.get("SNAPSHOT_DRILL_DISPOSABLE") != "1":
        raise SystemExit("Use scripts/postgres-drill.sh --audit-stall")
    with psycopg.connect(autocommit=True) as conn:
        print(json.dumps(run(conn), indent=2))
