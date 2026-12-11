"""Exercise local verified publication during process death and competing database snapshots."""
from collections import Counter
from contextlib import contextmanager, ExitStack
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import platform
import signal
from statistics import median
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep

import psycopg

from export_drill import ROOT, ROWS, STREAM, rejects, require
from snapshot_audit import verify_export
from snapshot_drill import SEED

EXTRA = "INSERT INTO processor_effects VALUES ('marker', repeat('d',64), 1)"


@contextmanager
def publishing(dest, name, *options):
    env = {**os.environ, "PGAPPNAME": name}
    with subprocess.Popen([*STREAM, "--publish", str(dest), *options], env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


def wait_for_lock(db, name):
    deadline = monotonic() + 15
    while monotonic() < deadline:
        row = db.execute("""SELECT pid FROM pg_stat_activity WHERE application_name = %s
            AND wait_event_type = 'Lock' AND backend_xmin IS NOT NULL""", (name,)).fetchone()
        if row:
            return row[0]
        sleep(.015)
    raise AssertionError(f"{name} did not reach the blocked query")


def expect_success(proc):
    data, error = proc.communicate(timeout=15)
    require(proc.returncode == 0 and not data, f"Publisher failed: {error!r}")


def reference():
    data = subprocess.check_output(STREAM, timeout=15)
    verify_export(BytesIO(data))
    return data


def interrupted(db, dest, original):
    original_inode = dest.stat().st_ino
    leftovers = {}
    for method in ("terminate_backend", "kill_process"):
        with ExitStack() as stack:
            blocker = stack.enter_context(psycopg.connect())
            # Wait at the ledger query after the receipt check has emitted its findings.
            blocker.execute("LOCK TABLE ledger IN ACCESS EXCLUSIVE MODE")
            proc = stack.enter_context(publishing(dest, method))
            pid = wait_for_lock(db, method)
            stages = list(dest.parent.glob(".snapshot-audit-*.tmp"))
            require(len(stages) == 1 and stages[0].stat().st_size > 8192, "Missing partial staging file")
            if method == "terminate_backend":
                require(db.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0], "Termination failed")
            else:
                proc.kill()
            _, err = proc.communicate(timeout=10)
            require(proc.returncode != 0, f"Interrupted publisher succeeded: {err!r}")
        require(dest.stat().st_ino == original_inode and dest.read_bytes() == original, "Old report changed")
        stages = list(dest.parent.glob(".snapshot-audit-*.tmp"))
        leftovers[method] = len(stages)
        if method == "kill_process":
            require(len(stages) == 1, "Expected killed publisher to leave its unique staged file")
            rejects(stages[0].read_bytes())
            stages[0].unlink()  # The owner is known to have exited; never sweep active writers.
        else:
            require(not stages, "Handled error leaked a staging file")
    return leftovers


def sample_opens(dest, allowed, stop, seen, errors):
    while not stop.is_set():
        try:
            digest = sha256(dest.read_bytes()).hexdigest()
            if digest not in allowed:
                raise ValueError(f"Unknown version: {digest}")
            seen[digest] += 1
        except Exception as error:
            errors.append(str(error))
            return
        sleep(.003)


def race(db, dest, old, new):
    digests = [sha256(data).hexdigest() for data in (old, new)]
    seen, errors, stop = Counter(), [], Event()
    sampler = Thread(target=sample_opens, args=(dest, digests, stop, seen, errors))
    sampler.start()
    try:
        with ExitStack() as children:
            with psycopg.connect() as blocker:
                blocker.execute("LOCK TABLE ledger IN ACCESS EXCLUSIVE MODE")
                first = children.enter_context(publishing(dest, "older"))
                wait_for_lock(db, "older")
                os.kill(first.pid, signal.SIGSTOP)
                db.execute(EXTRA)
                second = children.enter_context(publishing(dest, "newer"))
                wait_for_lock(db, "newer")
            expect_success(second)
            require(dest.read_bytes() == new, "Newer publisher did not install its snapshot")
            # Give the sampling reader an opportunity to observe the intermediate version.
            deadline = monotonic() + 3
            while not seen[digests[1]] and monotonic() < deadline:
                sleep(.005)
            with dest.open("rb") as held:
                os.kill(first.pid, signal.SIGCONT)
                expect_success(first)
                require(held.read() == new, "Existing file descriptor changed beneath reader")
            require(dest.read_bytes() == old, "Last rename did not win")
    finally:
        stop.set()
        sampler.join()
    require(not errors and all(seen[d] for d in digests), f"Reader observations failed: {errors}, {seen}")
    return {"older": seen[digests[0]], "newer": seen[digests[1]]}


def timings(dest, expected):
    samples = {"redirect": [], "publish": []}
    for pair in range(3):
        for mode in (samples if pair % 2 == 0 else reversed(samples)):
            start = monotonic()
            if mode == "redirect":
                with dest.open("wb") as output:
                    subprocess.run(STREAM, stdout=output, stderr=subprocess.PIPE, check=True, timeout=15)
            else:
                subprocess.run([*STREAM, "--publish", str(dest)], capture_output=True, check=True, timeout=15)
            samples[mode].append(round((monotonic()-start)*1000, 1))
            require(dest.read_bytes() == expected, "Measured output changed")
    return {mode: {"wall_ms": values, "median_ms": median(values)} for mode, values in samples.items()}


def run(db, folder):
    dest = folder / "report.ndjson"
    db.execute((ROOT / "src/main/resources/schema.sql").read_text())
    db.execute(SEED)
    db.execute("""INSERT INTO processor_effects SELECT 'orphan-'||lpad(i::text,5,'0'), repeat('c',64), i
        FROM generate_series(1,%s) i""", (ROWS,))
    old = reference()
    subprocess.run([*STREAM, "--publish", str(dest)], timeout=15, check=True)
    require(dest.read_bytes() == old, "Initial publication failed")
    db.execute(EXTRA)
    new = reference()
    leftovers = interrupted(db, dest, old)
    db.execute("DELETE FROM processor_effects WHERE id='marker'")
    opens = race(db, dest, old, new)
    require(not list(folder.glob(".snapshot-audit-*.tmp")), "Unexpected remaining stage")
    return {"postgres": db.info.server_version, "linux_release": platform.release(),
            "filesystem": subprocess.check_output(["findmnt","-n","-o","FSTYPE","-T",str(folder)],text=True).strip(),
            "benchmark_findings": ROWS, "benchmark_bytes": len(old),
            "staging_files_after_interruption": leftovers, "concurrent_complete_opens": opens,
            "open_descriptor_retained_newer_snapshot": True, "last_rename_installed_older_snapshot": True}


if __name__ == "__main__":
    if os.environ.get("SNAPSHOT_DRILL_DISPOSABLE") != "1":
        raise SystemExit("Use scripts/postgres-drill.sh --audit-publish")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True) as db:
        folder = Path(tmp)
        result = run(db, folder)
        db.execute("DELETE FROM processor_effects WHERE id='marker'")
        result["three_alternating_pairs"] = timings(folder / "benchmark.ndjson", reference())
        print(json.dumps(result, indent=2))
