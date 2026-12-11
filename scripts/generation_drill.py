"""Exercise conditional publication by real processes on a disposable local database."""
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
from select import select
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic

import psycopg

from atomic_export_drill import EXTRA, expect_success, publishing, reference, wait_for_lock
from export_drill import ROOT, ROWS, STREAM, require
from snapshot_drill import SEED

DELETE_MARKER = "DELETE FROM processor_effects WHERE id = 'marker'"


def digest(data):
    return sha256(data).hexdigest()


def conditional(dest, expectation, code):
    result = subprocess.run([*STREAM, "--publish", str(dest), "--expect-generation", expectation],
                            capture_output=True, timeout=15)
    require(result.returncode == code and not result.stdout, f"Unexpected return: {result!r}")
    if code == 3:
        require(b"Publication conflict:" in result.stderr, "Missing conflict diagnostic")


def race(db, dest, expectation, old, new):
    # Lock the second audit query so each child pins a distinct snapshot before either publishes.
    with ExitStack() as children:
        with psycopg.connect() as blocker:
            blocker.execute("LOCK TABLE ledger IN ACCESS EXCLUSIVE MODE")
            first = children.enter_context(publishing(dest, "expect-older", "--expect-generation", expectation))
            wait_for_lock(db, "expect-older")
            db.execute(EXTRA)
            second = children.enter_context(publishing(dest, "expect-newer", "--expect-generation", expectation))
            wait_for_lock(db, "expect-newer")
        outcomes = []
        for proc in (first, second):
            output, error = proc.communicate(timeout=15)
            require(not output, "Unexpected publication stdout")
            if proc.returncode == 3:
                require(b"Publication conflict:" in error, "Missing conflict diagnostic")
            outcomes.append(proc.returncode)
    require(sorted(outcomes) == [0, 3], f"Expected exactly one winner: {outcomes}")
    installed = (old, new)[outcomes.index(0)]
    require(dest.read_bytes() == installed, "Installed bytes differ from winning snapshot")
    inode = dest.stat().st_ino
    conditional(dest, expectation, 3)
    require(dest.stat().st_ino == inode and dest.read_bytes() == installed, "Stale retry replaced report")
    require(not list(dest.parent.glob(".snapshot-audit-*.tmp")), "Conflict leaked staging file")
    db.execute(DELETE_MARKER)
    return {"older_exit": outcomes[0], "newer_exit": outcomes[1], "winning_sha256": digest(installed)}


def killed_holder(dest, prior, next_bytes):
    # Stop only the test child's actual publish call immediately before the kernel rename.
    shim = """
import os, signal, sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
from snapshot_audit import publish_export
def pause_at_replace(*args):
    print("ready", flush=True)
    signal.pause()
with patch("snapshot_audit.os.replace", pause_at_replace):
    publish_export(Path(sys.argv[2]), 128, expected_generation=sys.argv[3])
"""
    cmd = [sys.executable, "-c", shim, str(ROOT / "scripts"), str(dest), digest(prior)]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as holder:
        try:
            require(select([holder.stdout], [], [], 15)[0] and holder.stdout.readline() == b"ready\n",
                    "Publisher failed to reach pre-rename hook")
            probe = subprocess.run(["flock", "--nonblock", "--conflict-exit-code", "3",
                                    str(dest.parent), "true"], timeout=5)
            require(probe.returncode == 3, "Publisher did not hold the directory lock")
            require(dest.read_bytes() == prior, "Pre-rename publisher changed destination")
        finally:
            holder.kill()
            holder.communicate(timeout=5)
    stages = list(dest.parent.glob(".snapshot-audit-*.tmp"))
    require(len(stages) == 1, "Expected an abandoned verified stage")
    conditional(dest, digest(prior), 0)
    require(dest.read_bytes() == next_bytes, "Fresh publisher failed after owner death")
    stages[0].unlink()
    return {"lock_probe_exit_while_held": probe.returncode, "killed_publisher_exit": holder.returncode,
            "orphan_stages": len(stages), "recovery_exit": 0}


def benchmark(dest, prior, current):
    samples = {"unconditional": [], "conditional": []}
    for pair in range(3):
        for mode in (samples if pair % 2 == 0 else reversed(samples)):
            dest.write_bytes(prior)  # Nonconcurrent setup, outside timed region.
            args = [*STREAM, "--publish", str(dest)]
            if mode == "conditional":
                args += ["--expect-generation", digest(prior)]
            start = monotonic()
            subprocess.run(args, capture_output=True, check=True, timeout=15)
            samples[mode].append(round((monotonic() - start)*1000, 1))
            require(dest.read_bytes() == current, "Incorrect measured output")
    return {mode: {"wall_ms": values, "median_ms": median(values)} for mode, values in samples.items()}


def run(db, folder):
    dest = folder / "current.ndjson"
    db.execute((ROOT/"src/main/resources/schema.sql").read_text())
    db.execute(SEED)
    empty = reference()
    db.execute("""INSERT INTO processor_effects SELECT 'orphan-'||lpad(i::text,5,'0'),repeat('c',64),i
        FROM generate_series(1,%s) i""", (ROWS,))
    old = reference()
    db.execute(EXTRA)
    new = reference()
    db.execute(DELETE_MARKER)
    absent, existing = [], []
    for _ in range(3):
        dest.unlink(missing_ok=True)
        conditional(dest, digest(empty), 3)
        require(not dest.exists(), "Stale first publication unexpectedly created a file")
        absent.append(race(db, dest, "missing", old, new))
        dest.write_bytes(empty)
        existing.append(race(db, dest, digest(empty), old, new))
    dest.write_bytes(new)
    recovery = killed_holder(dest, new, old)
    # A content precondition allows unchanged bytes and recognizes a restored earlier generation.
    conditional(dest, digest(old), 0)
    db.execute(EXTRA)
    conditional(dest, digest(old), 0)
    db.execute(DELETE_MARKER)
    conditional(dest, digest(new), 0)
    conditional(dest, digest(old), 0)
    require(dest.read_bytes() == old, "Restored content was not recognized")
    return {"postgres": db.info.server_version, "linux_release": platform.release(),
            "filesystem": subprocess.check_output(["findmnt","-n","-o","FSTYPE","-T",str(folder)],text=True).strip(),
            "missing_races": absent, "existing_races": existing, "killed_holder": recovery,
            "snapshot_findings": ROWS, "predecessor_bytes": len(new), "successor_bytes": len(old),
            "restored_digest_accepted": True, "paired_benchmark": benchmark(dest, new, old)}


if __name__ == "__main__":
    if os.environ.get("SNAPSHOT_DRILL_DISPOSABLE") != "1":
        raise SystemExit("Use scripts/postgres-drill.sh --audit-generation")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True) as db:
        print(json.dumps(run(db, Path(tmp)), indent=2))
