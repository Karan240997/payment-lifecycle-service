"""Verify streaming, cancellation and one-snapshot parity on disposable PostgreSQL."""
from io import BytesIO
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter, sleep

import psycopg

from snapshot_audit import CHECKS, ROOT, encode_line, verify_export
from snapshot_drill import EXPECTED, FINALIZE, SEED

CLI = [sys.executable, str(ROOT / "scripts/snapshot_audit.py")]
STREAM = [*CLI, "--ndjson", "--fetch-size", "128"]
ROWS = 20_000


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def active_sessions(conn):
    return conn.execute("""SELECT count(*) FROM pg_stat_activity WHERE application_name='export-cancel-test'
                           AND xact_start IS NOT NULL""").fetchone()[0]


def cancel_reader(writer):
    env = {**os.environ, "PGAPPNAME": "export-cancel-test"}
    with subprocess.Popen(STREAM, stdout=subprocess.PIPE, env=env) as process:
        line = process.stdout.readline()
        require(json.loads(line)["type"] == "finding", "No streaming result before cancellation")
        require(active_sessions(writer) == 1, "Producer did not hold a live transaction")
        process.stdout.close()
        require(process.wait(timeout=10) != 0, "Interrupted producer succeeded")
    deadline = monotonic() + 5
    while active_sessions(writer) and monotonic() < deadline:
        sleep(.025)
    require(active_sessions(writer) == 0, "Canceled reader still holds a snapshot")
    rejects(line)


def rejects(data):
    try:
        verify_export(BytesIO(data))
    except ValueError:
        return
    raise AssertionError("Accepted an incomplete or corrupted export")


def compare_file(streamed, materialized):
    checks = json.loads(materialized.read_bytes())["checks"]
    with streamed.open("rb") as src:
        for name in CHECKS:
            for finding in checks[name]["findings"]:
                expected = {"type": "finding", "check": name, "finding": finding}
                require(json.loads(src.readline()) == expected, "Finding order or values changed")
        require(json.loads(src.readline())["type"] == "complete" and not src.read(1), "Extra findings")
    with streamed.open("rb") as src:
        return verify_export(src)


def measure(command, output):
    # wait4 reports the high-water RSS of this child only (KiB on Linux).
    with output.open("wb") as dest:
        start = perf_counter()
        pid = os.posix_spawn(sys.executable, command, os.environ,
                             file_actions=[(os.POSIX_SPAWN_DUP2, dest.fileno(), 1)])
        _, status, usage = os.wait4(pid, 0)
        elapsed = (perf_counter() - start) * 1000
    require(os.waitstatus_to_exitcode(status) == 0, "Audit process failed")
    return {"wall_ms": round(elapsed, 3), "peak_rss_kib": usage.ru_maxrss}


def run(folder, writer, benchmark):
    writer.execute((ROOT / "src/main/resources/schema.sql").read_text())
    writer.execute(SEED)
    empty = subprocess.check_output(STREAM)
    empty_trailer = verify_export(BytesIO(empty))
    require(not any(empty_trailer["counts"].values()), "Expected zero clean findings")
    rejects(b"")
    rejects(empty[:-1])
    rejects(empty + empty)
    rejects(empty.replace(b'"counts":', b'"counts":{},"counts":', 1))
    writer.execute("""INSERT INTO processor_effects
        SELECT 'orphan-'||lpad(i::text,5,'0'), repeat('c',64), i
        FROM generate_series(1,%s) i""", (ROWS,))
    cancel_reader(writer)
    materialized, streamed = folder / "report.json", folder / "report.ndjson"
    timings = {"json": [], "ndjson": []}
    for pair in range(3 if benchmark else 1):
        order = [("json", CLI, materialized), ("ndjson", STREAM, streamed)]
        for mode, command, path in order if pair % 2 == 0 else reversed(order):
            timings[mode].append(measure(command, path))
    before = compare_file(streamed, materialized)
    require(before["counts"] == {**dict.fromkeys(CHECKS, 0), "receipts": ROWS}, "Unexpected counts")
    contents = streamed.read_bytes()
    rejects(contents.replace(b"orphan-00001", b"orphan-00000", 1))
    rejects(contents[:contents.rfind(b"\n", 0, -1)+1])
    rejects(contents + b"extra\n")

    with subprocess.Popen(STREAM, stdout=subprocess.PIPE) as process:
        first = process.stdout.readline()
        require(json.loads(first)["type"] == "finding", "Expected pinned snapshot")
        with writer.transaction():
            writer.execute("DELETE FROM processor_effects WHERE id = 'orphan-00001'")
            writer.execute(FINALIZE)
        during = first + process.stdout.read()
        require(process.wait(timeout=10) == 0, "Concurrent export failed")
    require(during == contents, "Export included records from different snapshots")
    after_bytes = subprocess.check_output(STREAM)
    after = verify_export(BytesIO(after_bytes))
    require(after["counts"] == {**before["counts"], "receipts": ROWS - 1, "postings": 1},
            "Fresh export did not observe finalization")
    require(encode_line({"type": "finding", "check": "postings", "finding": EXPECTED}) in after_bytes.splitlines(True),
            "Missing incorrect-account posting")
    report = {"fetch_size": 128, "empty": empty_trailer, "precommit": before,
              "during_commit_matches": True, "postcommit": after, "active_transactions_after_cancel": 0}
    if benchmark:
        report["linux_client_process"] = {mode: {"samples": samples,
            "median_wall_ms": median(s["wall_ms"] for s in samples),
            "median_peak_rss_kib": median(s["peak_rss_kib"] for s in samples)}
            for mode, samples in timings.items()}
    return report


if __name__ == "__main__":
    if os.environ.get("SNAPSHOT_DRILL_DISPOSABLE") != "1":
        raise SystemExit("Run via scripts/postgres-drill.sh --audit-export")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True) as db:
        print(json.dumps(run(Path(tmp), db, os.environ.get("EXPORT_BENCHMARK") == "1"), indent=2))
