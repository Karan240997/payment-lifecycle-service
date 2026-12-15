"""Exercise checkpoint recovery on synthetic immutable local feeds (Linux)."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import platform
import resource
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

import settlement_projection as projection


def event(index):
    return dict(merchant="sample", event_id=str(index), payment=str(index % 113),
                currency=("USD", "EUR")[index % 2], minor=index % 79 + 1,
                kind="refund" if index % 5 == 0 else "capture")


def worker(db_path, feed, fault, target):
    class Interruptible(sqlite3.Connection):
        commits = 0

        def __exit__(self, *args):
            self.commits += 1
            if fault == "before" and self.commits == target:
                os.kill(os.getpid(), signal.SIGKILL)
            result = super().__exit__(*args)
            if fault == "after" and self.commits == target:
                os.kill(os.getpid(), signal.SIGKILL)
            return result

    decoded = 0
    original = projection.records

    def observed(source, count):
        nonlocal decoded
        for record in original(source, count):
            decoded += 1
            yield record
        if fault != "none" and decoded == target * 128:
            print(json.dumps({"decoded_before_kill": decoded}), flush=True)

    projection.records = observed
    start = time.monotonic()
    with closing(sqlite3.connect(db_path, factory=Interruptible)) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.executescript(projection.SCHEMA)
        result = projection.replay(db, "sample", feed, 128)
    assert result["decoded"] == decoded
    print(json.dumps(dict(result, elapsed_ms=round((time.monotonic()-start)*1000, 3),
                          peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))


def run_worker(db, feed, mode, target):
    proc = subprocess.run([sys.executable, __file__, "--worker", str(db), str(feed),
                           mode, str(target)], capture_output=True, text=True)
    assert proc.returncode == (0 if mode == "none" else -signal.SIGKILL), proc.stderr
    return json.loads(proc.stdout)


def snapshot(db, merchant):
    projection.project(db, merchant)
    return projection.rows(db, merchant), projection.currency_totals(db, merchant)


def observe(directory, size):
    feed = directory / f"{size}.ndjson"
    with feed.open("w") as output:
        for i in range(size):
            print(json.dumps(event(i - 1 if i % 8 == 7 else i)), file=output)
    with closing(projection.connect(directory / f"full-{size}.db")) as db, feed.open() as stream:
        projection.accept(db, "sample", map(json.loads, stream))
        expected = snapshot(db, "sample")
    observations = []
    target = size // 256
    for mode in ("before", "after"):
        dest = directory / f"{size}-{mode}.db"
        with closing(projection.connect(dest)) as db:
            projection.accept(db, "peer", [dict(event(1), merchant="peer")])
            peer = snapshot(db, "peer")
        interrupted = run_worker(dest, feed, mode, target)
        with closing(projection.connect(dest)) as db:
            offset, durable = db.execute("SELECT next_byte,deliveries FROM feed_checkpoint").fetchone()
        assert durable == (target - int(mode == "before")) * 128
        resumed = run_worker(dest, feed, "none", 0)
        assert resumed["decoded"] == size-durable and resumed["complete"]
        overlap = interrupted["decoded_before_kill"] + resumed["decoded"] - size
        assert overlap == (128 if mode == "before" else 0)
        with closing(projection.connect(dest)) as db:
            assert snapshot(db, "sample") == expected and snapshot(db, "peer") == peer
        observations.append(dict(size=size, fault=mode, accepted_before_restart=durable,
                                 restart_byte=offset, decoded_twice=overlap,
                                 interrupted=interrupted, restart=resumed, totals=expected[1]))
    return observations


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", nargs=4)
    args = parser.parse_args()
    if args.worker:
        db_path, path, mode, target = args.worker
        worker(db_path, path, mode, int(target))
    else:
        with tempfile.TemporaryDirectory() as tmp:
            observations = [r for size in (4096, 32768) for r in observe(Path(tmp), size)]
            print(json.dumps(dict(platform=platform.system(), python=platform.python_version(),
                                  sqlite=sqlite3.sqlite_version, batch=128,
                                  observations=observations), indent=2))
