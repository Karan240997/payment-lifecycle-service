"""Measure local statement publication and kill a writer on each side of commit."""
import argparse
from collections import defaultdict
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

from checkpoint_drill import event
from manifest_drill import describe
import settlement_manifest as manifests
import settlement_projection as projection
from settlement_statement import publish


def make_feed(root, tenant, generation, indexes):
    data = [dict(event(index), merchant=tenant) for index in indexes]
    # Include a within-generation duplicate.
    data.append(data[0])
    split = len(data) // 2
    entries = []
    for ordinal, part in enumerate((data[:split], data[split:])):
        name = f"{tenant}-{generation}-{ordinal}.ndjson"
        raw = b"".join(json.dumps(record).encode()+b"\n" for record in part)
        entries.append(describe(name,raw))
        (root / name).write_bytes(raw)
    path = root / f"{tenant}-{generation}.json"
    path.write_text(json.dumps(dict(merchant=tenant,generation=generation,segments=entries)))
    return path, root / entries[-1]["file"], data


def expected(events):
    grouped = defaultdict(lambda: dict(events=0, captured=0, refunded=0))
    for item in {item["event_id"]:item for item in events}.values():
        row = grouped[item["currency"]]
        row["events"] += 1
        if item["kind"] == "capture":
            row["captured"] += item["minor"]
        elif item["kind"] == "refund":
            row["refunded"] += item["minor"]
    return [dict(currency=currency, net=row["captured"]-row["refunded"], **row)
            for currency,row in sorted(grouped.items())]


def check(document, events):
    envelope = json.loads(document)
    body = envelope["statement"]
    digest = hashlib.sha256(json.dumps(body, separators=(",",":"),sort_keys=True).encode()).hexdigest()
    assert digest == envelope["sha256"]
    assert body["totals"] == expected(events) and body["deliveries"] == len(events)
    assert body["unique_events"] == len(set(e["event_id"] for e in events))
    return digest


def killed_publication(database, path, mode):
    class CrashWriter(sqlite3.Connection):
        def __exit__(self, *args):
            if args[0] is not None:
                return super().__exit__(*args)
            if mode == "after":
                super().__exit__(*args)
            os.kill(os.getpid(), signal.SIGKILL)

    with closing(sqlite3.connect(database,factory=CrashWriter)) as db:
        db.execute("PRAGMA synchronous=FULL")
        publish(db,"sample",path)


def observe(root, n):
    database = root / "db"
    a, a_last, a_events = make_feed(root,"sample","a",range(n))
    b, b_last, b_events = make_feed(root,"sample","b",range(n//2, n+n//2))
    peer, _, peer_events = make_feed(root,"peer","a",range(5))
    # Delay each generation's final segment.
    a_last.rename(a_last.with_suffix(".hold"))
    b_last.rename(b_last.with_suffix(".hold"))
    with closing(projection.connect(database)) as db:
        for path in (a,b):
            assert not manifests.ingest(db,"sample",path)["complete"]
            try:
                publish(db,"sample",path)
            except ValueError as exc:
                assert "complete accepted" in str(exc)
            else:
                raise AssertionError("Published a partial feed")
        manifests.ingest(db,"peer",peer)
        peer_bytes = publish(db,"peer",peer)
        check(peer_bytes,peer_events)
        a_last.with_suffix(".hold").rename(a_last)
        assert manifests.ingest(db,"sample",a)["complete"]
        start = time.perf_counter()
        first = publish(db,"sample",a)
        initial_ms = (time.perf_counter()-start)*1000
        digest_a = check(first,a_events)
        b_last.with_suffix(".hold").rename(b_last)
        assert manifests.ingest(db,"sample",b)["complete"]
        for segment in root.glob("*.ndjson"):
            segment.unlink()
        observed = {}
        for mode in ("before","after"):
            process = subprocess.run([sys.executable,__file__,"--kill",str(database),str(b),mode])
            assert process.returncode == -signal.SIGKILL
            stored = db.execute("""SELECT document FROM settlement_statement
                WHERE merchant='sample' AND generation='b'""").fetchall()
            observed[mode] = len(stored)
            assert len(stored) == int(mode == "after")
        start = time.perf_counter()
        second = publish(db,"sample",b)
        retry_ms = (time.perf_counter()-start)*1000
        assert stored[0][0] == second
        digest_b = check(second,b_events)
        assert publish(db,"sample",a) == first and publish(db,"peer",peer) == peer_bytes
        merchant_events = db.execute("SELECT count(*) FROM journal WHERE merchant='sample'").fetchone()[0]
        assert merchant_events == n+n//2
    return dict(unique_per_generation=n, deliveries_per_generation=n+1, shared_ids=n//2,
                cumulative_merchant_events=merchant_events, partial_publications=0,
                visible_rows_after_kill=observed, first_publish_ms=round(initial_ms,3),
                durable_retry_ms=round(retry_ms,3), sha256_a=digest_a, sha256_b=digest_b,
                totals_a=expected(a_events),totals_b=expected(b_events))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--kill",nargs=3)
    args = parser.parse_args()
    if args.kill:
        database, path, mode = args.kill
        killed_publication(database,Path(path),mode)
    else:
        results = []
        for n in (256,4096):
            with tempfile.TemporaryDirectory() as directory:
                results.append(observe(Path(directory),n))
        print(json.dumps(dict(os=platform.system(),sqlite=sqlite3.sqlite_version,
                              python=platform.python_version(),observations=results),indent=2))
