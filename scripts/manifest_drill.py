"""Exercise a four-segment settlement feed, missing segment and corrupt redelivery."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import platform
import sqlite3
import tempfile
import time

from checkpoint_drill import event, snapshot
import settlement_manifest as manifest
import settlement_projection as projection


def describe(name, raw):
    return dict(file=name, records=raw.count(b"\n"), sha256=hashlib.sha256(raw).hexdigest())


def measure(db, path):
    start = time.perf_counter()
    result = manifest.ingest(db, "sample", path)
    return dict(result, elapsed_ms=round((time.perf_counter()-start)*1000, 3))


def observe(root, size):
    raws = []
    entries = []
    for part in range(4):
        events = []
        for i in range(part*size, (part+1)*size):
            # Redeliver the prior segment's last event at each boundary.
            index = i-1 if i and i % size == 0 else i
            events.append(event(index))
        raw = b"".join(json.dumps(record).encode() + b"\n" for record in events)
        entries.append(describe(f"segment-{part}.ndjson", raw))
        raws.append(raw)
        if part != 1:
            (root / entries[-1]["file"]).write_bytes(raw)
    path = root / "manifest.json"
    path.write_text(json.dumps(dict(merchant="sample",generation="close",segments=entries)))
    with closing(projection.connect(root / "oracle.db")) as oracle:
        projection.accept(oracle, "sample", (json.loads(line) for raw in raws for line in raw.splitlines()))
        expected = snapshot(oracle, "sample")
    with closing(projection.connect(root / "consumer.db")) as db:
        projection.accept(db, "peer", [dict(event(0),merchant="peer")])
        peer = snapshot(db, "peer")
        gap = measure(db, path)
        assert not gap["complete"] and gap["verified_segments"] == 1
        middle = root / entries[1]["file"]
        middle.write_bytes(raws[1][:raws[1].rindex(b"\n",0,-1)+1])
        try:
            measure(db, path)
        except ValueError as err:
            assert "count or digest" in str(err)
        else:
            raise AssertionError("Truncation was accepted")
        prefix = db.execute("SELECT verified,deliveries FROM settlement_generation").fetchone()
        journal = db.execute("SELECT count(*) FROM journal WHERE merchant='sample'").fetchone()[0]
        assert prefix == (1,size) and journal == size
        middle.write_bytes(raws[1])
        resumed = measure(db, path)
        repeat = measure(db, path)
        assert resumed["complete"] and resumed["decoded_this_run"] == 3*size
        assert repeat["complete"] and repeat["decoded_this_run"] == 0
        assert gap["accepted_this_run"] + resumed["accepted_this_run"] == 4*size-3
        assert snapshot(db, "sample") == expected and snapshot(db, "peer") == peer
    return dict(records_per_segment=size, gap=gap, after_truncation=dict(verified=prefix[0],
                deliveries=prefix[1], journal_rows=journal), resumed=resumed, repeat=repeat,
                payment_currency_rows=len(expected[0]), currency_totals=expected[1])


if __name__ == "__main__":
    observations = []
    for size in (256,4096):
        with tempfile.TemporaryDirectory() as directory:
            observations.append(observe(Path(directory), size))
    print(json.dumps(dict(platform=platform.system(), python=platform.python_version(),
                          sqlite=sqlite3.sqlite_version, observations=observations), indent=2))
