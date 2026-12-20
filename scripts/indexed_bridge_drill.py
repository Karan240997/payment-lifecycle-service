"""Counterbalance six paired bridge calls, then remove all source segments."""
from contextlib import closing
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from indexed_bridge import indexed_bridge
from settlement_bridge import bridge
from settlement_manifest import ingest, read_manifest
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import make_feed


def trial(root, n):
    dbpath = root / "acceptance.sqlite"
    args = ["merchant"]
    sources = []
    prep_ns = 0
    with closing(connect(dbpath)) as db:
        for generation, ids in (("opening", range(1,n+1)), ("closing", range(n+4))):
            path, _, _ = make_feed(root, "merchant", generation, ids)
            manifest, pin = read_manifest(path, "merchant")
            sources.extend(root / s["file"] for s in manifest["segments"])
            started = perf_counter_ns()
            ingest(db, "merchant", path)
            publish(db, "merchant", path)
            prep_ns += perf_counter_ns()-started
            args.extend([path,pin])
    calls = {"replay":lambda:bridge(*args), "indexed":lambda:indexed_bridge(dbpath,*args)}
    samples = {name:[] for name in calls}
    for i in range(6):
        results = {}
        for name in (reversed(calls) if i % 2 else calls):
            start = perf_counter_ns()
            results[name] = calls[name]()
            samples[name].append(round((perf_counter_ns()-start)/1e6,3))
        records = results["replay"].pop("records_scanned")
        assert results["replay"] == results["indexed"]
        assert results["indexed"]["added_ids"] == sorted(map(str,(0,n+1,n+2,n+3)))
    byte_count = sum(p.stat().st_size for p in sources)
    for p in sources:
        p.unlink()
    assert calls["indexed"]() == results["replay"]
    return dict(opening=n, closing=n+4, additions=4, replay_records=records,
                replay_segment_bytes=byte_count, indexed_segment_bytes=0,
                accepted_membership_rows=n+n+4, acceptance_publish_ms=round(prep_ns/1e6,3), paired_ms=samples,
                median_ms={name:median(times) for name,times in samples.items()})


if __name__ == "__main__":
    for size in (256,4096):
        with TemporaryDirectory() as tmp:
            print(json.dumps(trial(Path(tmp),size)))
