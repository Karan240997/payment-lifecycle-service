"""Pair capture requests with and without an overlapping settlement export."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter_ns

import psycopg

from settlement_bridge import bridge
from settlement_export import export
from settlement_export_drill import payment
from settlement_manifest import ingest, read_manifest
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import check, expected
from two_instance import expect, quantile, require, send, service


def operation(port, tenant, i, kind):
    currency = ("EUR", "USD")[i % 2]
    amount = 1500 if kind == "authorize" else 100 + i
    key = f"{kind}-{i}"
    before = perf_counter_ns()
    response = send(port, f"/payments/p{i}/{kind}", "POST",
                    {"currency": currency, "amountMinor": amount}, key, merchant=tenant)
    after = perf_counter_ns()
    record = expect(response)
    require(record["state"] == "SUCCEEDED", record)
    event = dict(merchant=tenant, event_id=record["operationId"], payment=f"p{i}",
                 currency=currency, kind=kind, minor=amount)
    return event, before, after


def percentiles(rows):
    samples = [r["latency_ms"] for r in rows]
    return dict(count=len(samples), **{f"p{p}":quantile(samples,p/100) for p in (50,95,99)})


def trial(root, pg, ports, n, pair, overlap, *, calls_per_lane=4, segment_rows=1,
          measure_segments=False):
    busy = f"busy-{n}-{pair}-{int(overlap)}"
    peer = f"peer-{n}-{pair}-{int(overlap)}"
    if measure_segments:
        busy += f"-s{segment_rows:02}"
        peer += f"-s{segment_rows:02}"
    root = root / busy
    pg.execute("INSERT INTO merchants(id) VALUES (%s),(%s)", (busy, peer))
    initial = [operation(ports[i%2],busy,i,"authorize")[0] for i in range(n)]
    for i in range(calls_per_lane):
        operation(ports[i%2],peer,i,"authorize")
    barrier = Barrier(5, timeout=30)
    opening = root / "opening"
    timestamps = {}

    def opening_export():
        def pinned():
            if overlap:
                barrier.wait()
            timestamps["stream"] = perf_counter_ns()
        timestamps["start"] = perf_counter_ns()
        receipt = export(opening, busy, "opening", segment_rows, snapshot_ready=pinned)
        timestamps["end"] = perf_counter_ns()
        return receipt

    def worker(lane):
        barrier.wait()
        tenant = peer if lane == 3 else busy
        return [operation(ports[(lane+j)%2], tenant, j if lane==3 else calls_per_lane*lane+j, "capture")
                for j in range(calls_per_lane)]

    with ThreadPoolExecutor(5) as pool:
        if not overlap:
            receipt = opening_export()
        workers = [pool.submit(worker, lane) for lane in range(4)]
        if overlap:
            receipt = opening_export()
        else:
            barrier.wait()
        calls = [item for job in workers for item in job.result()]

    records = []
    for event, t0, t1 in calls:
        records.append(dict(event=event, latency_ms=(t1-t0)/1e6,
                            start_ms=(t0-timestamps["start"])/1e6, end_ms=(t1-timestamps["start"])/1e6,
                            overlaps=t1>timestamps["stream"] and t0<timestamps["end"],
                            finished_during=timestamps["stream"]<=t1<=timestamps["end"]))
    delta = [r["event"] for r in records if r["event"]["merchant"]==busy]
    closing_dir = root / "closing"
    export(closing_dir, busy, "closing", 1)
    args = []
    with closing(connect(root / "accepted.db")) as db:
        for folder, oracle in [(opening, initial), (closing_dir, initial+delta)]:
            path = folder / "manifest.json"
            require(ingest(db,busy,path)["complete"], "incomplete manifest")
            check(publish(db,busy,path), oracle)
            # Compare opening and closing membership, including every unchanged ID.
            rows = db.execute("SELECT event_id FROM statement_event WHERE merchant=? AND generation=?",
                              (busy,folder.name))
            require({r[0] for r in rows} == {e["event_id"] for e in oracle}, "member mismatch")
            args.extend((path, read_manifest(path,busy)[1]))
    result = bridge(busy,*args)
    require(result["added_ids"] == sorted(e["event_id"] for e in delta), "capture IDs differ")
    require([dict(currency=r["currency"], **r["change"]) for r in result["currencies"]] == expected(delta),
            "currency deltas differ")
    if measure_segments:
        paths = sorted(opening.glob("segment-*.ndjson"))
        sizes = [path.stat().st_size for path in paths]
        require(len(sizes) == receipt["segments"], "segment count mismatch")
        receipt.update(segment_rows=segment_rows, segment_bytes=sizes, ndjson_bytes=sum(sizes),
                       manifest_bytes=(opening / "manifest.json").stat().st_size)
    return dict(arm="on" if overlap else "off", pair=pair, opening_events=n, export=receipt,
                export_ms=(timestamps["end"]-timestamps["start"])/1e6,
                stream_ms=(timestamps["end"]-timestamps["stream"])/1e6, samples=records,
                overlaps=sum(r["overlaps"] for r in records),
                finished_during=sum(r["finished_during"] for r in records), bridge=result,
                all=percentiles(records), busy=percentiles([r for r in records if r["event"]["merchant"]==busy]),
                peer=percentiles([r for r in records if r["event"]["merchant"]==peer]))


def run():
    require(os.getenv("PROJECTION_DISPOSABLE")=="1", "use disposable PostgreSQL")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True,client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root,"export-bench-a") as (a,_), service(root,"export-bench-b") as (b,_):
            pg.execute("INSERT INTO merchants(id) VALUES ('warmup')")
            payment((a,b),"warmup",0)
            payment((b,a),"warmup",1)
            trials, pairs = [], []
            for size in (16,64):
                for pair, order in enumerate(((False,True),(True,False)),1):
                    runs = [trial(root,pg,(a,b),size,pair,arm) for arm in order]
                    trials.extend(runs)
                    by_arm = {r["arm"]:r for r in runs}
                    ratio = by_arm["on"]["all"]["p95"]/by_arm["off"]["all"]["p95"]
                    pairs.append(dict(opening=size,pair=pair,order=[r["arm"] for r in runs],
                                      p95_ratio=ratio,on_overlap=by_arm["on"]["overlaps"]))
    return dict(trials=trials,pairs=pairs,
                decision="further testing" if all(p["p95_ratio"]<=1.10 and p["on_overlap"] for p in pairs)
                         else "hold")


if __name__ == "__main__":
    print(json.dumps(run(),indent=2))
