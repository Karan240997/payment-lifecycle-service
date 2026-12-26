"""Compare repeated settlement export windows with independent foreground controls."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter_ns, sleep

import psycopg

from export_foreground import operation
from settlement_export import export
from settlement_export_drill import payment
from settlement_manifest import ingest
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import check
from two_instance import quantile, require, service


def distribution(samples):
    values = [s["end_ms"] - s["start_ms"] for s in samples]
    summary = {"count": len(values)}
    for p, minimum in ((50, 1), (95, 40), (99, 100)):
        if len(values) >= minimum:
            summary[f"p{p}"] = quantile(values, p / 100)
    return summary


def compare(treatment, control):
    horizon = min(max(s["end_ms"] for s in arm["samples"]) for arm in (treatment, control))
    intervals = [(w["start_ms"], min(w["end_ms"], horizon)) for w in treatment["exports"]
                 if w["start_ms"] < horizon]
    def exposed(arm):
        return [s for s in arm["samples"] if any(s["end_ms"] > start and s["start_ms"] < end
                                                  for start, end in intervals)]
    on, off = distribution(exposed(treatment)), distribution(exposed(control))
    ratios = {k: on[k] / off[k] for k in ("p50","p95","p99") if k in on and k in off}
    return dict(horizon_ms=horizon, duty_cycle=sum(b-a for a,b in intervals)/horizon,
                matched_export=on, matched_control=off, window_ratios=ratios,
                whole_ratios={k: treatment["all"][k]/control["all"][k] for k in ("p50","p95","p99")})


def verified_rows(folder, required, allowed):
    """Each complete row must match HTTP evidence, occur once and include all required ids."""
    rows = []
    for segment in sorted(folder.glob("segment-*.ndjson")):
        rows.extend(json.loads(line) for line in segment.read_bytes().splitlines())
    observed = {row["event_id"] for row in rows}
    require(len(observed) == len(rows) and required <= observed, "missing or repeated event")
    require(all(allowed.get(row["event_id"]) == row for row in rows), "event payload mismatch")
    return rows


def arm(root, pg, ports, block, active, *, exports=8, spacing_ms=25, lane_size=64, workload=None):
    tag = f"w{block}-{int(active)}"
    busy, peer = tag+"-busy", tag+"-peer"
    pg.execute("INSERT INTO merchants(id) VALUES (%s),(%s)", (busy,peer))
    busy_lanes = 3 if workload is None else 2
    seeds = {tenant: [operation(ports[i%2],tenant,i,"authorize")[0] for i in range(n)]
             for tenant, n in ((busy,busy_lanes*lane_size),(peer,(4-busy_lanes)*lane_size))}
    origin = []
    barrier = Barrier(5, action=lambda: origin.append(perf_counter_ns()), timeout=30)
    def worker(lane):
        barrier.wait()
        merchant = busy if lane < busy_lanes else peer
        first = (lane if lane < busy_lanes else lane - busy_lanes) * lane_size
        def capture(j):
            return operation(ports[(lane+j)%2], merchant, first+j, "capture")
        if workload is None:
            return [capture(j) for j in range(lane_size)]
        return workload.drive(lane, merchant, origin[0], capture)


    windows = []
    with ThreadPoolExecutor(4) as pool:
        tasks = [pool.submit(worker, lane) for lane in range(4)]
        barrier.wait()
        if active:
            for index in range(exports):
                sleep(max(0, (origin[0] + index*spacing_ms*1_000_000 - perf_counter_ns())/1e9))
                if workload is not None and workload.expired(origin[0]):
                    break
                generation = f"snapshot-{index}"
                pinned = []
                before = perf_counter_ns()
                receipt = export(root/tag/generation, busy, generation, 64,
                                 snapshot_ready=lambda: pinned.append(perf_counter_ns()))
                after = perf_counter_ns()
                windows.append(dict(generation=generation, before=before, pin=pinned[0],
                                    after=after, receipt=receipt))
        calls = [item for task in tasks for item in task.result()]

    def ms(t):
        return (t-origin[0])/1e6
    totals = {}
    for tenant, initial in seeds.items():
        tenant_calls = [c for c in calls if c[0]["merchant"] == tenant]
        events = initial + [c[0] for c in tenant_calls]
        allowed = {e["event_id"]:e for e in events}
        require(len(allowed) == len(events), "duplicate HTTP operation ID")
        folder = root/tag/tenant
        export(folder, tenant, "final", 64)
        verified_rows(folder, set(allowed), allowed)
        path = folder/"manifest.json"
        with closing(connect(folder/"accepted.db")) as db:
            require(ingest(db,tenant,path)["complete"], "incomplete close")
            totals[tenant] = check(publish(db,tenant,path), events)
        if tenant == busy:
            for window in windows:
                snap = root/tag/window["generation"]
                # Pin timestamp follows snapshot acquisition. The outer call start is
                # a conservative lower bound for writes that must be represented.
                required = {e["event_id"] for e in initial}
                required.update(e["event_id"] for e,_,end in tenant_calls if end < window["before"])
                possible = {e["event_id"]:e for e in initial}
                possible.update((e["event_id"],e) for e,start,_ in tenant_calls if start <= window["pin"])
                rows = verified_rows(snap, required, possible)
                with closing(connect(snap/"accepted.db")) as db:
                    manifest = snap/"manifest.json"
                    require(ingest(db,tenant,manifest)["complete"], "incomplete snapshot")
                    check(publish(db,tenant,manifest), rows)
                segments = list(snap.glob("segment-*.ndjson"))
                require(len(segments) == window["receipt"]["segments"], "segment mismatch")
                window.update(start_ms=ms(window.pop("pin")), end_ms=ms(window.pop("after")),
                              export_start_ms=ms(window.pop("before")), bytes=sum(s.stat().st_size for s in segments),
                              manifest_bytes=(snap/"manifest.json").stat().st_size)
    samples = [dict(event=e, start_ms=ms(a), end_ms=ms(b)) for e,a,b in calls]
    return dict(block=block, active=active, exports=windows, samples=samples,
                all=distribution(samples), verified_closes=totals)


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    arms, blocks = [], []
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True,client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root,"window-a") as (a,_), service(root,"window-b") as (b,_):
            pg.execute("INSERT INTO merchants(id) VALUES ('window-warm')")
            for i in range(12):
                payment((a,b),"window-warm",i)
            for block in range(4):
                order = [False,True] if block%2 == 0 else [True,False]
                pair = {mode: arm(root,pg,(a,b),block,mode) for mode in order}
                arms.extend(pair.values())
                blocks.append(dict(block=block, order=order, **compare(pair[True],pair[False])))
    ratios = [b["window_ratios"].get("p95") for b in blocks]
    decision = ("hold" if any(v is not None and v>1.10 for v in ratios)
                else "inconclusive" if None in ratios else "further testing")
    return dict(arms=arms, comparisons=blocks, decision=decision)


if __name__ == "__main__":
    print(json.dumps(run(),separators=(",",":")))
