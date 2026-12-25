"""Compare start-time and intersection exposure on independent two-merchant arms."""
import json
import math
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

import psycopg

from settlement_export_drill import payment
from sustained_export import arm, distribution
from two_instance import require, service

HORIZON = 300


def calibrate(windows):
    duration = median(w["end_ms"] - w["start_ms"] for w in windows)
    require(duration > 0, "empty pilot exposure")
    return duration, max(8, min(64, math.ceil(HORIZON / duration)))


def classify(samples, windows, horizon=HORIZON):
    membership = {}
    for sample in samples:
        start, end = sample["start_ms"], sample["end_ms"]
        groups = []
        if 0 <= start < horizon:
            groups.append("horizon")
            if any(a <= start < b for a,b in windows):
                groups.append("start")
            if any(start < b and a < end for a,b in windows):
                groups.append("intersection")
        membership[sample["event"]["event_id"]] = groups

    def summaries(group):
        summary = {"whole": distribution(group)}
        for key in ("horizon", "start", "intersection"):
            selected = [s for s in group if key in membership[s["event"]["event_id"]]]
            summary[key] = dict(distribution(selected), excluded=len(group)-len(selected))
        return summary
    tenants = sorted({s["event"]["merchant"] for s in samples})
    return dict(all=summaries(samples), merchants={t: summaries([
        s for s in samples if s["event"]["merchant"] == t]) for t in tenants}, membership=membership)


def compare_windows(treatment, control, horizon=HORIZON):
    windows = [(w["start_ms"], min(w["end_ms"], horizon)) for w in treatment["exports"]
               if w["start_ms"] < horizon]
    summaries = [classify(a["samples"], windows, horizon) for a in (treatment, control)]
    spans = [max(s["end_ms"] for s in a["samples"]) >= horizon for a in (treatment, control)]
    ratios = {}
    if all(spans):
        for key in ("whole", "horizon", "start", "intersection"):
            on, off = [s["all"][key] for s in summaries]
            ratios[key] = {p: on[p]/off[p] for p in ("p50","p95","p99") if p in on and p in off}
    return dict(block=treatment["block"], horizon_ms=horizon, spans_horizon=spans,
                windows=windows, duty=sum(b-a for a,b in windows)/horizon,
                treatment=summaries[0], control=summaries[1], ratios=ratios)


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    arms, comparisons = [], []
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True,client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root,"start-a") as (a,_), service(root,"start-b") as (b,_):
            ports = (a,b)
            pg.execute("INSERT INTO merchants(id) VALUES ('start-warm')")
            for i in range(12):
                payment(ports,"start-warm",i)
            pilot = arm(root,pg,ports,"pilot",True,exports=8,spacing_ms=0)
            duration, count = calibrate(pilot["exports"])
            for block in range(4):
                order = (False, True) if block % 2 == 0 else (True, False)
                pair = {mode: arm(root,pg,ports,block,mode,exports=count,spacing_ms=0)
                        for mode in order}
                arms.extend(pair.values())
                comparisons.append(compare_windows(pair[True],pair[False]))
    values = [c["ratios"].get("start",{}).get("p95") for c in comparisons]
    decision = ("hold" if any(v is not None and v>1.10 for v in values)
                else "inconclusive" if None in values else "further testing")
    return dict(pilot=pilot,pilot_median_ms=duration,exports_per_treatment=count,
                arms=arms,comparisons=comparisons,decision=decision)


if __name__ == "__main__":
    print(json.dumps(run(),separators=(",",":")))
