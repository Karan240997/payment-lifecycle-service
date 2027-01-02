"""Offline replay of pilot-band decisions. Uses only the Python standard library."""
import argparse
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import json
from math import ceil, floor, isfinite
from pathlib import Path
import sys

LIMIT = 32 * 1024 * 1024
ROLES = ("busy", "peer")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def same(actual, expected, label):
    require(actual == expected, f"{label} mismatch")


def shape(report):
    scores = report["comparison"]["scores"]["final"]
    version = report.get("pilot_band_version", 2 if "buffered" in scores else 1)
    require(version in (1, 2), "unsupported pilot-band version")
    models = ("point", "band", "buffered") if version == 2 else ("point", "band")
    same(set(scores), set(models), "model set")
    same([report[k] for k in ("seconds","rounds","cutoff","pilot_rate")], [6,4,40,16], "protocol")
    same(set(report["profiles"]), {"lower","upper"}, "profile set")
    return version, models


def windows(arm, cap):
    exports = arm["exports"]
    require(len(exports) <= cap, "export cap exceeded")
    starts, ends = [], []
    previous = 0
    for e in exports:
        require(previous <= e["export_start_ms"] <= e["start_ms"] <= e["end_ms"], "invalid export interval")
        starts.append(e["start_ms"])
        ends.append(e["end_ms"])
        previous = e["end_ms"]
    return starts, ends


def inspect_arm(arm, rate, exposure):
    """Match capture samples to slots and classify them by treatment pin intervals."""
    samples = {(s["event"]["merchant"], s["event"]["event_id"]): (s["start_ms"], s["end_ms"])
               for s in arm["samples"]}
    same(len(samples), len(arm["samples"]), "unique sample IDs")
    same([l["lane"] for l in arm["lanes"]], list(range(4)), "lane sequence")
    starts, ends = exposure
    counts = {role: dict(started=0, finished=0, exposed=0, first=[], last=[], covered=True)
              for role in ROLES}
    for lane in arm["lanes"]:
        n = lane["lane"]
        role = ROLES[n//2]
        merchant = lane["merchant"]
        require(merchant.endswith("-"+role), "merchant/lane mismatch")
        slots = lane["slots"]
        same(len(slots), 3*rate, "scheduled slot count")
        seen = []
        for i, s in enumerate(slots):
            due = ((2*i+n%2)*1_000_000_000//rate)/1e6
            same((s["slot"],s["due_ms"]), (i,due), "slot schedule")
            if s.get("skipped"):
                require("event_id" not in s, "skipped event")
                continue
            a,b = s["start_ms"],s["end_ms"]
            require(due <= s["dispatch_ms"] <= a <= b and isfinite(b), "invalid capture timing")
            same(samples.pop((merchant,s["event_id"]), None), (a,b), "slot/sample timing")
            seen.append(a)
            data = counts[role]
            data["started"] += a < 6000
            data["finished"] += b < 6000
            j = bisect_right(starts, a)-1
            data["exposed"] += j >= 0 and a < min(ends[j],6000)
        first, last = slots[0], slots[-1]
        edge = first["due_ms"] + 2000/rate
        first_miss = first.get("skipped") or first["start_ms"] >= edge
        last_miss = last.get("skipped") or last["start_ms"] >= 6000
        if first_miss:
            counts[role]["first"].append(n)
        if last_miss:
            counts[role]["last"].append(n)
        covered = bool(seen and seen[0] < edge and last["due_ms"] <= seen[-1] < 6000)
        same(lane["covered"], covered, "lane boundary")
        counts[role]["covered"] &= covered
    require(not samples, "sample missing from slot ledger")
    return counts


def calibration(arm):
    starts, ends = windows(arm, 32)
    require(bool(starts), "empty pilot")
    elapsed = ends[-1] - arm["exports"][0]["export_start_ms"]
    require(elapsed > 0, "invalid pilot cycle")
    cycle = elapsed / len(starts)
    duty = sum(b-a for a,b in zip(starts,ends))/elapsed
    counts = inspect_arm(arm, 16, (starts,ends))
    return cycle, duty, {r: counts[r]["started"]/6 for r in ROLES}


def forecast(cal, budget, rate, role):
    cycle,duty,starts = cal
    adjusted = duty*min(6000,budget*cycle)/6000
    return floor(rate*6*adjusted*starts[role]/16)


def summary(rows, model, gate, version):
    pairs = [(r[model],r[gate]) for r in rows if r[model] is not None]
    counts = Counter(pairs)
    tp,tn,fp,fn = [counts[p] for p in [(True,True),(False,False),(True,False),(False,True)]]
    decided,total,correct = len(pairs),len(rows),tp+tn
    result = dict(confusion=dict(tp=tp,tn=tn,fp=fp,fn=fn), decided=decided,total=total,
                  correct=correct,abstained=total-decided,coverage=decided/total,
                  conditional_accuracy=correct/decided if decided else None,all_pair_accuracy=correct/total)
    if version == 2:
        result.update(positive=tp+fp,negative=tn+fn,wrong=fp+fn)
    return result


def replay(report):
    version,models = shape(report)
    same(len(report["additional_pilots"]), 2, "pilot count")
    pilots = [calibration(p) for p in [report["pilot"],*report["additional_pilots"]]]
    budget = max(32,min(2048,ceil(9000/pilots[0][0])))
    same(len(report["pilot_plans"]),3,"pilot plan count")
    for pilot,cal,published in zip([report["pilot"], *report["additional_pilots"]],pilots,report["pilot_plans"]):
        cycle,duty,rates = cal
        requested = ceil(9000/cycle)
        cap = max(32,min(2048,requested))
        span = min(6000,cap*cycle)
        same(published,dict(pilot_exports=len(pilot["exports"]),mean_cycle_ms=cycle,pilot_duty=duty,
                            requested_exports=requested,budget=cap,absolute_cap=2048,predicted_span_ms=span,
                            predicted_horizon_duty=duty*span/6000,merchants={
                                r:dict(pilot_starts_per_second=rate,expected_starts=floor(rate*duty*span/1000),
                                       forecast_count_supported=floor(rate*duty*span/1000)>=40)
                                for r,rate in rates.items()}),"pilot plan")
    grid = [dict(rate=r,counts={role:forecast(pilots[0],budget,r,role) for role in ROLES})
            for r in range(2,91,2)]
    same(report["grid"], grid, "pilot grid")
    pivot = sum(row["counts"]["busy"] < 40 for row in grid)
    same(report["bracketed"], 0 < pivot < len(grid), "bracket support")
    pivot = min(44,max(1,pivot))
    records = []
    captures = exports = 0
    for name,row in zip(("lower","upper"), grid[pivot-1:pivot+1]):
        profile = report["profiles"][name]
        rate = row["rate"]
        same((profile["rate"],profile["plan"]["budget"]), (rate,budget), "frozen profile")
        predictions = {}
        for role in ROLES:
            ns = [forecast(p,budget,rate,role) for p in pilots]
            lo,hi = min(ns),max(ns)
            pred = dict(counts=ns,low=lo,high=hi,point=ns[0]>=40,
                        band=True if lo>=40 else False if hi<40 else None)
            if version == 2:
                pred["buffered"] = True if lo>42 else False if hi<38 else None
            same(profile["predictions"][role],pred,"frozen predictions")
            predictions[role] = pred
        frozen = dict(report["pilot_plans"][0], merchants={
            r:dict(report["pilot_plans"][0]["merchants"][r],expected_starts=n,offset_from_cutoff=n-40,
                   forecast_count_supported=n>=40) for r,n in row["counts"].items()})
        same(profile["plan"],frozen,"selected plan")
        same(len(profile["blocks"]),4,"pair count")
        for i,block in enumerate(profile["blocks"]):
            tag = f"threshold-{i}-{name}"
            same(block["block"],tag,"block identity")
            arms = block["arms"]
            same([a["active"] for a in arms], [bool(i%2),not bool(i%2)], "balanced arm order")
            on,off = sorted(arms,key=lambda a:not a["active"])
            span = windows(on,budget)
            same(off["exports"], [], "control exports")
            pinned = [(a,min(b,6000)) for a,b in zip(*span) if a < 6000]
            same([list(w) for w in pinned],block["comparison"]["windows"],"matched intervals")
            for active_arm in arms:
                same(active_arm["block"], tag, "arm identity")
            data = [inspect_arm(a,rate,span) for a in (on,off)]
            captures += sum(len(a["samples"]) for a in arms)
            exports += len(span[0])
            for role in ROLES:
                pred = predictions[role]
                measured = {}
                for label,side in zip(("treatment","control"),data):
                    d = side[role]
                    measured[label] = dict(exposed_starts=d["exposed"],signed_error=d["exposed"]-pred["counts"][0],
                                           count_eligible=d["exposed"]>=40,boundary_eligible=d["covered"],
                                           first_slot_misses=d["first"],last_slot_misses=d["last"],
                                           offered_per_second=rate,started_per_second=d["started"]/6,
                                           completed_per_second=d["finished"]/6)
                # The producer sums lane rates; compare that arithmetic at float precision.
                checks = block["checks"][role]
                for label, m in measured.items():
                    for k,v in m.items():
                        given = checks["arms"][label][k]
                        if k in ("started_per_second","completed_per_second"):
                            require(abs(given-v)<1e-10, "merchant rate mismatch")
                        else:
                            same(given,v,k)
                count_ok = all(v["count_eligible"] for v in measured.values())
                boundary = all(v["boundary_eligible"] for v in measured.values())
                final = count_ok and boundary
                same((checks["forecast_starts"],checks["eligible"]), (pred["counts"][0],final),"merchant eligibility")
                counts = [v["exposed_starts"] for v in measured.values()]
                covered = [v["boundary_eligible"] for v in measured.values()]
                comparison_row = block["comparison"]["merchants"][role]
                same((comparison_row["starts"],comparison_row["covered"],"start" in comparison_row["ratios"]),
                     (counts,covered,final),"merchant comparison")
                same(block["exposure"]["merchants"][role], dict(frozen["merchants"][role],
                     observed_starts=counts,eligible=final),"merchant exposure")
                record = dict(profile=name,block=tag,merchant=role,count_only=count_ok,final=final)
                record.update({m:pred[m] for m in models})
                if version == 2:
                    record["boundary_failed"] = not boundary
                records.append(record)
    comparison = report["comparison"]
    same(comparison["records"],records,"decision records")
    scores = {g:{m:summary(records,m,g,version) for m in models} for g in ("count_only","final")}
    same(comparison["scores"],scores,"score denominators")
    for gate, group in scores.items():
        point = group["point"]
        same(report["agreement"][gate],dict(counts=point["confusion"],agreements=point["correct"],total=16),
             "point agreement")
    if version == 2:
        same(comparison["inclusive_buffer"],[38,42],"buffer")
        same(comparison["count_qualified_boundary_failures"],sum(r["count_only"] and r["boundary_failed"] for r in records),"boundary failures")
        withdrawn = [r for r in records if r["band"] is not None and r["buffered"] is None]
        errors = sum(r["band"]!=r["final"] for r in withdrawn)
        same(comparison["extra_abstentions"],dict(total=len(withdrawn),errors_withheld=errors,
                                                   correct_withheld=len(withdrawn)-errors),"withdrawn decisions")
    return dict(version=version,captures=captures,exports=exports,merchant_pairs=len(records),models=list(models))


def load_report(path):
    with path.open("rb") as stream:
        raw = stream.read(LIMIT+1)
    require(len(raw)<=LIMIT, "input exceeds 32 MiB")
    return json.loads(raw),sha256(raw).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report",type=Path)
    args = parser.parse_args()
    try:
        data,digest = load_report(args.report)
        print(json.dumps(dict(**replay(data),sha256=digest)))
    except (ValueError,KeyError,IndexError,TypeError,OverflowError,RecursionError,OSError) as error:
        sys.exit(f"Replay failed: {error}")
