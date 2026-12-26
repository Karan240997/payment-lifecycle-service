"""Compare fixed-count and duration-limited workers with independent merchant lanes."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

import psycopg

from request_start import compare_windows
from sustained_export import arm
from two_instance import require, service

HORIZON_MS = 2000
POOL_SIZE = 192


class Workload:
    def __init__(self, timed, clock=perf_counter_ns):
        self.timed = timed
        self.clock = clock
        self.lanes = [None] * 4

    def expired(self, origin):
        return self.clock() >= origin + HORIZON_MS * 1_000_000

    def drive(self, lane, merchant, origin, capture):
        limit = POOL_SIZE if self.timed else 64
        calls = []
        submitted = 0
        while submitted < limit and (not self.timed or not self.expired(origin)):
            submitted += 1
            calls.append(capture(submitted - 1))
        horizon_end = origin + HORIZON_MS * 1_000_000
        end = self.clock()
        starts = sum(a < horizon_end for _, a, _ in calls)
        finishes = sum(b < horizon_end for _, _, b in calls)
        self.lanes[lane] = dict(merchant=merchant, submitted=submitted, completed=len(calls),
                                starts_in_horizon=starts, completions_in_horizon=finishes,
                                starts_per_second=starts*1000/HORIZON_MS,
                                completions_per_second=finishes*1000/HORIZON_MS,
                                last_completion_ms=(calls[-1][2]-origin)/1e6 if calls else None,
                                stop_ms=(end-origin)/1e6, cap_reached=submitted == limit,
                                stopped_before_horizon=end < horizon_end,
                                covered=bool(calls) and calls[-1][2] >= horizon_end)
        return calls


def merchant_summary(pair, result, role):
    groups = []
    coverage = []
    for active, side in ((True, "treatment"), (False, "control")):
        merchant, = [name for name in pair[active]["verified_closes"] if name.endswith("-"+role)]
        groups.append(result[side]["merchants"].get(merchant, {}))
        lanes = [l for l in pair[active]["lanes"] if l["merchant"] == merchant]
        coverage.append(len(lanes) == 2 and all(l["covered"] for l in lanes))
    on, off = groups
    ratios = {}
    for key in ("start", "whole"):
        if all("p95" in g.get(key, {}) for g in groups) and (key == "whole" or all(coverage)):
            ratios[key] = on[key]["p95"] / off[key]["p95"]
    return dict(covered=coverage, starts=[g.get("start", {}).get("count", 0) for g in groups],
                ratios=ratios)


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    arms, comparisons = [], []
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "duration-a") as (a, _), service(root, "duration-b") as (b, _):
            for rnd, drivers in enumerate((("fixed","timed"), ("timed","fixed"))):
                for driver in drivers:
                    pair = {}
                    block = f"duration-{rnd}-{driver}"
                    for active in ((False, True) if rnd == 0 else (True, False)):
                        work = Workload(driver == "timed")
                        item = arm(root, pg, (a,b), block, active, exports=192, spacing_ms=0,
                                   lane_size=POOL_SIZE, workload=work)
                        item["lanes"] = work.lanes
                        require(sum(l["submitted"] for l in work.lanes) == len(item["samples"]),
                                "capture accounting mismatch")
                        arms.append(item)
                        pair[active] = item
                    result = compare_windows(pair[True], pair[False], HORIZON_MS)
                    result["drivers"] = {role: merchant_summary(pair, result, role)
                                         for role in ("busy", "peer")}
                    comparisons.append(result)
    return dict(horizon_ms=HORIZON_MS, pool_per_lane=POOL_SIZE, arms=arms, comparisons=comparisons)


if __name__ == "__main__":
    print(json.dumps(run(), separators=(",", ":")))
