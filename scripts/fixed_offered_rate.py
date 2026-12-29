"""Measure settlement export interference under matched per-merchant arrival schedules."""
import json
import os
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns, sleep

import psycopg

from duration_control import HORIZON_MS, POOL_SIZE, Workload, merchant_summary
from export_budget import PILOT_EXPORTS, forecast, realized
from request_start import compare_windows
from sustained_export import arm
from two_instance import require, service

SECONDS = 6
NS = 1_000_000_000


def select_rate(lanes):
    completed = {}
    for lane in lanes:
        merchant = lane["merchant"]
        completed[merchant] = completed.get(merchant, 0) + lane["completions_in_horizon"]
    # 30% of the slower merchant's completed rate per lane, rounded down.
    return max(2, min(60, 2 * (min(completed.values()) * 300 // HORIZON_MS)))


class ScheduledWork:
    def __init__(self, rate, clock=perf_counter_ns, pause=sleep):
        self.rate = rate
        self.clock = clock
        self.pause = pause
        self.lanes = [None] * 4

    def expired(self, origin):
        return self.clock() >= origin + SECONDS * NS

    def drive(self, lane, merchant, origin, capture):
        calls, slots = [], []
        interval = 2 * NS / self.rate
        for index in range(SECONDS * self.rate // 2):
            offset = (2 * index + lane % 2) * NS // self.rate
            due = origin + offset
            delay = due - self.clock()
            while delay > 0:
                self.pause(delay / NS)
                delay = due - self.clock()
            now = self.clock()
            row = {"slot": index, "due_ms": offset / 1e6, "dispatch_ms": (now - origin) / 1e6}
            if now - due >= interval or now >= origin + SECONDS * NS:
                row["skipped"] = True
            else:
                call = capture(index)
                calls.append(call)
                row.update(event_id=call[0]["event_id"], start_ms=(call[1] - origin) / 1e6,
                           end_ms=(call[2] - origin) / 1e6, late=call[1] - due > 1_000_000)
            slots.append(row)
        first = slots[0]["due_ms"] * 1e6
        last = slots[-1]["due_ms"] * 1e6
        end = origin + SECONDS * NS
        starts = sum(a < end for _, a, _ in calls)
        finishes = sum(b < end for _, _, b in calls)
        covered = bool(calls and calls[0][1] - origin < first + interval
                       and last <= calls[-1][1] - origin < SECONDS * NS)
        self.lanes[lane] = dict(merchant=merchant, lane=lane, covered=covered, slots=slots,
                                scheduled=len(slots), submitted=len(calls), completed=len(calls),
                                skipped=len(slots)-len(calls), late=sum(s.get("late",False) for s in slots),
                                starts_in_horizon=starts, completions_in_horizon=finishes,
                                starts_per_second=starts/SECONDS, completions_per_second=finishes/SECONDS)
        return calls


def scheduled_arm(root, pg, ports, block, active, rate, budget):
    work = ScheduledWork(rate)
    lane_size = SECONDS * rate // 2
    item = arm(root, pg, ports, block, active, exports=budget, spacing_ms=0,
               lane_size=lane_size, workload=work)
    item["lanes"] = work.lanes
    for lane in work.lanes:
        require(lane["submitted"] + lane["skipped"] == lane_size, "slot accounting")
    require(sum(lane["completed"] for lane in work.lanes) == len(item["samples"]), "capture accounting")
    return item


def run(calibrate_exports=False):
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    arms, comparisons = [], []
    exposure = {}
    budget = 512
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "rate-a") as (a, _), service(root, "rate-b") as (b, _):
            pilot = Workload(True)
            calibration = arm(root, pg, (a,b), "rate-pilot", False, lane_size=POOL_SIZE, workload=pilot)
            calibration["lanes"] = pilot.lanes
            rate = select_rate(pilot.lanes)
            if calibrate_exports:
                work = ScheduledWork(rate)
                export_pilot = arm(root, pg, (a,b), "export-pilot", True, exports=PILOT_EXPORTS,
                                   spacing_ms=0, lane_size=SECONDS*rate//2, workload=work)
                export_pilot["lanes"] = work.lanes
                plan = forecast(export_pilot, SECONDS)
                budget = plan["budget"]
                exposure = dict(export_pilot=export_pilot, forecast=plan)
            for block, order in enumerate(((False, True), (True, False))):
                pair = {}
                for active in order:
                    item = scheduled_arm(root, pg, (a,b), f"rate-{block}", active, rate, budget)
                    arms.append(item)
                    pair[active] = item
                result = compare_windows(pair[True], pair[False], SECONDS * 1000)
                result["merchants"] = {role: merchant_summary(pair, result, role) for role in ("busy", "peer")}
                if calibrate_exports:
                    result["exposure"] = realized(plan, pair[True], result)
                comparisons.append(result)
    return dict(seconds=SECONDS, offered_per_merchant_per_second=rate, pilot=calibration,
                arms=arms, comparisons=comparisons, **exposure)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--calibrate-exports", action="store_true")
    print(json.dumps(run(parser.parse_args().calibrate_exports), separators=(",", ":")))
