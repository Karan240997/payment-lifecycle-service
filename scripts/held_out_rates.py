"""Check exposure forecasts on fresh merchants at three scheduled rates."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg

from duration_control import POOL_SIZE, Workload, merchant_summary
from export_budget import PILOT_EXPORTS, forecast, realized
from fixed_offered_rate import SECONDS, scheduled_arm, select_rate
from request_start import compare_windows
from sustained_export import arm
from two_instance import require, service


def profile_rates(pilot_rate):
    base = max(4, min(60, pilot_rate // 2 * 2))
    return dict(low=max(2, base // 4 * 2), baseline=base, high=min(90, (3 * base + 3) // 4 * 2))


def merchant_diagnostics(pair, role, expected, summary, rate):
    arms = {}
    for index, (active, label) in enumerate(((True, "treatment"), (False, "control"))):
        lanes = [lane for lane in pair[active]["lanes"] if lane["merchant"].endswith("-" + role)]
        require(len(lanes) == 2, "missing merchant lane")
        first_misses = []
        last_misses = []
        for lane in lanes:
            first, last = lane["slots"][0], lane["slots"][-1]
            if first.get("skipped") or first["start_ms"] >= first["due_ms"] + 2000 / rate:
                first_misses.append(lane["lane"])
            if last.get("skipped") or last["start_ms"] >= SECONDS * 1000:
                last_misses.append(lane["lane"])
        observed = summary["starts"][index]
        arms[label] = dict(exposed_starts=observed, signed_error=observed - expected,
                           count_eligible=observed >= 40, boundary_eligible=summary["covered"][index],
                           first_slot_misses=first_misses, last_slot_misses=last_misses,
                           offered_per_second=rate,
                           started_per_second=sum(l["starts_per_second"] for l in lanes),
                           completed_per_second=sum(l["completions_per_second"] for l in lanes))
    return dict(forecast_starts=expected, arms=arms, eligible="start" in summary["ratios"])


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "held-a") as (a, _), service(root, "held-b") as (b, _):
            ports = (a, b)
            work = Workload(True)
            calibration = arm(root, pg, ports, "held-rate-pilot", False, lane_size=POOL_SIZE, workload=work)
            calibration["lanes"] = work.lanes
            profiles = {}
            for name, rate in profile_rates(select_rate(work.lanes)).items():
                pilot = scheduled_arm(root, pg, ports, name+"-pilot", True, rate, PILOT_EXPORTS)
                profiles[name] = dict(rate=rate, export_pilot=pilot, plan=forecast(pilot, SECONDS), blocks=[])
            for index, order in enumerate((list(profiles), list(reversed(profiles)))):
                for name in order:
                    profile = profiles[name]
                    rate, plan = profile["rate"], profile["plan"]
                    block = f"held-{index}-{name}"
                    arm_order = (False, True) if index == 0 else (True, False)
                    pair = {active: scheduled_arm(root, pg, ports, block, active, rate, plan["budget"])
                            for active in arm_order}
                    result = compare_windows(pair[True], pair[False], SECONDS * 1000)
                    result["merchants"] = {role: merchant_summary(pair, result, role)
                                           for role in ("busy", "peer")}
                    checks = {role: merchant_diagnostics(pair, role, plan["merchants"][role]["expected_starts"],
                                                         summary, rate)
                              for role, summary in result["merchants"].items()}
                    profile["blocks"].append(dict(block=block, arms=list(pair.values()), comparison=result,
                                                  exposure=realized(plan, pair[True], result), checks=checks))
    return dict(seconds=SECONDS, rate_pilot=calibration, profiles=profiles)


if __name__ == "__main__":
    print(json.dumps(run(), separators=(",", ":")))
