"""Test merchant eligibility forecasts on both sides of the 40-start gate."""
import argparse
import json
import os
from math import floor
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg

from export_budget import PILOT_EXPORTS, forecast
from fixed_offered_rate import SECONDS, scheduled_arm
from held_out_rates import measure_block
from two_instance import require, service
from pilot_band import predictions, score

PILOT_RATE = 16
CUTOFF = 40
ROUNDS = 4


def freeze(plan):
    grid = []
    for rate in range(2, 91, 2):
        counts = {role: floor(rate * SECONDS * plan["predicted_horizon_duty"]
                              * data["pilot_starts_per_second"] / PILOT_RATE)
                  for role, data in plan["merchants"].items()}
        grid.append(dict(rate=rate, counts=counts))
    below = sum(row["counts"]["busy"] < CUTOFF for row in grid)
    upper = max(1, min(len(grid)-1, below))
    profiles = {}
    for name, row in zip(("lower", "upper"), grid[upper-1:upper+1]):
        merchants = {}
        for role, count in row["counts"].items():
            merchants[role] = dict(plan["merchants"][role], expected_starts=count,
                                   offset_from_cutoff=count-CUTOFF, forecast_count_supported=count>=CUTOFF)
        profiles[name] = dict(rate=row["rate"], plan=dict(plan, merchants=merchants), blocks=[])
    return grid, 0 < below < len(grid), profiles


def confusion(profiles):
    matrices = {key: dict(tp=0, tn=0, fp=0, fn=0) for key in ("count_only", "final")}
    for profile in profiles.values():
        for block in profile["blocks"]:
            for check in block["checks"].values():
                predicted = check["forecast_starts"] >= CUTOFF
                count_met = all(arm["count_eligible"] for arm in check["arms"].values())
                for key, measured in (("count_only", count_met), ("final", check["eligible"])):
                    label = ("t" if predicted == measured else "f") + ("p" if predicted else "n")
                    matrices[key][label] += 1
    return {key: dict(counts=m, agreements=m["tp"]+m["tn"], total=sum(m.values()))
            for key, m in matrices.items()}


def run(repeat_pilots=False):
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "threshold-a") as (a, _), service(root, "threshold-b") as (b, _):
            ports = (a, b)
            pilot = scheduled_arm(root, pg, ports, "threshold-pilot", True, PILOT_RATE, PILOT_EXPORTS)
            first_plan = forecast(pilot, SECONDS)
            grid, bracketed, profiles = freeze(first_plan)
            additional_pilots = []
            if repeat_pilots:
                plans = [first_plan]
                for index in (2, 3):
                    extra = scheduled_arm(root, pg, ports, f"threshold-pilot-{index}", True,
                                          PILOT_RATE, PILOT_EXPORTS)
                    additional_pilots.append(extra)
                    plans.append(forecast(extra, SECONDS))
                for profile in profiles.values():
                    profile["predictions"] = {}
                    for role, merchant in profile["plan"]["merchants"].items():
                        values = predictions(plans, first_plan["budget"], profile["rate"],
                                             PILOT_RATE, SECONDS, role, CUTOFF)
                        require(values["counts"][0] == merchant["expected_starts"], "point forecast drift")
                        profile["predictions"][role] = values
            for round_index in range(ROUNDS):
                reverse = round_index % 2 == 1
                arm_order = (True, False) if reverse else (False, True)
                for name in reversed(profiles) if reverse else profiles:
                    p = profiles[name]
                    tag = f"threshold-{round_index}-{name}"
                    with TemporaryDirectory(dir=root) as trial:
                        p["blocks"].append(measure_block(Path(trial), pg, ports, tag, arm_order,
                                                         p["rate"], p["plan"]))
    result = dict(seconds=SECONDS, rounds=ROUNDS, cutoff=CUTOFF, pilot_rate=PILOT_RATE, pilot=pilot,
                bracketed=bracketed, grid=grid, profiles=profiles, agreement=confusion(profiles))
    if repeat_pilots:
        result.update(pilot_band_version=2, additional_pilots=additional_pilots, pilot_plans=plans, comparison=score(profiles, CUTOFF))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeat-pilots", action="store_true")
    print(json.dumps(run(parser.parse_args().repeat_pilots), separators=(",", ":")))
