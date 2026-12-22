"""Counterbalanced capture latency study for two export segment sizes."""
from itertools import permutations
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg

from export_foreground import trial
from settlement_export_drill import payment
from two_instance import require, service


def compare(block, order, runs):
    control = runs["control"]["all"]
    comparisons = {}
    for size in ("1", "64"):
        arm = runs[size]
        ratios = {metric: arm["all"][metric] / control[metric] for metric in ("p95", "p99")}
        if arm["overlaps"] == 0:
            outcome = "inconclusive"
        elif ratios["p95"] > 1.10:
            outcome = "hold"
        else:
            outcome = "within budget"
        comparisons[size] = dict(ratios, overlaps=arm["overlaps"], outcome=outcome)
    return dict(block=block, order=order, versus_control=comparisons,
                batch64_to_batch1_p95=runs["64"]["all"]["p95"] / runs["1"]["all"]["p95"],
                batch64_to_batch1_export=runs["64"]["export_ms"] / runs["1"]["export_ms"])


def screen(blocks, size):
    pairs = [block["versus_control"][size] for block in blocks]
    if any(p["outcome"] == "hold" for p in pairs):
        return "hold"
    if any(p["outcome"] == "inconclusive" for p in pairs):
        return "inconclusive"
    return "further testing"


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable PostgreSQL database")
    trials, blocks = [], []
    with TemporaryDirectory() as directory, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(directory)
        with service(root, "batch-a") as (a, _), service(root, "batch-b") as (b, _):
            pg.execute("INSERT INTO merchants(id) VALUES ('batch-warmup')")
            for number in range(12):
                payment((a, b), "batch-warmup", number)
            for block, order in enumerate(permutations(("control", "1", "64")), 1):
                runs = {}
                for arm in order:
                    rows = 64 if arm == "control" else int(arm)
                    sample = trial(root, pg, (a, b), 128, block, arm != "control",
                                   calls_per_lane=32, segment_rows=rows, measure_segments=True)
                    require(sample["all"]["count"] == 128, "incomplete foreground sample")
                    runs[arm] = sample
                    trials.append(dict(sample, treatment=arm))
                blocks.append(compare(block, order, runs))
    return dict(trials=trials, blocks=blocks, decisions={size: screen(blocks, size) for size in ("1", "64")})


if __name__ == "__main__":
    print(json.dumps(run(), separators=(",", ":")))
