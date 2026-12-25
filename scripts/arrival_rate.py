"""Size an unseen start-window experiment from separate arrival and export pilots."""
import json
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg

from request_start import compare_windows
from settlement_export_drill import payment
from sustained_export import arm
from two_instance import require, service


def plan(pilot, control):
    rates = {}
    for name, trial in (("treatment", pilot), ("control", control)):
        span = max(s["end_ms"] for s in trial["samples"])
        rates[name] = 1000 * len(trial["samples"]) / span
    windows = pilot["exports"]
    span = windows[-1]["end_ms"]
    duty = sum(w["end_ms"] - w["start_ms"] for w in windows) / span
    require(0 < duty <= 1, "invalid calibration duty")
    cadence = span / len(windows)
    horizon = max(2000, min(4000, math.ceil(60000 / (min(rates.values()) * duty))))
    lane_size = max(64, min(384, math.ceil(1.25 * max(rates.values()) * horizon / 4000)))
    exports = max(8, min(192, math.ceil(horizon / cadence)))
    exposure = min(horizon, exports * cadence)
    counts = {name: min(4 * lane_size, rate * exposure / 1000) * duty
              for name, rate in rates.items()}
    spans = all(4000 * lane_size / r >= horizon for r in rates.values())
    return dict(starts_per_second=rates, duty=duty, cadence_ms=cadence,
                horizon_ms=horizon, lane_size=lane_size, exports=exports,
                expected_starts=counts, expected_spans=spans,
                predicted_supported_blocks=4 if spans and min(counts.values()) >= 40 else 0)


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use a disposable database")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True,client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "rate-a") as (a, _), service(root, "rate-b") as (b, _):
            ports = (a, b)
            pg.execute("INSERT INTO merchants(id) VALUES ('rate-warm')")
            for i in range(12):
                payment(ports, "rate-warm", i)
            control = arm(root, pg, ports, "calibration", False)
            pilot = arm(root, pg, ports, "calibration", True, exports=16, spacing_ms=0)
            config = plan(pilot, control)
            arms, comparisons = [], []
            for block in range(4):
                order = (False, True) if block % 2 == 0 else (True, False)
                pair = {mode: arm(root, pg, ports, block, mode, exports=config["exports"],
                                  spacing_ms=0, lane_size=config["lane_size"]) for mode in order}
                arms.extend(pair.values())
                result = compare_windows(pair[True], pair[False], config["horizon_ms"])
                result["merchant_start_counts"] = {
                    side: {merchant: stats["start"]["count"] for merchant, stats in result[side]["merchants"].items()}
                    for side in ("control", "treatment")}
                comparisons.append(result)
    ratios = [c["ratios"].get("start", {}).get("p95") for c in comparisons]
    supported = sum(r is not None for r in ratios)
    decision = ("hold" if any(r is not None and r > 1.10 for r in ratios) else
                "inconclusive" if supported < 4 else "further testing")
    return dict(calibration=dict(treatment=pilot, control=control), plan=config, arms=arms,
                comparisons=comparisons, realized_supported_blocks=supported, decision=decision)


if __name__ == "__main__":
    print(json.dumps(run(), separators=(",", ":")))
