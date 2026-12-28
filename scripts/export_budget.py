"""Preregistered settlement exposure forecast and realized coverage diagnostics."""
from math import ceil, floor

PILOT_EXPORTS = 32
MAX_EXPORTS = 2048


def forecast(pilot, seconds):
    windows = pilot["exports"]
    if not windows or seconds <= 0:
        raise ValueError("a positive horizon and measured pilot exports are required")
    elapsed = windows[-1]["end_ms"] - windows[0]["export_start_ms"]
    if elapsed <= 0:
        raise ValueError("pilot export train must have positive duration")
    cycle = elapsed / len(windows)
    duty = sum(w["end_ms"] - w["start_ms"] for w in windows) / elapsed
    requested = ceil(1.5 * seconds * 1000 / cycle)
    budget = min(MAX_EXPORTS, max(PILOT_EXPORTS, requested))
    span = min(seconds * 1000, budget * cycle)
    merchants = {}
    for role in ("busy", "peer"):
        starts = sum(lane["starts_in_horizon"] for lane in pilot["lanes"]
                     if lane["merchant"].endswith("-" + role))
        rate = starts / seconds
        expected = floor(rate * duty * span / 1000)
        merchants[role] = dict(pilot_starts_per_second=rate, expected_starts=expected,
                               forecast_count_supported=expected >= 40)
    return dict(pilot_exports=len(windows), mean_cycle_ms=cycle, pilot_duty=duty,
                requested_exports=requested, budget=budget, absolute_cap=MAX_EXPORTS,
                predicted_span_ms=span, predicted_horizon_duty=duty*span/(seconds*1000),
                merchants=merchants)


def realized(plan, treatment, comparison):
    snapshots = treatment["exports"]
    end = snapshots[-1]["end_ms"] if snapshots else 0
    horizon = comparison["horizon_ms"]
    return dict(exports=len(snapshots), last_export_end_ms=end,
                early_budget_exhaustion=len(snapshots) == plan["budget"] and end < horizon,
                covered_through_horizon=end >= horizon, realized_duty=comparison["duty"],
                merchants={role: dict(**plan["merchants"][role], observed_starts=data["starts"],
                                      eligible="start" in data["ratios"])
                           for role, data in comparison["merchants"].items()})
