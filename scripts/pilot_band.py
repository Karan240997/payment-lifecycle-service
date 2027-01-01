"""Compare a frozen point prediction with the range of three pilot predictions."""
from math import floor


BUFFER = 2


def buffered_decision(counts, cutoff):
    if min(counts) > cutoff + BUFFER:
        return True
    if max(counts) < cutoff - BUFFER:
        return False
    return None


def predictions(plans, budget, rate, pilot_rate, seconds, role, cutoff):
    if len(plans) != 3:
        raise ValueError("three disjoint pilot plans are required")
    counts = []
    for plan in plans:
        span = min(seconds * 1000, budget * plan["mean_cycle_ms"])
        horizon_duty = plan["pilot_duty"] * span / (seconds * 1000)
        starts = plan["merchants"][role]["pilot_starts_per_second"]
        counts.append(floor(rate * seconds * horizon_duty * starts / pilot_rate))
    low, high = min(counts), max(counts)
    if low >= cutoff:
        band = True
    elif high < cutoff:
        band = False
    else:
        band = None
    return dict(counts=counts, low=low, high=high, point=counts[0]>=cutoff, band=band,
                buffered=buffered_decision(counts, cutoff))


def metrics(decisions):
    cells = dict(tp=0, tn=0, fp=0, fn=0)
    abstained = 0
    for predicted, observed in decisions:
        if predicted is None:
            abstained += 1
        else:
            cell = ("t" if predicted == observed else "f") + ("p" if predicted else "n")
            cells[cell] += 1
    decided = sum(cells.values())
    total = decided + abstained
    correct = cells["tp"] + cells["tn"]
    return dict(confusion=cells, decided=decided, total=total, correct=correct, abstained=abstained,
                positive=cells["tp"]+cells["fp"], negative=cells["tn"]+cells["fn"],
                wrong=cells["fp"]+cells["fn"], coverage=decided/total if total else None,
                conditional_accuracy=correct/decided if decided else None,
                all_pair_accuracy=correct/total if total else None)


def score(profiles, cutoff=40):
    records = []
    for name, profile in profiles.items():
        for block in profile["blocks"]:
            for role, check in block["checks"].items():
                pred = profile["predictions"][role]
                records.append(dict(profile=name, block=block["block"], merchant=role,
                                    point=pred["point"], band=pred["band"],
                                    buffered=buffered_decision(pred["counts"], cutoff),
                                    boundary_failed=any(not a["boundary_eligible"] for a in check["arms"].values()),
                                    count_only=all(a["count_eligible"] for a in check["arms"].values()),
                                    final=check["eligible"]))
    scores = {gate: {model: metrics((row[model], row[gate]) for row in records)
                     for model in ("point", "band", "buffered")} for gate in ("count_only","final")}
    withdrawn = [row for row in records if row["band"] is not None and row["buffered"] is None]
    return dict(records=records, scores=scores, inclusive_buffer=[cutoff-BUFFER, cutoff+BUFFER],
                count_qualified_boundary_failures=sum(row["count_only"] and row["boundary_failed"]
                                                      for row in records),
                extra_abstentions=dict(total=len(withdrawn),
                                       correct_withheld=sum(row["band"] == row["final"] for row in withdrawn),
                                       errors_withheld=sum(row["band"] != row["final"] for row in withdrawn)))
