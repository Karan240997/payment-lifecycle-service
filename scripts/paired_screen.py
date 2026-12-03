"""Report within-pair effects for the frozen six-pair delayed-response experiment."""
import math
from fractions import Fraction
from statistics import median

PROFILES = ("baseline", "hot_payment")


def relative(candidate, control):
    if not all(math.isfinite(v) and v > 0 for v in (candidate, control)):
        raise ValueError("latencies and rates must be finite and positive")
    return float(100 * (Fraction(str(candidate)) / Fraction(str(control)) - 1))


def summarize(trials):
    pairs = {}
    for trial in trials:
        modes = pairs.setdefault(trial["pair"], {})
        mode = trial["locking_strategy"]
        if mode in modes or mode not in ("PAYMENT", "MERCHANT"):
            raise ValueError("duplicate or unexpected lock strategy")
        if trial["processor_reply_delay_ms"] != 20 or trial["payment_count"] != 256:
            raise ValueError("unexpected workload")
        audit = trial["after_killing_first_instance"]
        if audit != dict(finalized=1287, processorEffects=1287, inboxEffects=1287,
                         ledgerLines=2056, unbalanced=0, pendingOutbox=0):
            raise ValueError("financial audit mismatch")
        modes[mode] = trial
    if set(pairs) != set(range(1, 7)) or any(len(modes) != 2 for modes in pairs.values()):
        raise ValueError("six complete pairs required")
    results = {}
    for profile in PROFILES:
        changes = []
        for pair, modes in sorted(pairs.items()):
            control, candidate = (modes[m][profile] for m in ("MERCHANT", "PAYMENT"))
            changes.append(dict(pair=pair, throughput_pct=relative(candidate["requests_per_second"], control["requests_per_second"]),
                                p99_pct=relative(candidate["p99_client_ms"], control["p99_client_ms"])))
        speed = median(c["throughput_pct"] for c in changes)
        tail = median(c["p99_pct"] for c in changes)
        wins = sum(c["throughput_pct"] > 0 for c in changes)
        results[profile] = dict(pairs=changes, median_throughput_pct=speed, median_p99_pct=tail,
                                throughput_wins=wins, passes=wins >= 5 and speed >= 5 and tail <= 5)
    return dict(profiles=results, decision="test rollout" if all(p["passes"] for p in results.values()) else "retain merchant lock")
