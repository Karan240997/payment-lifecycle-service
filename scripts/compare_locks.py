#!/usr/bin/env python3
"""Run a reversed-order paired control on the same runner, with fresh DBs and JVMs in every trial."""
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys

from paired_screen import summarize

ROOT = Path(__file__).resolve().parents[1]


def compare(pairs, payments, delay_ms):
    runs = []
    order = [mode for pair in range(pairs)
             for mode in (("MERCHANT","PAYMENT") if pair%2==0 else ("PAYMENT","MERCHANT"))]
    for i,mode in enumerate(order):
        pair = i//2+1
        env = dict(os.environ,PAYMENTS_LOCK_MODE=mode,COMPARE_BOTH_PROFILES="1",
                   HOT_PROFILE_FIRST=str(int(pair%2==0)),
                   DRILL_PAYMENT_COUNT=str(payments), DRILL_PROCESSOR_DELAY_MS=str(delay_ms))
        print(f"Starting isolated trial {i+1}/{len(order)} (pair {pair}): {mode}",file=sys.stderr,flush=True)
        raw = subprocess.check_output(["bash","scripts/postgres-drill.sh","--two-instance"],cwd=ROOT,env=env,text=True)
        run=json.loads(raw)
        run["pair"]=pair
        run["profile_order"]=["hot_payment","baseline"] if pair%2==0 else ["baseline","hot_payment"]
        runs.append(run)
    keys = ("requests_per_second","p95_client_ms","p99_client_ms","max_sampled_waiters")
    summary = {profile:{mode:{k:statistics.median(r[profile][k] for r in runs if r["locking_strategy"]==mode)
                              for k in keys} for mode in ("MERCHANT","PAYMENT")}
               for profile in ("baseline","hot_payment")}
    for run in runs:
        if run["cross_instance_races"] != runs[0]["cross_instance_races"] or run["after_killing_first_instance"] != runs[0]["after_killing_first_instance"]:
            raise AssertionError("correctness results changed between control and candidate")
    return {"order":order,"median_by_strategy":summary,"trials":runs}


def main():
    report = compare(5, 64, 0)
    # Preserve the published baseline and alternate the strategy/profile order
    # in the delayed scenario using a new database and new processes each trial.
    report["delayed_processor"] = compare(6, 256, 20)
    report["delayed_processor"]["paired_screen"] = summarize(report["delayed_processor"]["trials"])
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
