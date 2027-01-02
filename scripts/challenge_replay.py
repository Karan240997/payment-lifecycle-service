"""Check four isolated report mutations against the normal offline replay entry point."""
import argparse
from pathlib import Path

from replay_report import load_report, replay


def challenge(path):
    report, _ = load_report(path)
    replay(report)
    p = report["profiles"]["lower"]
    b = p["blocks"][0]
    arm = b["arms"][0]
    slot = next(s for lane in arm["lanes"] for s in lane["slots"] if "start_ms" in s)
    prediction = p["predictions"]["busy"]
    flags = b["checks"]["busy"]["arms"]["control"]
    score = report["comparison"]["scores"]["final"]["point"]
    for label, obj, key, change, expected in (
        ("forecast",prediction,"point",not prediction["point"],"frozen predictions"),
        ("slot clock",slot,"end_ms",slot["end_ms"]+1,"slot/sample timing"),
        ("boundary flag",flags,"boundary_eligible",not flags["boundary_eligible"],"boundary_eligible"),
        ("denominator",score,"total",score["total"]+1,"score denominators"),
    ):
        original = obj[key]
        obj[key] = change
        try:
            replay(report)
        except ValueError as exc:
            if expected not in str(exc):
                raise
            print(f"Rejected {label}: {exc}")
        else:
            raise AssertionError(f"Accepted altered {label}")
        finally:
            obj[key] = original


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report",type=Path)
    challenge(parser.parse_args().report)
