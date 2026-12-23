import unittest
from sustained_export import compare, distribution


class WindowTests(unittest.TestCase):
    def test_tail_support_thresholds(self):
        point = {"start_ms": 0, "end_ms": 1}
        for n, keys in [(0, []), (1, ["p50"]), (39, ["p50"]), (40, ["p50","p95"]),
                        (99, ["p50","p95"]), (100, ["p50","p95","p99"])]:
            self.assertEqual(set(distribution([point]*n)), {"count", *keys})

    def test_clip_to_common_horizon_and_count_spanning_request_once(self):
        samples = [dict(start_ms=a,end_ms=b) for a,b in [(0,2),(2,9),(10,12)]]
        def arm(samples):
            return dict(samples=samples, all={k: 1.0 for k in ("p50","p95","p99")})
        treatment = dict(arm(samples), exports=[dict(start_ms=2,end_ms=4),
                                                dict(start_ms=7,end_ms=11)])
        control = arm([dict(start_ms=0,end_ms=10)])
        result = compare(treatment, control)
        self.assertEqual(result["duty_cycle"], 0.5)
        self.assertEqual(result["matched_export"]["count"], 1)
        self.assertEqual(result["matched_control"]["count"], 1)
        self.assertNotIn("p95", result["window_ratios"])
