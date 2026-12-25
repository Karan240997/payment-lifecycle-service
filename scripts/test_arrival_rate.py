import unittest
from arrival_rate import plan
from request_start import compare_windows
from test_request_start import sample


class ArrivalRateTests(unittest.TestCase):
    def test_slow_pilot_caps_horizon_and_predicts_insufficient_support(self):
        pilot = dict(samples=[dict(end_ms=1000)] * 10,
                     exports=[dict(start_ms=0, end_ms=10), dict(start_ms=90,end_ms=100)])
        config = plan(pilot, pilot)
        self.assertEqual(config["horizon_ms"], 4000)
        self.assertEqual(config["lane_size"], 64)
        self.assertEqual(config["predicted_supported_blocks"], 0)

    def test_fast_pilot_caps_workload_and_preserves_rate_units(self):
        pilot = dict(samples=[dict(end_ms=100)] * 200,
                     exports=[dict(start_ms=0, end_ms=1)])
        config = plan(pilot, pilot)
        self.assertEqual(config["exports"], 192)
        self.assertEqual(config["starts_per_second"]["control"], 2000)
        self.assertEqual(config["lane_size"], 384)
        self.assertFalse(config["expected_spans"])
        self.assertEqual(config["predicted_supported_blocks"], 0)

    def test_expanded_horizon_changes_membership(self):
        arm = dict(block=0, samples=[sample(1,900,2500)],
                   exports=[dict(start_ms=800, end_ms=2050)])
        result = compare_windows(arm, arm, 2000)
        self.assertEqual(result["windows"], [(800,2000)])
        self.assertEqual(result["control"]["all"]["start"]["count"], 1)
