import unittest

from export_budget import forecast, realized


def pilot(cycle):
    return dict(exports=[dict(export_start_ms=i*cycle, start_ms=(i+0.5)*cycle,
                              end_ms=(i+1)*cycle) for i in range(32)],
                lanes=[dict(merchant="test-busy", starts_in_horizon=100),
                       dict(merchant="test-peer", starts_in_horizon=60)])


class BudgetTests(unittest.TestCase):
    def test_forecast_uses_cycle_and_duty_separately(self):
        result = forecast(pilot(10), 6)
        self.assertEqual(result["budget"],900)
        self.assertEqual(result["merchants"]["busy"]["expected_starts"],50)
        self.assertFalse(result["merchants"]["peer"]["forecast_count_supported"])

    def test_capped_forecast_shortens_predicted_span(self):
        result = forecast(pilot(1),6)
        self.assertEqual((result["budget"], result["predicted_span_ms"]), (2048,2048))
        self.assertFalse(result["merchants"]["busy"]["forecast_count_supported"])
        self.assertEqual(forecast(pilot(500),6)["budget"],32)

    def test_early_cap_differs_from_exhaustion_at_boundary(self):
        plan = forecast(pilot(500), 6)
        treatment = {"exports":[{"end_ms":5999}]*32}
        result = dict(horizon_ms=6000, duty=0.4, merchants={})
        self.assertTrue(realized(plan,treatment,result)["early_budget_exhaustion"])
        treatment["exports"][-1]["end_ms"] = 6000
        self.assertFalse(realized(plan,treatment,result)["early_budget_exhaustion"])
