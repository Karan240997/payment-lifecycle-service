import unittest

from threshold_rates import confusion, freeze


def plan(duty):
    return dict(predicted_horizon_duty=duty, merchants={
        "busy":dict(pilot_starts_per_second=16), "peer":dict(pilot_starts_per_second=12)})


class ThresholdTests(unittest.TestCase):
    def test_adjacent_even_rates_and_independent_merchant_offsets(self):
        original = plan(0.5)
        grid, bracketed, profiles = freeze(original)
        self.assertTrue(bracketed)
        self.assertEqual(len(grid), 45)
        self.assertEqual([p["rate"] for p in profiles.values()], [12,14])
        upper = profiles["upper"]["plan"]["merchants"]
        self.assertEqual((upper["busy"]["offset_from_cutoff"],upper["peer"]["offset_from_cutoff"]), (2,-9))
        self.assertNotIn("expected_starts", original["merchants"]["busy"])

    def test_unbracketable_grid_is_flagged(self):
        _, bracketed, profiles = freeze(plan(0))
        self.assertFalse(bracketed)
        self.assertEqual([p["rate"] for p in profiles.values()], [88,90])

    def test_count_and_final_confusion_can_differ(self):
        checks = {}
        for k,(expected,count_ok,eligible) in enumerate([(39,True,True),(40,True,False),(39,False,False)]):
            checks[k] = dict(forecast_starts=expected, arms={"on":dict(count_eligible=count_ok),
                                                              "off":dict(count_eligible=True)}, eligible=eligible)
        result = confusion({"lower":dict(blocks=[dict(checks=checks)])})
        self.assertEqual(result["count_only"]["counts"],dict(tp=1,tn=1,fp=0,fn=1))
        self.assertEqual(result["final"]["counts"],dict(tp=0,tn=1,fp=1,fn=1))
