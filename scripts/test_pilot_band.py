import unittest

from pilot_band import metrics, predictions


def plan(duty, cycle=10):
    return dict(pilot_duty=duty, mean_cycle_ms=cycle, merchants={"busy": {"pilot_starts_per_second":16}})


class BandTests(unittest.TestCase):
    def decide(self, plans):
        return predictions(plans, 1000, 10, 16, 6, "busy", 40)

    def test_range_includes_boundary_at_40(self):
        self.assertTrue(self.decide([plan(2/3)]*3)["band"])
        self.assertFalse(self.decide([plan(.6)]*3)["band"])
        row = self.decide([plan(.6),plan(2/3),plan(.7)])
        self.assertIsNone(row["band"])
        self.assertFalse(row["point"])
        self.assertEqual(row["counts"], [36,40,42])

    def test_same_budget_limits_each_pilot_independently(self):
        row = self.decide([plan(1),plan(1, 3),plan(1)])
        self.assertEqual(row["counts"], [60,30,60])

    def test_abstentions_stay_in_all_pair_denominator(self):
        row = metrics([(True,True), (None,False), (True,False)])
        self.assertEqual((row["coverage"],row["conditional_accuracy"],row["all_pair_accuracy"]),
                         (2/3,1/2,1/3))
        row = metrics([(None,True)])
        self.assertIsNone(row["conditional_accuracy"])
        self.assertEqual((row["abstained"],row["all_pair_accuracy"]), (1,0))
