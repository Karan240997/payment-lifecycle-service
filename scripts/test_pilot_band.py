import unittest

from pilot_band import buffered_decision, metrics, predictions, score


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

    def test_inclusive_buffer_and_split_votes(self):
        for count in (38, 40, 42):
            self.assertIsNone(buffered_decision([count]*3, 40))
        self.assertTrue(buffered_decision([43, 46, 49], 40))
        self.assertFalse(buffered_decision([33, 35, 37], 40))
        self.assertIsNone(buffered_decision([35, 44, 45], 40))

    def test_extra_abstentions_keep_boundary_failures_and_all_pair_denominator(self):
        profile = {"predictions":{"busy":dict(point=True,band=True,counts=[40,42,44])}, "blocks":[]}
        for index, boundary in enumerate((True, False)):
            arm = dict(count_eligible=True, boundary_eligible=boundary)
            check = dict(eligible=boundary, arms={"treatment":arm, "control":arm})
            profile["blocks"].append(dict(block=index, checks={"busy":check}))
        result = score({"upper":profile})
        self.assertEqual(result["count_qualified_boundary_failures"],1)
        self.assertEqual(result["extra_abstentions"],dict(total=2,correct_withheld=1,errors_withheld=1))
        row = result["scores"]["final"]["buffered"]
        self.assertEqual((row["positive"],row["negative"],row["abstained"],row["wrong"]), (0,0,2,0))
        self.assertEqual(row["all_pair_accuracy"],0)
        self.assertIsNone(row["conditional_accuracy"])
