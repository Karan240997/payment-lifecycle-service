import unittest

from held_out_rates import merchant_diagnostics, profile_rates


class ProfileTests(unittest.TestCase):
    def test_profiles_are_even_distinct_and_bounded(self):
        for base in range(0, 100):
            low, mid, high = profile_rates(base).values()
            self.assertTrue(2 <= low < mid < high <= 90)
            self.assertTrue(all(rate % 2 == 0 for rate in (low,mid,high)))
        self.assertEqual(profile_rates(18), dict(low=8, baseline=18, high=28))

    def test_count_and_boundary_are_independent(self):
        lanes = [dict(merchant="test-busy", lane=i, starts_per_second=3, completions_per_second=2,
                      slots=[dict(skipped=True),dict(start_ms=5999)]) for i in (0,1)]
        result = merchant_diagnostics({True:dict(lanes=lanes),False:dict(lanes=lanes)}, "busy", 45,
                                      dict(starts=[50,32],covered=[False,False],ratios={}),10)
        on, off = result["arms"].values()
        self.assertEqual((on["signed_error"],off["signed_error"]), (5,-13))
        self.assertTrue(on["count_eligible"])
        self.assertFalse(off["count_eligible"])
        self.assertEqual(on["first_slot_misses"],[0,1])
        self.assertEqual(on["last_slot_misses"],[])
        self.assertFalse(result["eligible"])
