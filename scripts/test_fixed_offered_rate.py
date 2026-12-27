import unittest

from fixed_offered_rate import NS, ScheduledWork, select_rate


class ScheduleTests(unittest.TestCase):
    def test_slower_merchant_bounds_both_rates(self):
        lanes = [{"merchant": key, "completions_in_horizon": count}
                 for key, count in (("a", 40), ("b", 100), ("a", 30))]
        self.assertEqual(select_rate(lanes), 20)
        for count, expected in ((0, 2), (1000, 60)):
            self.assertEqual(select_rate([dict(merchant="m", completions_in_horizon=count)]), expected)

    def drive(self, lane, duration):
        now = [0]
        def pause(seconds):
            now[0] += round(seconds * NS)
        def capture(index):
            start = now[0]
            now[0] += duration
            return {"event_id":str(index)}, start, now[0]
        work = ScheduledWork(2, lambda: now[0], pause)
        work.drive(lane, "merchant", 0, capture)
        return work.lanes[lane]

    def test_independent_staggered_clocks(self):
        lane = self.drive(1, 10)
        self.assertEqual([s["due_ms"] for s in lane["slots"]], [500,1500,2500,3500,4500,5500])
        self.assertEqual((lane["skipped"],lane["late"],lane["covered"]), (0,0,True))

    def test_overload_skips_expired_slots_and_drains(self):
        lane = self.drive(0, 2*NS)
        self.assertEqual((lane["scheduled"],lane["submitted"],lane["skipped"]), (6,3,3))
        self.assertEqual(lane["completions_in_horizon"], 2)
        self.assertFalse(lane["covered"])
