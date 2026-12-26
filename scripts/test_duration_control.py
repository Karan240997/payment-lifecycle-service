import unittest
from duration_control import HORIZON_MS, POOL_SIZE, Workload


class DurationTest(unittest.TestCase):
    def drive(self, timed, delay):
        time = [0]
        work = Workload(timed, clock=lambda: time[0])
        def capture(i):
            start = time[0]
            time[0] += delay
            return i, start, time[0]
        work.drive(0, "merchant", 0, capture)
        return work.lanes[0]

    def test_drain_crossing_deadline(self):
        lane = self.drive(True, 700_000_000)
        self.assertEqual((lane["submitted"], lane["completions_in_horizon"]), (3, 2))
        self.assertTrue(lane["covered"])
        self.assertFalse(lane["cap_reached"])

    def test_caps_and_fixed_count(self):
        for timed, count in ((True, POOL_SIZE), (False, 64)):
            lane = self.drive(timed, 1000)
            self.assertEqual(lane["completed"], count)
            self.assertTrue(lane["cap_reached"])
            self.assertTrue(lane["stopped_before_horizon"])
