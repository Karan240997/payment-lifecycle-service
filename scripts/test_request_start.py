import unittest
from request_start import calibrate, classify, compare_windows


def sample(id_, start, end):
    return dict(event=dict(event_id=id_,merchant="busy"),start_ms=start,end_ms=end)


class StartTests(unittest.TestCase):
    def test_half_open_horizon_and_overlapping_calls(self):
        samples = [sample(i,a,b) for i,(a,b) in enumerate([(0,5),(4,11),(5,6),(10,15),(299,310),(300,301)])]
        output = classify(samples, [(5,10),(295,300)])
        self.assertEqual(output["all"]["start"]["count"],2)
        self.assertEqual(output["all"]["intersection"]["count"],3)
        self.assertEqual(output["all"]["horizon"]["count"],5)
        self.assertEqual(output["membership"][5],[])

    def test_calibration_limits_and_incomplete_horizon(self):
        for ms, count in ((1,64),(15,20),(100,8)):
            self.assertEqual(calibrate([dict(start_ms=0,end_ms=ms)]*8)[1],count)
        arm = dict(block=0,exports=[],samples=[sample(1,0,10)])
        self.assertEqual(compare_windows(arm,arm)["ratios"],{})
