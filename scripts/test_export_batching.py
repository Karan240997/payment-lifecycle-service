"""Verify matched comparisons and the preregistered gate."""
import unittest

from export_batching import compare, screen


class ExportBatchingTests(unittest.TestCase):
    def test_threshold_equality_and_missing_overlap(self):
        def sample(p95, p99, overlap, duration):
            return dict(all=dict(p95=p95, p99=p99), overlaps=overlap, export_ms=duration)

        runs = {"control": sample(10, 25, 0, 6), "1": sample(11, 20, 5, 8),
                "64": sample(12, 30, 0, 2)}
        comparison = compare(1, ("control", "1", "64"), runs)
        self.assertEqual(0.25, comparison["batch64_to_batch1_export"])
        self.assertEqual(0.8, comparison["versus_control"]["1"]["p99"])
        self.assertEqual("further testing", screen([comparison], "1"))
        self.assertEqual("inconclusive", screen([comparison], "64"))
        runs["64"]["overlaps"] = 1
        breached = compare(2, ("64", "control", "1"), runs)
        self.assertEqual("hold", screen([comparison, breached], "64"))
