import unittest
from paired_screen import summarize


def fixture():
    runs = []
    for pair in range(1, 7):
        for mode in ("MERCHANT", "PAYMENT"):
            stats = dict(requests_per_second=100 if mode == "MERCHANT" else 110, p99_client_ms=100)
            runs.append(dict(pair=pair, locking_strategy=mode, processor_reply_delay_ms=20, payment_count=256,
                             baseline=stats.copy(), hot_payment=stats.copy(),
                             after_killing_first_instance=dict(finalized=1287, processorEffects=1287,
                                 inboxEffects=1287, ledgerLines=2056, unbalanced=0, pendingOutbox=0)))
    return runs


class ScreenTest(unittest.TestCase):
    def test_counterbalanced_order_does_not_change_pairing(self):
        runs = fixture()
        self.assertEqual(summarize(list(reversed(runs))), summarize(runs))
        self.assertEqual(summarize(runs)["decision"], "test rollout")

    def test_exact_five_percent_boundaries_pass(self):
        runs = fixture()
        for run in runs[1::2]:
            for profile in ("hot_payment", "baseline"):
                run[profile].update(requests_per_second=105, p99_client_ms=105)
        self.assertEqual(summarize(runs)["decision"], "test rollout")

    def test_one_slow_profile_blocks_decision(self):
        runs = fixture()
        for run in runs[1::2]:
            run["hot_payment"]["p99_client_ms"] = 110
        self.assertEqual(summarize(runs)["decision"], "retain merchant lock")

    def test_four_positive_pairs_are_insufficient(self):
        runs = fixture()
        for run in (runs[1],runs[3]):
            run["baseline"]["requests_per_second"] = 99
        self.assertFalse(summarize(runs)["profiles"]["baseline"]["passes"])

    def test_incomplete_pair_and_failed_audit_are_rejected(self):
        runs = fixture()
        with self.assertRaises(ValueError):
            summarize(runs[:-1])
        runs[-1]["after_killing_first_instance"]["inboxEffects"] -= 1
        with self.assertRaises(ValueError):
            summarize(runs)
