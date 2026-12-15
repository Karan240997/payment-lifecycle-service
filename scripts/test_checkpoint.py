import json
from pathlib import Path
import os
import tempfile
import unittest

from checkpoint_drill import event
from settlement_projection import connect, replay


class CheckpointTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "feed"
        self.db = connect(Path(tmp.name) / "db")
        self.addCleanup(self.db.close)

    def write(self, events):
        self.path.write_bytes(b"".join(json.dumps(e).encode() + b"\n" for e in events))

    def run_batch(self, **kw):
        return replay(self.db, "sample", self.path, batch_size=2, **kw)

    def state(self):
        return (self.db.execute("SELECT next_byte,deliveries FROM feed_checkpoint").fetchall(),
                self.db.execute("SELECT event_id FROM journal ORDER BY event_id").fetchall())

    def test_failed_batch_retries_without_advancing(self):
        self.write([event(0), event(1), event(2), dict(event(0), minor=99)])
        self.run_batch(max_batches=1)
        prior = self.state()
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, "Conflicting"):
                self.run_batch()
            self.assertEqual(self.state(), prior)
        self.assertEqual(prior[1], [("0",), ("1",)])

    def test_mutated_truncated_or_replaced_feed(self):
        for mutation in ("rewrite", "truncate", "replace"):
            self.path = self.path.with_name(mutation)
            self.write([event(0), event(1), event(2)])
            self.run_batch(max_batches=1)
            prior = self.state()
            data = self.path.read_bytes()
            if mutation == "rewrite":
                self.path.write_bytes(data.replace(b"USD", b"EUR"))
            elif mutation == "replace":
                other = self.path.with_suffix(".copy")
                other.write_bytes(data)
                os.replace(other, self.path)
            else:
                self.path.write_bytes(data[:-1])
            with self.assertRaisesRegex(ValueError, "identity"):
                self.run_batch()
            self.assertEqual(self.state(), prior)

    def test_invalid_final_record_rolls_back_batch(self):
        for invalid in (b"{}", b" " * 1048576 + b"\n", b"\xff\n"):
            self.path.write_bytes(json.dumps(event(0)).encode() + b"\n" + invalid)
            with self.assertRaises(ValueError):
                self.run_batch()
            self.assertEqual(self.state(), ([], []))

    def test_completion_seeks_to_eof(self):
        self.write([event(0),event(1),event(1)])
        self.assertEqual(self.run_batch()["accepted"], 2)
        self.assertEqual(self.run_batch()["decoded"], 0)
        self.assertEqual(self.run_batch()["next_byte"], self.path.stat().st_size)
