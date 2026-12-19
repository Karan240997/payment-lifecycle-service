import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from settlement_bridge import bridge
from settlement_manifest import read_manifest
from statement_drill import make_feed, expected


class SnapshotBridgeTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.first, _, self.old = make_feed(self.root, "merchant", "first", [2, 3])
        self.last, self.part, self.new = make_feed(self.root, "merchant", "last", [2, 1, 3])

    def compare(self):
        return bridge("merchant", self.first, read_manifest(self.first,"merchant")[1],
                      self.last, read_manifest(self.last,"merchant")[1])

    def test_earlier_sorting_id_and_duplicates(self):
        result = self.compare()
        added = self.new[1]
        self.assertLess(added["event_id"], min(e["event_id"] for e in self.old))
        self.assertEqual(result["added_ids"], [added["event_id"]])
        self.assertEqual(result["records_scanned"], 7)
        self.assertEqual([dict(currency=r["currency"], **r["change"]) for r in result["currencies"]
                          if r["change"]["events"]], expected([added]))

    def test_lost_event_and_wrong_pin(self):
        self.last, _, _ = make_feed(self.root, "merchant", "loss", [3])
        with self.assertRaisesRegex(ValueError, "lost"):
            self.compare()
        with self.assertRaisesRegex(ValueError, "digest"):
            bridge("merchant", self.first, "wrong", self.last, "wrong")

    def test_incomplete_and_wrong_merchant(self):
        self.part.unlink()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.compare()
        self.last, _, _ = make_feed(self.root, "peer", "other", [2, 3])
        with self.assertRaisesRegex(ValueError, "merchant"):
            self.compare()

    def test_changed_payload_even_with_valid_new_digest(self):
        manifest = json.loads(self.last.read_text())
        p = self.root / manifest["segments"][0]["file"]
        events = [json.loads(line) for line in p.read_bytes().splitlines()]
        events[0]["minor"] += 1
        data = b"".join(json.dumps(e).encode()+b"\n" for e in events)
        p.write_bytes(data)
        manifest["segments"][0]["sha256"] = hashlib.sha256(data).hexdigest()
        self.last.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "Conflicting redelivery"):
            self.compare()
