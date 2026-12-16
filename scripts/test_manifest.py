import json
from pathlib import Path
import tempfile
import unittest

from checkpoint_drill import event
from manifest_drill import describe
import settlement_manifest as manifest
import settlement_projection as projection


class ManifestTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "manifest"
        self.db = projection.connect(self.root / "db")
        self.addCleanup(self.db.close)
        self.raw = json.dumps(event(1)).encode() + b"\n"
        self.entry = describe("part", self.raw)

    def write(self, entries, merchant="sample"):
        self.path.write_text(json.dumps(dict(generation="g", merchant=merchant, segments=entries)))

    def ingest(self, merchant="sample"):
        return manifest.ingest(self.db, merchant, self.path)

    def test_generation_pinned_even_when_first_segment_missing(self):
        self.write([self.entry])
        self.assertFalse(self.ingest()["complete"])
        self.write([dict(self.entry, file="replacement")])
        with self.assertRaisesRegex(ValueError,"Conflicting"):
            self.ingest()
        self.write([self.entry])
        (self.root / "part").write_bytes(self.raw)
        self.assertTrue(self.ingest()["complete"])
        (self.root / "part").unlink()
        self.assertEqual(self.ingest()["decoded_this_run"], 0)
        self.write([self.entry,dict(self.entry,file="new")])
        with self.assertRaisesRegex(ValueError,"Conflicting"):
            self.ingest()

    def test_different_bytes_same_count_and_conflicting_event_roll_back(self):
        (self.root / "part").write_bytes(self.raw)
        conflict = json.dumps(dict(event(1), minor=999)).encode() + b"\n"
        raw = json.dumps(event(2)).encode() + b"\n" + conflict
        self.write([self.entry, describe("later",raw)])
        (self.root / "later").write_bytes(raw)
        with self.assertRaisesRegex(ValueError, "Conflicting redelivery"):
            self.ingest()
        fixed = raw.replace(conflict, self.raw)
        (self.root / "later").write_bytes(fixed)
        with self.assertRaisesRegex(ValueError, "digest"):
            self.ingest()
        self.assertEqual(self.db.execute("SELECT verified,deliveries FROM settlement_generation").fetchone(), (1,1))
        self.assertEqual(self.db.execute("SELECT event_id FROM journal").fetchall(), [("1",)])

    def test_scope_paths_and_order(self):
        for entries in ([self.entry,self.entry], [dict(self.entry, file="../file")],
                        [dict(self.entry,records=True)], []):
            self.write(entries)
            with self.assertRaises(ValueError):
                self.ingest()
        self.write([self.entry])
        with self.assertRaisesRegex(ValueError, "merchant mismatch"):
            self.ingest("peer")
        self.assertFalse(self.ingest()["complete"])
        self.write([self.entry], "peer")
        (self.root / "part").write_bytes(self.raw)
        with self.assertRaisesRegex(ValueError, "merchant mismatch"):
            self.ingest("peer")
        self.assertEqual(self.db.execute("SELECT sum(verified) FROM settlement_generation").fetchone(), (0,))
