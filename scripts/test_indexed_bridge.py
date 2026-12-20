from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import indexed_bridge as index
from settlement_bridge import bridge
from settlement_manifest import ingest, read_manifest
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import make_feed


class IndexedBridgeTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "accepted.db"
        self.args = ["m"]
        with closing(connect(self.path)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            for generation, ids in (("a", [2,3]), ("b", [1,2,3])):
                manifest, _, _ = make_feed(self.root, "m", generation, ids)
                ingest(db, "m", manifest)
                publish(db, "m", manifest)
                self.args.extend([manifest, read_manifest(manifest,"m")[1]])

    def test_unrelated_writer(self):
        oracle = bridge(*self.args)
        oracle.pop("records_scanned")
        peer, _, _ = make_feed(self.root, "other", "c", [8])
        original = index.published
        def concurrent(reader, merchant, manifest, pin):
            result = original(reader, merchant, manifest, pin)
            if manifest["generation"] == "a":
                with closing(connect(self.path)) as db:
                    ingest(db, "other", peer)
                    publish(db, "other", peer)
                self.assertEqual(reader.execute("SELECT count(*) FROM settlement_statement").fetchone()[0], 2)
            return result
        with patch.object(index, "published", concurrent):
            self.assertEqual(index.indexed_bridge(self.path,*self.args), oracle)
        with closing(connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM settlement_statement").fetchone()[0], 3)

    def test_incomplete_historical_coverage(self):
        with sqlite3.connect(self.path) as db:
            db.execute("DELETE FROM statement_segment WHERE generation='a' AND ordinal=0")
        with self.assertRaisesRegex(ValueError, "membership"):
            index.indexed_bridge(self.path,*self.args)

    def test_missing_membership_and_wrong_pin(self):
        with self.assertRaisesRegex(ValueError, "digest"):
            index.indexed_bridge(self.path,*self.args[:-1],"wrong")
        with sqlite3.connect(self.path) as db:
            db.execute("DELETE FROM statement_event WHERE generation='a' AND event_id='2'")
        with self.assertRaisesRegex(ValueError, "membership"):
            index.indexed_bridge(self.path,*self.args)
