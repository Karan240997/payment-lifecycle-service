import json
from pathlib import Path
import tempfile
import unittest

import settlement_manifest as manifests
import settlement_projection as projection
from settlement_statement import publish
from statement_drill import make_feed, check
from manifest_drill import describe


class StatementTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = projection.connect(self.root / "db")
        self.addCleanup(self.db.close)

    def test_legacy_prefix_backfill_is_atomic(self):
        path, later, events = make_feed(self.root,"m","g",range(40))
        later.rename(later.with_suffix(".hold"))
        manifests.ingest(self.db,"m",path)
        # Model a pre-membership checkpoint followed by a new-code segment.
        self.db.execute("DROP TABLE statement_event")
        self.db.execute("DROP TABLE statement_segment")
        later.with_suffix(".hold").rename(later)
        manifests.ingest(self.db,"m",path)
        earlier = self.root / "m-g-0.ndjson"
        original = earlier.read_bytes()
        earlier.write_bytes(original[:-1])
        with self.assertRaises(ValueError):
            publish(self.db,"m",path)
        self.assertEqual(self.db.execute("SELECT ordinal FROM statement_segment").fetchall(), [(1,)])
        earlier.write_bytes(original)
        later.unlink()
        published = publish(self.db,"m",path)
        check(published,events)
        earlier.unlink()
        self.assertEqual(published,publish(self.db,"m",path))

    def test_empty_generation_and_changed_manifest(self):
        path = self.root / "manifest"
        entry = describe("empty",b"")
        path.write_text(json.dumps(dict(merchant="a",generation="g",segments=[entry])))
        (self.root / "empty").touch()
        manifests.ingest(self.db,"a",path)
        document = publish(self.db,"a",path)
        check(document,[])
        path.write_text(json.dumps(dict(merchant="a",generation="g",segments=[dict(entry,file="other")])))
        with self.assertRaisesRegex(ValueError, "complete accepted"):
            publish(self.db,"a",path)
        self.assertEqual(self.db.execute("SELECT document FROM settlement_statement").fetchone()[0],document)
