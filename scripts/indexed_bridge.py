"""Read an operation bridge from one snapshot of a trusted acceptance database."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

from settlement_bridge import summarize
from settlement_manifest import read_manifest
from settlement_statement import canonical


def published(db, merchant, manifest, pin):
    key = merchant, manifest["generation"]
    row = db.execute("""SELECT g.digest,g.verified,g.deliveries,s.document
                        FROM settlement_generation g JOIN settlement_statement s USING(merchant,generation)
                        WHERE merchant=? AND generation=?""", key).fetchone()
    segments = manifest["segments"]
    deliveries = sum(part["records"] for part in segments)
    if not row or row[:3] != (pin, len(segments), deliveries):
        raise ValueError("Expected a complete, published, pinned generation")
    envelope = json.loads(row[3])
    body = envelope["statement"]
    if (envelope["sha256"] != hashlib.sha256(canonical(body)).hexdigest()
            or (body["merchant"], body["generation"], body["manifest_sha256"], body["deliveries"])
            != (*key, pin, deliveries)):
        raise ValueError("Published statement differs from its pinned generation")
    coverage = db.execute("""SELECT count(*),min(ordinal),max(ordinal) FROM statement_segment
                             WHERE merchant=? AND generation=?""", key).fetchone()
    count, = db.execute("SELECT count(*) FROM statement_event WHERE merchant=? AND generation=?", key).fetchone()
    if coverage != (len(segments), 0, len(segments)-1) or count != body["unique_events"]:
        raise ValueError("Incomplete persisted membership")
    return body


def missing(db, merchant, first, second):
    return db.execute("""SELECT a.event_id FROM statement_event a
        WHERE a.merchant=? AND a.generation=? AND NOT EXISTS (
            SELECT 1 FROM statement_event b WHERE b.merchant=a.merchant
            AND b.generation=? AND b.event_id=a.event_id)
        ORDER BY a.event_id""", (merchant, first, second))


def indexed_bridge(database, merchant, opening, opening_pin, closing_path, closing_pin):
    inputs = []
    for path, pin in ((opening, opening_pin), (closing_path, closing_pin)):
        manifest, digest = read_manifest(path, merchant)
        if digest != pin:
            raise ValueError("Unexpected manifest digest")
        inputs.append((manifest, pin))
    first, last = (manifest["generation"] for manifest, pin in inputs)
    if first == last:
        raise ValueError("Expected distinct generations")
    uri = Path(database).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        start, end = (published(db, merchant, manifest, pin) for manifest, pin in inputs)
        if missing(db, merchant, first, last).fetchone():
            raise ValueError("Closing snapshot lost an opening event")
        added = [r[0] for r in missing(db, merchant, last, first)]
    return summarize(merchant, opening_pin, closing_pin, start, end, added)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--merchant", required=True)
    for name in ("opening", "closing"):
        parser.add_argument("--"+name, required=True, type=Path)
        parser.add_argument("--"+name+"-pin", required=True)
    args = parser.parse_args()
    print(json.dumps(indexed_bridge(args.db, args.merchant, args.opening, args.opening_pin,
                                    args.closing, args.closing_pin), indent=2))
