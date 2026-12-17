"""Publish or retrieve a completed generation's immutable statement from local SQLite."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sys

import settlement_manifest as manifests
import settlement_projection as projection


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def backfill(db, key, path, segments):
    covered = {r[0] for r in db.execute("""SELECT ordinal FROM statement_segment
        WHERE merchant=? AND generation=?""", key)}
    for ordinal, entry in enumerate(segments):
        if ordinal in covered:
            continue
        with manifests.regular_file(path.parent / entry["file"]) as source:
            for event in manifests.verified_events(source, entry):
                row = db.execute("""SELECT payment,currency,kind,minor FROM journal
                    WHERE merchant=? AND event_id=?""", (key[0],event["event_id"])).fetchone()
                if event["merchant"] != key[0] or row != tuple(event[f] for f in projection.FIELDS[2:]):
                    raise ValueError("Historical receipt does not match the accepted journal")
                db.execute("INSERT INTO statement_event VALUES(?,?,?) ON CONFLICT DO NOTHING",
                           (*key,event["event_id"]))
        manifests.record_coverage(db, key, ordinal)


def publish(db, merchant, path):
    manifest, digest = manifests.read_manifest(path, merchant)
    key = merchant, manifest["generation"]
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(manifests.SCHEMA)
        state = db.execute("""SELECT digest,verified,deliveries FROM settlement_generation
            WHERE merchant=? AND generation=?""", key).fetchone()
        if state is None or state[0] != digest or state[1] != len(manifest["segments"]):
            raise ValueError("Statement requires the complete accepted manifest")
        db.execute("""CREATE TABLE IF NOT EXISTS settlement_statement(
            merchant TEXT NOT NULL, generation TEXT NOT NULL, document BLOB NOT NULL,
            PRIMARY KEY(merchant,generation)) WITHOUT ROWID""")
        saved = db.execute("""SELECT document FROM settlement_statement
            WHERE merchant=? AND generation=?""", key).fetchone()
        if saved:
            return saved[0]
        manifests.ensure_membership_tables(db)
        backfill(db, key, path, manifest["segments"])
        totals = []
        for currency, count, captured, refunded in db.execute("""
                SELECT j.currency,count(*),
                    sum(CASE WHEN j.kind='capture' THEN j.minor ELSE 0 END),
                    sum(CASE WHEN j.kind='refund' THEN j.minor ELSE 0 END)
                FROM statement_event e JOIN journal j USING(merchant,event_id)
                WHERE e.merchant=? AND e.generation=? GROUP BY j.currency ORDER BY j.currency""", key):
            totals.append(dict(currency=currency, events=count, captured=captured,
                               refunded=refunded, net=captured-refunded))
        body = dict(version=1, merchant=merchant, generation=key[1], manifest_sha256=digest,
                    deliveries=state[2], unique_events=sum(row["events"] for row in totals), totals=totals)
        document = canonical(dict(statement=body, sha256=hashlib.sha256(canonical(body)).hexdigest())) + b"\n"
        db.execute("INSERT INTO settlement_statement VALUES(?,?,?)", (*key,document))
    return document


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--merchant", required=True)
    parser.add_argument("--manifest", required=True, type=Path)
    args = parser.parse_args()
    with closing(projection.connect(args.db)) as db:
        sys.stdout.buffer.write(publish(db, args.merchant, args.manifest))
