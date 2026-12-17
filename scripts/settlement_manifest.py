"""Accept a trusted merchant generation of ordered, integrity-checked settlement segments."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import stat

import settlement_projection as projection


SCHEMA = """CREATE TABLE IF NOT EXISTS settlement_generation(
    merchant TEXT NOT NULL, generation TEXT NOT NULL, digest TEXT NOT NULL,
    verified INTEGER NOT NULL DEFAULT 0, deliveries INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(merchant,generation))"""


def ensure_membership_tables(db):
    db.execute("""CREATE TABLE IF NOT EXISTS statement_event(
        merchant TEXT NOT NULL, generation TEXT NOT NULL, event_id TEXT NOT NULL,
        PRIMARY KEY(merchant,generation,event_id)) WITHOUT ROWID""")
    db.execute("""CREATE TABLE IF NOT EXISTS statement_segment(
        merchant TEXT NOT NULL, generation TEXT NOT NULL, ordinal INTEGER NOT NULL,
        PRIMARY KEY(merchant,generation,ordinal)) WITHOUT ROWID""")


def track_events(db, key, events):
    for event in events:
        yield event
        db.execute("""INSERT INTO statement_event VALUES(?,?,?)
            ON CONFLICT DO NOTHING""", (*key,event["event_id"]))


def record_coverage(db, key, ordinal):
    db.execute("INSERT INTO statement_segment VALUES(?,?,?)", (*key,ordinal))


def regular_file(path):
    file = open(path, "rb", opener=lambda name, flags:
                os.open(name, flags | os.O_NONBLOCK | os.O_NOFOLLOW))
    if not stat.S_ISREG(os.fstat(file.fileno()).st_mode):
        file.close()
        raise ValueError("Expected a regular local file")
    return file


def read_manifest(path, merchant):
    with regular_file(path) as source:
        manifest = json.load(source, object_pairs_hook=projection.unique_fields)
    if (not isinstance(manifest, dict) or set(manifest) != {"generation","merchant","segments"}
            or manifest["merchant"] != merchant or not merchant
            or not isinstance(manifest["generation"], str) or not manifest["generation"]
            or not isinstance(manifest["segments"], list) or not manifest["segments"]):
        raise ValueError("Invalid manifest or merchant mismatch")
    seen = set()
    for entry in manifest["segments"]:
        if not isinstance(entry, dict) or set(entry) != {"file","records","sha256"}:
            raise ValueError("Invalid segment entry")
        name = entry["file"]
        if (not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9._-]*", name)
                or name in seen or type(entry["records"]) is not int or entry["records"] < 0
                or not isinstance(entry["sha256"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", entry["sha256"])):
            raise ValueError("Invalid or duplicate segment entry")
        seen.add(name)
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    return manifest, hashlib.sha256(canonical).hexdigest()


def verified_events(source, entry):
    digest = hashlib.sha256()
    count = 0
    while line := source.readline(projection.MAX_RECORD_BYTES + 1):
        if len(line) > projection.MAX_RECORD_BYTES or not line.endswith(b"\n"):
            raise ValueError("Segment contains oversized or unterminated record")
        digest.update(line)
        count += 1
        if count > entry["records"]:
            raise ValueError("Extra records in segment")
        yield json.loads(line.decode("utf-8"), object_pairs_hook=projection.unique_fields)
    if count != entry["records"] or digest.hexdigest() != entry["sha256"]:
        raise ValueError("Segment count or digest mismatch")


def ingest(db, merchant, path):
    manifest, digest = read_manifest(path, merchant)
    key = merchant, manifest["generation"]
    segments = manifest["segments"]
    with db:
        db.execute(SCHEMA)
        ensure_membership_tables(db)
        db.execute("""INSERT INTO settlement_generation(merchant,generation,digest) VALUES(?,?,?)
            ON CONFLICT(merchant,generation) DO NOTHING""", (*key,digest))
    accepted = decoded = 0
    missing = None
    while True:
        with db:
            db.execute("BEGIN IMMEDIATE")
            saved, verified, deliveries = db.execute("""SELECT digest,verified,deliveries
                FROM settlement_generation WHERE merchant=? AND generation=?""", key).fetchone()
            if saved != digest:
                raise ValueError("Conflicting manifest revision for merchant generation")
            if verified == len(segments):
                break
            entry = segments[verified]
            try:
                source = regular_file(path.parent / entry["file"])
            except FileNotFoundError:
                missing = entry["file"]
                break
            with source:
                events = track_events(db, key, verified_events(source, entry))
                result = projection.accept_records(db, merchant, events)
            record_coverage(db, key, verified)
            db.execute("""UPDATE settlement_generation SET verified=verified+1,
                deliveries=deliveries+? WHERE merchant=? AND generation=?""",
                (result["deliveries"], *key))
            accepted += result["accepted"]
            decoded += result["deliveries"]
    return dict(merchant=merchant, generation=key[1], manifest_sha256=digest,
                complete=verified == len(segments), expected_segments=len(segments),
                verified_segments=verified, verified_deliveries=deliveries, missing=missing,
                decoded_this_run=decoded, accepted_this_run=accepted)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--merchant", required=True)
    parser.add_argument("--manifest", required=True, type=Path)
    args = parser.parse_args()
    with closing(projection.connect(args.db)) as db:
        report = ingest(db, args.merchant, args.manifest)
    print(json.dumps(report))
    raise SystemExit(0 if report["complete"] else 2)
