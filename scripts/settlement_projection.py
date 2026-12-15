"""Journal synthetic settlement events and project integer minor-unit balances by tenant."""
import argparse
from contextlib import closing
import json
import os
import stat
from pathlib import Path
import sqlite3
import sys

FIELDS = ("merchant", "event_id", "payment", "currency", "kind", "minor")
SCHEMA = """
CREATE TABLE IF NOT EXISTS journal(
    merchant TEXT NOT NULL, event_id TEXT NOT NULL, payment TEXT NOT NULL, currency TEXT NOT NULL,
    kind TEXT NOT NULL, minor INTEGER NOT NULL, applied INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(merchant,event_id));
CREATE INDEX IF NOT EXISTS pending ON journal(merchant,applied);
CREATE TABLE IF NOT EXISTS feed_checkpoint(
    merchant TEXT NOT NULL, path TEXT NOT NULL, identity TEXT NOT NULL,
    next_byte INTEGER NOT NULL, deliveries INTEGER NOT NULL,
    PRIMARY KEY(merchant,path));
CREATE TABLE IF NOT EXISTS settlement(
    merchant TEXT NOT NULL, payment TEXT NOT NULL, currency TEXT NOT NULL,
    captured INTEGER NOT NULL CHECK(typeof(captured)='integer' AND captured>=0),
    refunded INTEGER NOT NULL CHECK(typeof(refunded)='integer' AND refunded>=0),
    PRIMARY KEY(merchant,payment,currency));
"""


def connect(path):
    db = sqlite3.connect(path, timeout=15)
    db.execute("PRAGMA synchronous=FULL")
    db.executescript(SCHEMA)
    return db


def accept(db, merchant, events):
    with db:
        db.execute("BEGIN IMMEDIATE")
        return accept_records(db, merchant, events)


def accept_records(db, merchant, events):
    inserted = deliveries = 0
    for event in events:
        if not isinstance(event, dict) or set(event) != set(FIELDS):
            raise ValueError("Expected exactly the six settlement event fields")
        tenant, key, payment, currency, kind, minor = row = tuple(event[k] for k in FIELDS)
        if (tenant != merchant or not all(isinstance(v, str) and v for v in (tenant,key,payment))
                or currency not in ("USD","EUR") or kind not in ("authorize","capture","refund")
                or type(minor) is not int or not 0 < minor <= 2**63-1):
            raise ValueError("Invalid event or merchant mismatch")
        written = db.execute("""INSERT INTO journal(merchant,event_id,payment,currency,kind,minor)
            VALUES (?,?,?,?,?,?) ON CONFLICT(merchant,event_id) DO NOTHING""", row).rowcount
        if not written:
            existing = db.execute("""SELECT payment,currency,kind,minor FROM journal
                WHERE merchant=? AND event_id=?""", (tenant,key)).fetchone()
            if existing != row[2:]:
                raise ValueError("Conflicting redelivery of an existing event")
        deliveries += 1
        inserted += written
    return {"deliveries":deliveries, "accepted":inserted, "duplicates":deliveries-inserted}


def project(db, merchant, rebuild=False):
    with db:
        db.execute("BEGIN IMMEDIATE")
        if rebuild:
            db.execute("DELETE FROM settlement WHERE merchant=?", (merchant,))
            db.execute("UPDATE journal SET applied=0 WHERE merchant=?", (merchant,))
        db.execute("""INSERT INTO settlement SELECT merchant,payment,currency,
                sum(CASE WHEN kind='capture' THEN minor ELSE 0 END),
                sum(CASE WHEN kind='refund' THEN minor ELSE 0 END)
            FROM journal WHERE merchant=? AND applied=0 GROUP BY merchant,payment,currency
            ON CONFLICT(merchant,payment,currency) DO UPDATE SET
                captured=settlement.captured+excluded.captured,
                refunded=settlement.refunded+excluded.refunded""", (merchant,))
        return db.execute("UPDATE journal SET applied=1 WHERE merchant=? AND applied=0",(merchant,)).rowcount


def rows(db, merchant):
    return db.execute("""SELECT payment,currency,captured,refunded,captured-refunded
        FROM settlement WHERE merchant=? ORDER BY payment,currency""", (merchant,)).fetchall()


def currency_totals(db, merchant):
    return db.execute("""SELECT currency,sum(captured),sum(refunded),sum(captured-refunded)
        FROM settlement WHERE merchant=? GROUP BY currency ORDER BY currency""",(merchant,)).fetchall()


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate event field")
    return fields


MAX_RECORD_BYTES = 1024 * 1024


def identity(info):
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Feed must be a regular file")
    return json.dumps([info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns])


def records(feed, count):
    for _ in range(count):
        line = feed.readline(MAX_RECORD_BYTES + 1)
        if not line:
            break
        if len(line) > MAX_RECORD_BYTES or not line.endswith(b"\n"):
            raise ValueError("Each record must end with LF and fit within 1 MiB")
        yield json.loads(line.decode("utf-8"), object_pairs_hook=unique_fields)


def replay(db, merchant, path, batch_size=256, max_batches=None):
    if batch_size < 1 or (max_batches is not None and max_batches < 1):
        raise ValueError("Batch limits must be positive")
    path = os.path.abspath(path)
    batches = decoded = accepted = 0
    with open(path, "rb", opener=lambda name, flags: os.open(name, flags | os.O_NONBLOCK)) as feed:
        signature = identity(os.fstat(feed.fileno()))
        while max_batches is None or batches < max_batches:
            with db:
                db.execute("BEGIN IMMEDIATE")
                saved = db.execute("""SELECT identity,next_byte,deliveries FROM feed_checkpoint
                    WHERE merchant=? AND path=?""", (merchant, path)).fetchone()
                if identity(os.stat(path)) != signature or (saved and saved[0] != signature):
                    raise ValueError("Feed identity changed")
                offset, prior = saved[1:] if saved else (0, 0)
                feed.seek(offset)
                result = accept_records(db, merchant, records(feed, batch_size))
                count = result["deliveries"]
                end = feed.tell()
                info = os.fstat(feed.fileno())
                if identity(info) != signature or identity(os.stat(path)) != signature:
                    raise ValueError("Feed changed during replay")
                complete = end == info.st_size
                db.execute("""INSERT INTO feed_checkpoint VALUES(?,?,?,?,?)
                    ON CONFLICT(merchant,path) DO UPDATE SET
                    next_byte=excluded.next_byte, deliveries=excluded.deliveries""",
                    (merchant, path, signature, end, prior + count))
            batches += 1
            decoded += count
            accepted += result["accepted"]
            if complete:
                break
    return {"complete": complete, "next_byte": end, "checkpoint_records": prior + count,
            "decoded": decoded, "accepted": accepted, "batches": batches}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("accept","apply","rebuild","show","totals","replay"))
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--merchant", required=True)
    parser.add_argument("--feed", type=Path)
    parser.add_argument("--batch-size", type=int, default=256)
    parser.add_argument("--max-batches", type=int)
    args = parser.parse_args()
    if args.action == "replay" and args.feed is None:
        parser.error("replay requires --feed")
    with closing(connect(args.db)) as db:
        if args.action == "replay":
            result = replay(db, args.merchant, args.feed, args.batch_size, args.max_batches)
        elif args.action == "accept":
            result = accept(db,args.merchant,(json.loads(line,object_pairs_hook=unique_fields) for line in sys.stdin))
        elif args.action == "totals":
            result = [dict(zip(("currency","captured","refunded","net"),r)) for r in currency_totals(db,args.merchant)]
        elif args.action == "show":
            result = [dict(zip(("payment","currency","captured","refunded","net"),r)) for r in rows(db,args.merchant)]
        else:
            result = {"applied":project(db,args.merchant,args.action=="rebuild")}
    print(json.dumps(result))


if __name__ == "__main__":
    main()
