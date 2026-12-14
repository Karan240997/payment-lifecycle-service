"""Journal synthetic settlement events and project integer minor-unit balances by tenant."""
import argparse
from contextlib import closing
import json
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
    inserted = deliveries = 0
    with db:
        db.execute("BEGIN IMMEDIATE")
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("accept","apply","rebuild","show","totals"))
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--merchant", required=True)
    args = parser.parse_args()
    with closing(connect(args.db)) as db:
        if args.action == "accept":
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
