"""Reconcile two pinned full snapshots in a disposable local SQLite journal."""
import argparse
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from settlement_manifest import ingest, read_manifest
from settlement_projection import connect
from settlement_statement import publish


def replay(db, merchant, path, pin):
    _, digest = read_manifest(path, merchant)
    if digest != pin:
        raise ValueError("Unexpected manifest digest")
    result = ingest(db, merchant, path)
    if not result["complete"] or result["manifest_sha256"] != pin:
        raise ValueError("Pinned manifest is incomplete or changed")
    return json.loads(publish(db, merchant, path))["statement"]


def difference(db, merchant, first, second):
    return [r[0] for r in db.execute("""
        SELECT event_id FROM statement_event WHERE merchant=? AND generation=?
        EXCEPT SELECT event_id FROM statement_event WHERE merchant=? AND generation=?
        ORDER BY event_id""", (merchant, first, merchant, second))]


def bridge(merchant, opening, opening_pin, closing_file, closing_pin):
    with TemporaryDirectory() as folder, closing(connect(Path(folder) / "bridge.db")) as db:
        first = replay(db, merchant, opening, opening_pin)
        last = replay(db, merchant, closing_file, closing_pin)
        if first["generation"] == last["generation"]:
            raise ValueError("Expected two distinct snapshot generations")
        if difference(db, merchant, first["generation"], last["generation"]):
            raise ValueError("Closing snapshot lost an opening event")
        additions = difference(db, merchant, last["generation"], first["generation"])
    result = summarize(merchant, opening_pin, closing_pin, first, last, additions)
    result["records_scanned"] = first["deliveries"] + last["deliveries"]
    return result


def summarize(merchant, opening_pin, closing_pin, first, last, additions):
    currencies = []
    before = {row["currency"]:row for row in first["totals"]}
    fields = ("events", "captured", "refunded", "net")
    for row in last["totals"]:
        start = {key:before.get(row["currency"], {}).get(key, 0) for key in fields}
        end = {key:row[key] for key in fields}
        currencies.append(dict(currency=row["currency"], opening=start, closing=end,
                               change={key:end[key]-start[key] for key in fields}))
    return dict(merchant=merchant, opening_manifest=opening_pin, closing_manifest=closing_pin,
                opening_events=first["unique_events"], closing_events=last["unique_events"],
                added_ids=additions, currencies=currencies)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--merchant", required=True)
    for label in ("opening", "closing"):
        parser.add_argument("--"+label, required=True, type=Path)
        parser.add_argument("--"+label+"-pin", required=True)
    args = parser.parse_args()
    print(json.dumps(bridge(args.merchant, args.opening, args.opening_pin,
                            args.closing, args.closing_pin), indent=2))
