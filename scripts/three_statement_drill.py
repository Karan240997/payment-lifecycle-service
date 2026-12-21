"""Review three pinned settlements from two PostgreSQL-backed HTTP instances."""
from contextlib import closing
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import psycopg

from indexed_bridge import indexed_bridge
from settlement_bridge import bridge
from settlement_export import export
from settlement_export_drill import payment
from settlement_manifest import ingest, read_manifest
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import check, expected
from two_instance import expect, require, send, service


def elapsed(start):
    return round(1000 * (perf_counter() - start), 3)


def take_snapshot(root, database, tenant, label, events):
    directory = root / label
    start = perf_counter()
    info = export(directory, tenant, label, 7)
    info["export_ms"] = elapsed(start)
    manifest = directory / "manifest.json"
    start = perf_counter()
    with closing(connect(database)) as db:
        require(ingest(db, tenant, manifest)["complete"], "incomplete export")
        document = publish(db, tenant, manifest)
    info["acceptance_publish_ms"] = elapsed(start)
    check(document, events)
    info["manifest_pin"] = json.loads(document)["statement"]["manifest_sha256"]
    info["generation"] = label
    return (manifest, info["manifest_pin"]), document, info


def review(root, tenant, snapshots, changes):
    database = root / "accepted.sqlite"
    intervals = []
    pairs = [(0, 1, changes[0]), (1, 2, changes[1]), (0, 2, changes[0] + changes[1])]
    for left, right, events in pairs:
        args = (tenant, *snapshots[left][0], *snapshots[right][0])
        start = perf_counter()
        reference = bridge(*args)
        replay_ms = elapsed(start)
        scanned = reference.pop("records_scanned")
        require(reference["added_ids"] == sorted(e["event_id"] for e in events), "HTTP operation IDs differ")
        amounts = [dict(currency=row["currency"], **row["change"]) for row in reference["currencies"]
                   if row["change"]["events"]]
        require(amounts == expected(events), "HTTP currency movements differ")
        start = perf_counter()
        require(indexed_bridge(database, *args) == reference, "indexed and full replay differ")
        intervals.append(dict(result=reference, replay_rows=scanned, replay_ms=replay_ms,
                              indexed_ms=elapsed(start), archived_indexed_ms=[]))

    archive = root / "archive"
    archive.mkdir()
    for (manifest, _), _, _ in snapshots:
        subdir = archive / manifest.parent.name
        subdir.mkdir()
        descriptor, _ = read_manifest(manifest, tenant)
        for segment in descriptor["segments"]:
            source = manifest.parent / segment["file"]
            source.rename(subdir / source.name)
    for (left, right, _), interval in zip(pairs, intervals):
        args = (tenant, *snapshots[left][0], *snapshots[right][0])
        for _ in range(3):
            start = perf_counter()
            actual = indexed_bridge(database, *args)
            interval["archived_indexed_ms"].append(elapsed(start))
            require(actual == interval["result"], "archiving changed review")
    with closing(connect(database)) as db:
        for (manifest, _), original, _ in snapshots:
            require(publish(db, tenant, manifest) == original, "published statement changed")
    return intervals


def trial(root, pg, ports, n):
    root.mkdir()
    tenant, peer = f"review-{n}", f"peer-{n}"
    pg.execute("INSERT INTO merchants(id) VALUES (%s),(%s)", (tenant, peer))
    database = root / "accepted.sqlite"
    initial = [event for i in range(n) for event in payment(ports, tenant, i)]
    peer_events = payment(ports, peer, 0)
    path, key = "/payments/p0/capture", "delayed-capture"
    body = dict(currency="EUR", amountMinor=17)
    pending = expect(send(ports[0], path, "POST", body, key, "processor-reply-lost", tenant), 202)
    require(pending["state"] == "PENDING", pending)
    snapshots = [take_snapshot(root, database, tenant, "opening", initial)]
    final = expect(send(ports[1], path, "POST", body, key, merchant=tenant))
    require(final["operationId"] == pending["operationId"] and final["state"] == "SUCCEEDED", final)
    middle = [dict(merchant=tenant, event_id=final["operationId"], payment="p0",
                   currency="EUR", kind="capture", minor=17)]
    middle.extend(payment(ports, tenant, n))
    peer_events.extend(payment(ports, peer, 1))
    snapshots.append(take_snapshot(root, database, tenant, "middle", initial + middle))
    last = payment(ports, tenant, n+1)
    peer_events.extend(payment(ports, peer, 2))
    snapshots.append(take_snapshot(root, database, tenant, "closing", initial + middle + last))
    return dict(opening_payments=n, pending_capture=final["operationId"], peer_events=len(peer_events),
                snapshots=[s[2] for s in snapshots], intervals=review(root, tenant, snapshots, [middle, last]))


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use the disposable PostgreSQL wrapper")
    with TemporaryDirectory() as temp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(temp)
        with service(root, "review-a") as (a, _), service(root, "review-b") as (b, _):
            return dict(postgres=pg.info.server_version, trials=[trial(root / str(n), pg, (a,b), n) for n in (4,32)])


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
