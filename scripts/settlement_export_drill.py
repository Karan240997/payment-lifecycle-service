"""Check a live two-JVM settlement snapshot against completed HTTP calls."""
from contextlib import closing
import json
from multiprocessing import get_context
import os
from pathlib import Path
import signal
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter

import psycopg
from settlement_export import export
from settlement_manifest import ingest
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import check
from two_instance import expect, require, send, service


def payment(ports, tenant, number):
    name, currency = f"p{number}", ("EUR", "USD")[number % 2]
    events = []
    for index, (kind, minor) in enumerate((("authorize", 1500), ("capture", 500 + number), ("refund", 100))):
        url = f"/payments/{name}/{kind}"
        key = f"{name}-{kind}"
        body = {"currency": currency, "amountMinor": minor}
        port = (number + index) % 2
        first = expect(send(ports[port], url, "POST", body, key, merchant=tenant))
        require(first["state"] == "SUCCEEDED", first)
        if kind == "capture":
            replay = expect(send(ports[1-port], url, "POST", body, key, merchant=tenant))
            require(replay["operationId"] == first["operationId"], replay)
        events.append(dict(merchant=tenant, event_id=first["operationId"], payment=name,
                           currency=currency, kind=kind, minor=minor))
    return events


def worker(channel, directory, tenant):
    def pause():
        channel.send("snapshot")
        require(channel.recv() == "continue", "unexpected control")
    def staged():
        channel.send("staged")
        require(channel.recv() == "publish", "unexpected publication control")
    with channel:
        channel.send(export(directory, tenant, "opening", 7, snapshot_ready=pause, before_publish=staged))


def receive(channel):
    require(channel.poll(30), "worker timed out")
    return channel.recv()


def observed_export(directory, tenant, during, kill):
    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=worker, args=(child, directory, tenant))
    start = perf_counter()
    proc.start()
    child.close()
    try:
        require(receive(parent) == "snapshot", "snapshot not pinned")
        during()
        parent.send("continue")
        require(receive(parent) == "staged", "segments not staged")
        require(not (directory / "manifest.json").exists(), "premature manifest")
        if kill:
            proc.kill()
            proc.join(10)
            require(proc.exitcode == -signal.SIGKILL, "publisher survived")
            require(not (directory / "manifest.json").exists(), "manifest survived kill")
            return {"exit": proc.exitcode}
        parent.send("publish")
        receipt = receive(parent)
        proc.join(10)
        require(proc.exitcode == 0, "publisher failed")
        return dict(receipt, wall_ms=round(1000*(perf_counter()-start), 3))
    finally:
        if proc.is_alive():
            proc.kill()
            proc.join()
        parent.close()


def verify(directory, tenant, oracle, database):
    manifest = directory / "manifest.json"
    descriptor = json.loads(manifest.read_text())
    actual = [json.loads(line) for part in descriptor["segments"]
              for line in (directory / part["file"]).read_bytes().splitlines()]
    require(actual == sorted(oracle, key=lambda e:e["event_id"]), "HTTP oracle differs from export")
    with closing(connect(database)) as db:
        require(ingest(db, tenant, manifest)["complete"], "incomplete feed")
        document = publish(db, tenant, manifest)
        check(document, oracle)
        require(ingest(db, tenant, manifest)["complete"], "incomplete replay")
        require(publish(db, tenant, manifest) == document, "replay changed statement")
        return json.loads(document)["statement"]["totals"]


def trial(root, ports, pg, count):
    tenant, peer = f"sample-{count}", f"peer-{count}"
    pg.execute("INSERT INTO merchants(id) VALUES (%s),(%s)", (tenant, peer))
    oracle = [e for n in range(count) for e in payment(ports, tenant, n)]
    payment(ports, peer, 0)
    directory = root / tenant
    crash = observed_export(directory, tenant, lambda:None, True)
    later = []
    def write_after_pin():
        later.extend(payment(ports, tenant, count))
        payment(ports, peer, 1)
    first = observed_export(directory, tenant, write_after_pin, False)
    database = root / "settlement.db"
    totals = verify(directory, tenant, oracle, database)
    next_dir = root / (tenant + "-next")
    start = perf_counter()
    second = export(next_dir, tenant, "next", 7)
    second["wall_ms"] = round(1000*(perf_counter()-start), 3)
    next_totals = verify(next_dir, tenant, oracle + later, database)
    require(verify(directory, tenant, oracle, database) == totals, "first statement changed")
    try:
        export(next_dir, tenant, "replacement", 7)
    except FileExistsError:
        pass
    else:
        raise AssertionError("replaced a published manifest")
    return dict(payments=count, before=first, after=second, capture_retries=count+3,
                peer_operations_excluded=6, crash=crash, opening_totals=totals, next_totals=next_totals)


def controls(root, ports, pg):
    tenant = "control"
    pg.execute("INSERT INTO merchants(id) VALUES (%s)", (tenant,))
    empty = root / "empty"
    result = export(empty, tenant, "empty", 1)
    require(result["records"] == 0 and result["segments"] == 1, result)
    require(verify(empty, tenant, [], root / "empty.db") == [], "nonempty statement")
    oracle = payment(ports, tenant, 0)
    last = max(event["event_id"] for event in oracle)
    pg.execute("DELETE FROM outbox WHERE event_id=%s", (last,))
    broken = root / "broken"
    try:
        export(broken, tenant, "broken", 1)
    except ValueError as exc:
        require("missing its outbox" in str(exc), exc)
    else:
        raise AssertionError("published an incomplete outbox")
    require(not (broken / "manifest.json").exists(), "partial manifest")
    return {"empty_statement_events": 0, "missing_outbox_blocked": True}


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use the disposable PostgreSQL wrapper")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "export-a") as (a, _), service(root, "export-b") as (b, _):
            return dict(postgres=pg.info.server_version, sqlite=sqlite3.sqlite_version,
                        trials=[trial(root, (a,b), pg, n) for n in (4,32)],
                        controls=controls(root, (a,b), pg))


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
