"""Compare a manifest bridge against HTTP results from two disposable JVMs."""
from contextlib import closing
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import psycopg
from settlement_bridge import bridge
from settlement_export import export
from settlement_export_drill import payment, verify
from settlement_projection import connect
from settlement_statement import publish
from statement_drill import expected
from two_instance import expect, require, send, service


def trial(root, ports, pg, count):
    tenant = f"bridge-{count}"
    pg.execute("INSERT INTO merchants(id) VALUES (%s)", (tenant,))
    opening = [event for n in range(count) for event in payment(ports, tenant, n)]
    path = "/payments/p0/capture"
    payload = dict(currency="EUR", amountMinor=17)
    key = "delayed-capture"
    pending = expect(send(ports[0], path, "POST", payload, key, "processor-reply-lost", tenant), 202)
    require(pending["state"] == "PENDING", pending)

    def snapshot(generation, oracle):
        directory = root / (tenant+"-"+generation)
        export(directory, tenant, generation, 7)
        database = root / (tenant+".db")
        verify(directory, tenant, oracle, database)
        manifest = directory / "manifest.json"
        with closing(connect(database)) as db:
            document = publish(db, tenant, manifest)
        pin = json.loads(document)["statement"]["manifest_sha256"]
        return manifest, pin, document

    first, opening_pin, first_document = snapshot("opening", opening)
    final = expect(send(ports[1], path, "POST", payload, key, merchant=tenant))
    require(final["operationId"] == pending["operationId"] and final["state"] == "SUCCEEDED", final)
    additions = [dict(merchant=tenant, event_id=final["operationId"], payment="p0",
                      currency="EUR", kind="capture", minor=17)]
    additions.extend(payment(ports, tenant, count))
    last, closing_pin, last_document = snapshot("closing", opening+additions)

    start = perf_counter()
    result = bridge(tenant, first, opening_pin, last, closing_pin)
    elapsed = round(1000*(perf_counter()-start), 3)
    require(result["added_ids"] == sorted(e["event_id"] for e in additions), "operation delta mismatch")
    actual = [dict(currency=r["currency"], **r["change"]) for r in result["currencies"] if r["change"]["events"]]
    require(actual == expected(additions), "currency delta mismatch")
    with closing(connect(root / (tenant+".db"))) as db:
        require(publish(db, tenant, first) == first_document and publish(db, tenant, last) == last_document,
                "bridge changed an original statement")
    return dict(result=result, bridge_wall_ms=elapsed, recovered_pending=final["operationId"],
                capture_retries=count+2)


def run():
    require(os.getenv("PROJECTION_DISPOSABLE") == "1", "use the disposable PostgreSQL wrapper")
    with TemporaryDirectory() as tmp, psycopg.connect(autocommit=True, client_encoding="UTF8") as pg:
        root = Path(tmp)
        with service(root, "bridge-a") as (a, _), service(root, "bridge-b") as (b, _):
            return dict(postgres=pg.info.server_version, trials=[trial(root, (a,b), pg, n) for n in (4,32)])


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
