"""Export one merchant's finalized operations into an immutable local manifest."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg

from settlement_projection import FIELDS


QUERY = """SELECT o.merchant, b.event_id, o.payment, o.currency, o.kind, o.minor
             FROM operations o LEFT JOIN outbox b ON b.event_id = o.id
            WHERE o.merchant = %s AND o.operation_state = 'SUCCEEDED'
            ORDER BY o.id COLLATE "C" """


def publish_segment(folder, ordinal, rows):
    digest = hashlib.sha256()
    with NamedTemporaryFile(dir=folder) as stage:
        for row in rows:
            if row[1] is None:
                raise ValueError("Finalized operation is missing its outbox event")
            line = json.dumps(dict(zip(FIELDS, row)), separators=(",", ":")).encode() + b"\n"
            stage.write(line)
            digest.update(line)
        stage.flush()
        name = f"segment-{ordinal}-{digest.hexdigest()}.ndjson"
        try:
            os.link(stage.name, folder / name)
        except FileExistsError:
            with (folder / name).open("rb") as existing:
                if hashlib.file_digest(existing, "sha256").digest() != digest.digest():
                    raise ValueError("Existing segment content differs")
    return {"file": name, "records": len(rows), "sha256": digest.hexdigest()}


def export(folder, merchant, generation, segment_rows, *, snapshot_ready=None, before_publish=None):
    if segment_rows < 1 or not merchant or not generation:
        raise ValueError("Expected a positive segment size, merchant and generation")
    folder.mkdir(parents=True, exist_ok=True)
    manifest = folder / "manifest.json"
    if manifest.exists():
        raise FileExistsError(manifest)
    segments = []
    with psycopg.connect(client_encoding="UTF8") as pg:
        pg.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        snapshot = pg.execute("SELECT pg_current_snapshot()::text").fetchone()[0]
        if snapshot_ready:
            snapshot_ready()
        with pg.cursor(name="settlement_rows") as cursor:
            cursor.execute(QUERY, (merchant,))
            while batch := cursor.fetchmany(segment_rows):
                segments.append(publish_segment(folder, len(segments), batch))
    if not segments:
        segments.append(publish_segment(folder, 0, []))
    payload = {"merchant": merchant, "generation": generation, "segments": segments}
    with NamedTemporaryFile(mode="w", dir=folder) as stage:
        json.dump(payload, stage, separators=(",", ":"))
        stage.flush()
        if before_publish:
            before_publish()
        os.link(stage.name, manifest)
    return {"snapshot": snapshot, "segments": len(segments),
            "records": sum(entry["records"] for entry in segments)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--merchant", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--segment-rows", type=int, default=1024)
    args = parser.parse_args()
    print(json.dumps(export(args.directory, args.merchant, args.generation, args.segment_rows)))
