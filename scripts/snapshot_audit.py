"""Report four financial consistency checks from one PostgreSQL MVCC snapshot."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import os
import sys
import stat
import re
from tempfile import NamedTemporaryFile
from time import perf_counter

import psycopg

ROOT = Path(__file__).resolve().parents[1]
CHECKS = {
    "receipts": "reconcile_finalized_receipts.sql",
    "postings": "reconcile_ledger.sql",
    "counters": "reconcile_payment_counters.sql",
    "authorizations": "reconcile_authorizations.sql",
}


@contextmanager
def snapshot():
    """Use libpq's normal connection settings, e.g. PGHOST and PGDATABASE."""
    with psycopg.connect(client_encoding="UTF8") as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        yield conn


def finding_query(filename):
    sql = (ROOT / "sql" / filename).read_text().rstrip().removesuffix(";")
    return f"SELECT to_jsonb(r) FROM ({sql}) r"


def iter_checks(conn):
    for name, filename in CHECKS.items():
        start = perf_counter()
        # PostgreSQL converts exact minor-unit NUMERIC values to JSON numbers.
        rows = conn.execute(finding_query(filename)).fetchall()
        findings = [row[0] for row in rows]
        yield name, {"findings": findings, "elapsed_ms": round((perf_counter() - start) * 1000, 3)}


def audit():
    with snapshot() as conn:
        # The first statement pins the snapshot for the rest of this transaction.
        version, isolation, access = conn.execute("""
            SELECT current_setting('server_version'), current_setting('transaction_isolation'),
                   current_setting('transaction_read_only')
        """).fetchone()
        checks = dict(iter_checks(conn))
    return {"postgresql": version, "isolation": isolation, "read_only": access == "on", "checks": checks}


def encode_line(record):
    return (json.dumps(record, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")


def limit_snapshot_idle(conn, timeout_ms):
    if not 1 <= timeout_ms <= 2_147_483_647:
        raise ValueError("Snapshot idle timeout must be 1 through 2147483647 milliseconds.")
    # pg_settings normalizes this GUC to milliseconds. Zero means unlimited.
    conn.execute("""
        SELECT set_config(name, least(nullif(setting::int, 0), %s)::text, true)
        FROM pg_settings WHERE name = 'idle_in_transaction_session_timeout'
    """, (timeout_ms,))


def stream_export(output, fetch_size, idle_timeout_ms=None):
    if fetch_size < 1:
        raise ValueError("Fetch size must be positive.")
    counts = dict.fromkeys(CHECKS, 0)
    digest = sha256()
    with snapshot() as conn:
        if idle_timeout_ms is not None:
            limit_snapshot_idle(conn, idle_timeout_ms)
        for name, filename in CHECKS.items():
            with conn.cursor(name="audit_findings") as cursor:
                cursor.itersize = fetch_size
                cursor.execute(finding_query(filename))
                for (finding,) in cursor:
                    line = encode_line({"type": "finding", "check": name, "finding": finding})
                    output.write(line)
                    digest.update(line)
                    counts[name] += 1
    output.write(encode_line({"type": "complete", "counts": counts, "sha256": digest.hexdigest()}))
    output.flush()


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate field in export.")
    return fields


def verify_export(source):
    counts = dict.fromkeys(CHECKS, 0)
    digest = sha256()
    for line in source:
        if not line.endswith(b"\n"):
            raise ValueError("Truncated record.")
        record = json.loads(line, object_pairs_hook=unique_fields)
        if isinstance(record, dict) and record.get("type") == "complete":
            expected = {"type": "complete", "counts": counts, "sha256": digest.hexdigest()}
            if encode_line(record) != encode_line(expected) or source.read(1):
                raise ValueError("Invalid completion record or trailing bytes.")
            return expected
        if (not isinstance(record, dict) or record.get("type") != "finding"
                or not isinstance(record.get("check"), str) or record["check"] not in counts
                or not isinstance(record.get("finding"), dict)):
            raise ValueError("Invalid finding record.")
        counts[record["check"]] += 1
        digest.update(line)
    raise ValueError("Missing completion record.")


class GenerationConflict(Exception):
    """The committed destination no longer matches the caller's expectation."""


def check_generation(destination, expected):
    try:
        metadata = destination.lstat()
    except FileNotFoundError:
        actual = "missing"
    else:
        if not stat.S_ISREG(metadata.st_mode):
            raise OSError(f"Conditional destination must be a regular file: {destination}")
        if expected == "missing":
            raise GenerationConflict("Expected missing destination; a report already exists.")
        with destination.open("rb") as current:
            digest = sha256()
            while chunk := current.read(1024 * 1024):
                digest.update(chunk)
            actual = digest.hexdigest()
    if actual != expected:
        raise GenerationConflict(f"Expected generation {expected}; found {actual}.")


def publish_export(destination, fetch_size, idle_timeout_ms=None, expected_generation=None):
    """Atomically replace a local report after validating and syncing its staged bytes."""
    import fcntl  # The local publication mode uses POSIX advisory directory locks.

    directory_fd = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
    staged_path = None
    try:
        with NamedTemporaryFile(mode="w+b", prefix=".snapshot-audit-", suffix=".tmp",
                                dir=destination.parent, delete=False) as staged:
            staged_path = Path(staged.name)
            stream_export(staged, fetch_size, idle_timeout_ms)
            staged.seek(0)
            verify_export(staged)
            os.fsync(staged.fileno())
        # Lock the persistent directory inode, never the replaceable destination.
        # All cooperating publishers enter this section after staging and DB commit.
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
        if expected_generation is not None:
            check_generation(destination, expected_generation)
        os.replace(staged_path, destination)
        staged_path = None
        try:
            os.fsync(directory_fd)
        except OSError as error:
            raise OSError("Verified report installed, but directory sync failed; "
                          "crash durability is unconfirmed.") from error
    finally:
        try:
            if staged_path is not None:
                staged_path.unlink(missing_ok=True)
        finally:
            os.close(directory_fd)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--ndjson", action="store_true", help="Stream findings with a completion trailer.")
    mode.add_argument("--verify-ndjson", action="store_true", help="Verify NDJSON on standard input.")
    parser.add_argument("--fetch-size", type=int, default=128)
    parser.add_argument("--snapshot-idle-timeout-ms", type=int, metavar="MS",
                        help="NDJSON only: cap PostgreSQL idle time between cursor operations.")
    parser.add_argument("--publish", type=Path, metavar="PATH",
                        help="NDJSON only: verify and atomically publish a local file.")
    parser.add_argument("--expect-generation", metavar="SHA256|missing",
                        help="Publish only if the current file has this digest or is missing.")
    args = parser.parse_args()
    if args.expect_generation is not None:
        if args.publish is None:
            parser.error("--expect-generation requires --publish")
        if args.expect_generation != "missing" and not re.fullmatch("[a-f0-9]{64}", args.expect_generation):
            parser.error("--expect-generation requires a lowercase SHA-256 digest or missing")
    if args.publish is not None and not args.ndjson:
        parser.error("--publish requires --ndjson")
    if args.snapshot_idle_timeout_ms is not None:
        if not args.ndjson or not 1 <= args.snapshot_idle_timeout_ms <= 2_147_483_647:
            parser.error("--snapshot-idle-timeout-ms requires --ndjson and 1 to 2147483647 ms")
    if args.fetch_size < 1:
        parser.error("--fetch-size must be positive")
    try:
        if args.publish is not None:
            publish_export(args.publish, args.fetch_size, args.snapshot_idle_timeout_ms, args.expect_generation)
        elif args.ndjson:
            stream_export(sys.stdout.buffer, args.fetch_size, args.snapshot_idle_timeout_ms)
        elif args.verify_ndjson:
            print(json.dumps(verify_export(sys.stdin.buffer)))
        else:
            print(json.dumps(audit(), indent=2))
    except GenerationConflict as error:
        parser.exit(3, f"Publication conflict: {error}\n")
    except BrokenPipeError:
        # Closing the stream unwound the DB transaction. Prevent another flush at exit.
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
        sys.exit(1)
    except (ValueError, OSError, psycopg.OperationalError) as error:
        parser.exit(1, f"{error}\n")
