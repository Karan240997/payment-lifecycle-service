"""Report four financial consistency checks from one PostgreSQL MVCC snapshot."""
from contextlib import contextmanager
import json
from pathlib import Path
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


def iter_checks(conn):
    for name, filename in CHECKS.items():
        sql = (ROOT / "sql" / filename).read_text().rstrip().removesuffix(";")
        start = perf_counter()
        # PostgreSQL converts exact minor-unit NUMERIC values to JSON numbers.
        rows = conn.execute(f"SELECT to_jsonb(r) FROM ({sql}) r").fetchall()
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


if __name__ == "__main__":
    print(json.dumps(audit(), indent=2))
