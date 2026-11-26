"""Create the inventory incident once, leaving existing demo data intact."""

import argparse
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import uuid4

from aegis_harness.core.types import digest

SCHEMA = (
    "CREATE TABLE database_identity (instance_id TEXT NOT NULL)",
    "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
    "CREATE TABLE inventory (sku TEXT PRIMARY KEY, quantity INTEGER NOT NULL)",
    """CREATE TABLE orders (
        order_id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL REFERENCES customers,
        sku TEXT NOT NULL REFERENCES inventory, quantity INTEGER NOT NULL CHECK(quantity > 0),
        note TEXT NOT NULL)""",
    """CREATE TABLE audit_logs (
        audit_id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, idempotency_key TEXT UNIQUE NOT NULL,
        sku TEXT NOT NULL REFERENCES inventory, old_quantity INTEGER NOT NULL,
        new_quantity INTEGER NOT NULL)""",
    """CREATE TABLE idempotency_ledger (
        idempotency_key TEXT PRIMARY KEY, result_json TEXT NOT NULL)""",
)


@contextmanager
def connect(path: Path, *, mode: str = "ro") -> Iterator[sqlite3.Connection]:
    uri = f"{path.resolve().as_uri()}?mode={mode}"
    with closing(sqlite3.connect(uri, uri=True, timeout=10, isolation_level=None)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=10000")
        db.execute("PRAGMA foreign_keys=ON")
        if mode == "ro":
            db.execute("PRAGMA query_only=ON")
        else:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise RuntimeError("the business database requires WAL mode")
            db.execute("PRAGMA synchronous=FULL")
        yield db


def fingerprint(db: sqlite3.Connection) -> str:
    instance = db.execute("SELECT instance_id FROM database_identity").fetchone()[0]
    filename = db.execute("PRAGMA database_list").fetchone()["file"]
    return digest(["enterprise_ops", os.path.normcase(os.path.realpath(filename)), instance])


def seed_database(path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with connect(path, mode="rwc") as db, db:
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' LIMIT 1").fetchone():
            for statement in SCHEMA:
                db.execute(statement)
            db.execute("INSERT INTO database_identity VALUES (?)", (uuid4().hex,))
            db.executemany("INSERT INTO customers VALUES (?, ?)", [(1, "Northwind"), (2, "Harbor")])
            db.executemany(
                "INSERT INTO inventory VALUES (?, ?)", [("SKU-100", -3), ("SKU-200", 12)]
            )
            db.executemany(
                "INSERT INTO orders VALUES (?, ?, ?, ?, ?)",
                [
                    (101, 1, "SKU-100", 3, "Backorder under investigation"),
                    (102, 2, "SKU-200", 2, "Ready for pickup"),
                ],
            )
        return fingerprint(db)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    print(seed_database(parser.parse_args().database))
