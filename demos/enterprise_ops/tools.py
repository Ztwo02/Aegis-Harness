"""SQLite tools used by the investigation, dry run, commit and verification phases."""

import asyncio
import sqlite3
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TypeVar

from pydantic import Field, JsonValue, TypeAdapter

from aegis_harness.core.types import Contract, DryRunReceipt, NonEmpty, Phase, canonical_json
from aegis_harness.reliability.wal import Outcome, Reconciliation
from aegis_harness.tools.registry import NoArgs, ToolContext, ToolDenied, ToolKind, ToolRegistry

from .seed_db import connect, fingerprint


class ReadQuery(Contract):
    sql: str = Field(min_length=1, max_length=8192)
    params: list[str | int | float | None] = Field(default_factory=list)
    limit: int = Field(default=25, ge=1, le=100)


class InventoryFix(Contract):
    sku: NonEmpty
    expected_quantity: int = Field(lt=0)
    new_quantity: int = Field(default=0, ge=0)


def _select_only(
    action: int, arg1: str | None, arg2: str | None, database: str | None, source: str | None
) -> int:
    if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_RECURSIVE):
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and arg2 in {
        "abs",
        "avg",
        "coalesce",
        "count",
        "date",
        "ifnull",
        "length",
        "like",
        "lower",
        "max",
        "min",
        "round",
        "sum",
        "total",
        "upper",
    }:
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _change(db: sqlite3.Connection, fix: InventoryFix, maximum: int) -> dict[str, JsonValue]:
    rows = db.execute(
        "UPDATE inventory SET quantity=? WHERE sku=? AND quantity=?",
        (fix.new_quantity, fix.sku, fix.expected_quantity),
    ).rowcount
    if rows != 1 or rows > maximum:
        raise ValueError("inventory changed since investigation or row bound exceeded")
    return {
        "sku": fix.sku,
        "before": fix.expected_quantity,
        "after": fix.new_quantity,
        "rows_affected": rows,
    }


class EnterpriseTools:
    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def _database(
        self, context: ToolContext, *, write: bool = False
    ) -> Iterator[sqlite3.Connection]:
        with connect(self.path, mode="rw" if write else "ro") as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if fingerprint(db) != context.target_db_fingerprint:
                raise ToolDenied("business database fingerprint changed")
            yield db

    def inspect_schema(self, args: NoArgs, context: ToolContext) -> JsonValue:
        with self._database(context) as db:
            return {
                row["name"]: row["sql"]
                for row in db.execute(
                    "SELECT name, sql FROM sqlite_schema WHERE type='table' ORDER BY name"
                )
            }

    def read(self, args: ReadQuery, context: ToolContext) -> JsonValue:
        with self._database(context) as db:
            db.set_authorizer(_select_only)
            # Bound expensive reads even if the async caller times out.
            db.set_progress_handler(lambda: 1, 1_000_000)
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 1_000_000)
            try:
                rows = db.execute(args.sql, args.params).fetchmany(args.limit + 1)
                return {
                    "rows": [
                        {
                            key: row[key].hex() if isinstance(row[key], bytes) else row[key]
                            for key in row.keys()
                        }
                        for row in rows[: args.limit]
                    ],
                    "truncated": len(rows) > args.limit,
                }
            finally:
                db.set_authorizer(None)

    def dry_run(self, fix: InventoryFix, context: ToolContext) -> JsonValue:
        with self._database(context, write=True) as db:
            try:
                preview = _change(db, fix, maximum=1)
            finally:
                db.rollback()
        return DryRunReceipt(
            tool_name="apply_inventory_fix",
            args=fix.model_dump(),
            expected_max_rows=1,
            summary=preview,
        ).model_dump(mode="json")

    def commit(self, fix: InventoryFix, context: ToolContext) -> JsonValue:
        key = context.idempotency_key
        if key is None or context.expected_max_rows is None:
            raise ToolDenied("missing approved execution context")
        with self._database(context, write=True) as db:
            existing = db.execute(
                "SELECT result_json FROM idempotency_ledger WHERE idempotency_key=?", (key,)
            ).fetchone()
            if existing:
                return TypeAdapter(dict[str, JsonValue]).validate_json(existing[0])
            result = _change(db, fix, context.expected_max_rows)
            db.execute(
                """INSERT INTO audit_logs
                (session_id, idempotency_key, sku, old_quantity, new_quantity)
                VALUES (?, ?, ?, ?, ?)""",
                (context.session_id, key, fix.sku, fix.expected_quantity, fix.new_quantity),
            )
            db.execute(
                "INSERT INTO idempotency_ledger VALUES (?, ?)", (key, canonical_json(result))
            )
            return result

    def reconcile(self, fix: InventoryFix, context: ToolContext) -> Reconciliation:
        with self._database(context) as db:
            row = db.execute(
                "SELECT result_json FROM idempotency_ledger WHERE idempotency_key=?",
                (context.idempotency_key,),
            ).fetchone()
            if row is None:
                return Reconciliation(Outcome.NOT_APPLIED)
            return Reconciliation(
                Outcome.APPLIED, TypeAdapter(dict[str, JsonValue]).validate_json(row[0])
            )

    def health(self, args: NoArgs, context: ToolContext) -> JsonValue:
        with self._database(context) as db:
            negative = db.execute("SELECT count(*) FROM inventory WHERE quantity < 0").fetchone()[0]
            orphan = db.execute("PRAGMA foreign_key_check").fetchone() is not None
            return {
                "healthy": negative == 0 and not orphan,
                "negative_inventory": negative,
                "foreign_key_violation": orphan,
            }


A = TypeVar("A", bound=Contract)
R = TypeVar("R")


def _off_thread(
    fn: Callable[[A, ToolContext], R],
) -> Callable[[A, ToolContext], Awaitable[R]]:
    async def call(args: A, context: ToolContext) -> R:
        worker = asyncio.create_task(asyncio.to_thread(fn, args, context))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            await worker
            raise

    return call


def build_registry(database: Path) -> ToolRegistry:
    ops = EnterpriseTools(database)
    registry = ToolRegistry(database.with_suffix(".artifacts.db"))
    investigate = frozenset({Phase.INVESTIGATE})
    registry.register(
        "inspect_schema",
        "Inspect the business table definitions.",
        ToolKind.READ_ONLY,
        NoArgs,
        _off_thread(ops.inspect_schema),
        phases=investigate,
    )
    registry.register(
        "run_readonly_sql",
        "Read up to 100 rows from the business database.",
        ToolKind.READ_ONLY,
        ReadQuery,
        _off_thread(ops.read),
        phases=investigate,
    )
    registry.register(
        "dry_run_sql_fix",
        "Preview a correction for one negative inventory row.",
        ToolKind.DRY_RUN,
        InventoryFix,
        _off_thread(ops.dry_run),
    )
    registry.register(
        "apply_inventory_fix",
        "Apply an approved inventory correction.",
        ToolKind.WRITE,
        InventoryFix,
        _off_thread(ops.commit),
        reconcile=_off_thread(ops.reconcile),
    )
    registry.register(
        "run_health_check",
        "Check inventory and order reference integrity.",
        ToolKind.READ_ONLY,
        NoArgs,
        _off_thread(ops.health),
        phases=frozenset({Phase.VERIFY}),
    )
    return registry
