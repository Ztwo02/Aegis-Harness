"""Durable execution receipts and read-only reconciliation for interrupted writes."""

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Literal, cast

import aiosqlite
from pydantic import JsonValue

from aegis_harness.core.events import EventBus
from aegis_harness.core.types import Phase, canonical_json, digest

from .plan_hash import StepIdentity

CrashPoint = Literal[
    "pre_pending", "post_pending_pre_exec", "post_exec_pre_commit", "post_commit_pre_checkpoint"
]
CrashHook = Callable[[CrashPoint], None]


class Outcome(StrEnum):
    APPLIED = "APPLIED"
    NOT_APPLIED = "NOT_APPLIED"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class Reconciliation:
    outcome: Outcome
    result: JsonValue = None


class NeedsReconciliation(RuntimeError):
    """The previous write could not be conclusively accounted for."""


@asynccontextmanager
async def connection(path: Path) -> AsyncIterator[aiosqlite.Connection]:
    async with aiosqlite.connect(path, isolation_level=None, timeout=10) as db:
        await db.execute("PRAGMA busy_timeout=10000")
        async with db.execute("PRAGMA journal_mode=WAL") as cursor:
            row = await cursor.fetchone()
            if row is None or row[0] != "wal":
                raise RuntimeError("execution log requires SQLite WAL mode")
        await db.execute("PRAGMA synchronous=FULL")
        yield db


class WriteAheadLog:
    def __init__(
        self, path: Path, *, hook: CrashHook | None = None, events: EventBus | None = None
    ) -> None:
        self.path = path
        self._guard = path.with_name(path.stem + ".lock.db")
        self._hook = hook or (lambda point: None)
        self.events = events

    async def _emit(self, step: StepIdentity, name: str, **details: JsonValue) -> None:
        if self.events is not None:
            await self.events.emit(
                step.thread_id,
                Phase.COMMIT_EXECUTION,
                name,
                step_index=step.index,
                idempotency_key=step.key,
                **details,
            )

    @asynccontextmanager
    async def session_guard(self, thread_id: str) -> AsyncIterator[None]:
        # Serialize checkpoint decisions for the same thread across CLI processes.
        # Distinct threads retain independent investigation and approval lifecycles.
        path = self.path.with_name(f"{self.path.stem}.{digest(thread_id)}.lock.db")
        async with connection(path) as db:
            await db.execute("BEGIN IMMEDIATE")
            yield

    async def execute(
        self,
        step: StepIdentity,
        dispatch: Callable[[], Awaitable[JsonValue]],
        reconcile: Callable[[], Awaitable[Reconciliation]] | None = None,
    ) -> JsonValue:
        # This separate writer lock spans the two durable WAL transactions and the
        # external effect. Process death releases it without expiring a live owner's lease.
        async with connection(self._guard) as guard:
            await guard.execute("BEGIN IMMEDIATE")
            async with connection(self.path) as db:
                await db.execute("""CREATE TABLE IF NOT EXISTS wal_entries (
                    idempotency_key TEXT PRIMARY KEY, thread_id TEXT NOT NULL, plan_hash TEXT NOT NULL,
                    step_index INTEGER NOT NULL, tool_name TEXT NOT NULL, args_hash TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('PENDING','COMMITTED')),
                    attempts INTEGER NOT NULL, result_json TEXT)""")
                self._hook("pre_pending")
                await db.execute("BEGIN IMMEDIATE")
                key = step.key
                async with db.execute(
                    "SELECT status, result_json FROM wal_entries WHERE idempotency_key=?", (key,)
                ) as cursor:
                    row = await cursor.fetchone()
                if row is None:
                    await db.execute(
                        """INSERT INTO wal_entries VALUES
                        (?, ?, ?, ?, ?, ?, 'PENDING', 1, NULL)""",
                        (
                            key,
                            step.thread_id,
                            step.plan_hash,
                            step.index,
                            step.tool,
                            step.args_hash,
                        ),
                    )
                await db.commit()
                if row is not None:
                    if row[0] == "COMMITTED":
                        await self._emit(step, "wal.cached")
                        return cast(JsonValue, json.loads(row[1]))
                    if reconcile is None:
                        await self._emit(step, "wal.reconcile", outcome=Outcome.UNKNOWN.value)
                        raise NeedsReconciliation("PENDING write has no reconciliation hook")
                    observed = await reconcile()
                    await self._emit(step, "wal.reconcile", outcome=observed.outcome.value)
                    if observed.outcome == Outcome.APPLIED:
                        return await self._commit(db, step, observed.result)
                    if observed.outcome != Outcome.NOT_APPLIED:
                        raise NeedsReconciliation("read-only reconciliation was inconclusive")
                    await db.execute(
                        "UPDATE wal_entries SET attempts=attempts+1 WHERE idempotency_key=?", (key,)
                    )
                self._hook("post_pending_pre_exec")
                await self._emit(step, "wal.pending", retry=row is not None)
                result = await dispatch()
                self._hook("post_exec_pre_commit")
                return await self._commit(db, step, result)

    async def _commit(
        self, db: aiosqlite.Connection, step: StepIdentity, result: JsonValue
    ) -> JsonValue:
        await db.execute("BEGIN IMMEDIATE")
        await db.execute(
            """UPDATE wal_entries SET status='COMMITTED', result_json=?
                            WHERE idempotency_key=? AND status='PENDING'""",
            (canonical_json(result), step.key),
        )
        await db.commit()
        self._hook("post_commit_pre_checkpoint")
        await self._emit(step, "wal.committed")
        return result
