"""Single-use local inventory fixtures for the web console."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from aegis_harness.core.events import EventBus
from aegis_harness.core.graph import Harness, RunState, open_harness
from aegis_harness.core.types import ApprovalToken, Contract, Phase, TaskSpec
from aegis_harness.reliability.wal import CrashPoint
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.scenarios import prepare_scenario
from demos.enterprise_ops.seed_db import connect
from demos.enterprise_ops.tools import build_registry

InterruptAt = Literal["post_pending_pre_exec", "post_exec_pre_commit"]


class ConsoleRequest(Contract):
    scenario: Literal["negative_inventory", "multi_sku_negative"] = "negative_inventory"


class _Interrupted(BaseException):
    """Unwind the worker without the graph converting a tool Exception into a failure."""


class Sandbox:
    """Keep the mock model, business DB, memory, checkpoint and WAL local to one run."""

    def __init__(self, workdir: Path, session_id: str) -> None:
        # Only server-issued IDs are ever used as path components.
        if not self.matches(session_id):
            raise ValueError("invalid console session ID")
        self.session_id = session_id
        self.root = workdir / "console" / session_id
        self.database = self.root / "enterprise.db"
        self.checkpoint = self.root / "checkpoints.db"

    @staticmethod
    def matches(session_id: str) -> bool:
        return re.fullmatch(r"console-[0-9a-f]{32}", session_id) is not None

    @classmethod
    async def create(cls, workdir: Path, req: ConsoleRequest) -> tuple[Sandbox, TaskSpec]:
        demo = cls(workdir, f"console-{uuid4().hex}")
        await asyncio.to_thread(demo.root.mkdir, parents=True, exist_ok=False)
        fp, objective = await asyncio.to_thread(prepare_scenario, demo.database, req.scenario)
        return demo, TaskSpec(
            session_id=demo.session_id, objective=objective, target_db_fingerprint=fp
        )

    @asynccontextmanager
    async def open(
        self, bus: EventBus, interrupt_at: InterruptAt | None = None
    ) -> AsyncIterator[Harness]:
        def stop_at_boundary(point: CrashPoint) -> None:
            if point == interrupt_at:
                raise _Interrupted

        async with open_harness(
            self.checkpoint,
            InventoryMock(),
            build_registry(self.database),
            events=bus,
            crash_hook=stop_at_boundary,
        ) as harness:
            yield harness

    async def start(self, bus: EventBus, task: TaskSpec) -> RunState:
        async with self.open(bus) as harness:
            return await harness.start(task)

    async def interruptible_resume(
        self, harness: Harness, decision: ApprovalToken, point: InterruptAt
    ) -> RunState:
        # Catch only our private signal, after both SQLite guards have unwound. The
        # next request reopens the durable checkpoint with no interruption hook.
        try:
            return await harness.resume(self.session_id, decision)
        except _Interrupted:
            await harness.events.emit(
                self.session_id, Phase.COMMIT_EXECUTION, "demo.interrupted", point=point
            )
            return await harness.state(self.session_id)

    def evidence(self) -> dict[str, Any]:
        """Read independent durable evidence, including a write not yet in graph results."""
        with connect(self.database) as db:
            inventory = [
                dict(row) for row in db.execute("SELECT sku, quantity FROM inventory ORDER BY sku")
            ]
            audit = [
                dict(row)
                for row in db.execute(
                    """SELECT sku, old_quantity, new_quantity, idempotency_key
                       FROM audit_logs WHERE session_id=? ORDER BY audit_id""",
                    (self.session_id,),
                )
            ]
            receipts = db.execute("SELECT COUNT(*) FROM idempotency_ledger").fetchone()[0]

        wal = self.checkpoint.with_suffix(".executions.db")
        entries = []
        if wal.is_file():
            with connect(wal) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE name='wal_entries'").fetchone():
                    entries = [
                        dict(row)
                        for row in db.execute(
                            """SELECT step_index, status, attempts, idempotency_key FROM wal_entries
                               WHERE thread_id=? ORDER BY step_index""",
                            (self.session_id,),
                        )
                    ]
        return {"inventory": inventory, "audit": audit, "receipts": receipts, "wal": entries}
