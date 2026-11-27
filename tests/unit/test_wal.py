import asyncio
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest

from aegis_harness.core.graph import open_harness
from aegis_harness.core.types import (
    ApprovalToken,
    ExecutionPlan,
    Phase,
    RevisionRequest,
    RunStatus,
    TaskSpec,
)
from aegis_harness.reliability.plan_hash import StepIdentity, bind_step
from aegis_harness.reliability.wal import (
    NeedsReconciliation,
    Outcome,
    Reconciliation,
    WriteAheadLog,
    connection,
)
from aegis_harness.tools.registry import ToolKind, ToolRegistry
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.seed_db import seed_database
from demos.enterprise_ops.tools import InventoryFix, build_registry


@pytest.fixture
def identity():
    return StepIdentity("session", "a" * 64, 0, "write", "b" * 64)


async def test_live_owner_is_not_reconciled_or_redispatched(tmp_path, identity):
    path = tmp_path / "execution.db"
    started, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def write():
        calls.append(1)
        started.set()
        await release.wait()
        return {"value": 0}

    first = asyncio.create_task(WriteAheadLog(path).execute(identity, write))
    await asyncio.wait_for(started.wait(), 5)
    other = asyncio.create_task(WriteAheadLog(path).execute(identity, write))
    release.set()
    assert await asyncio.gather(first, other) == [{"value": 0}, {"value": 0}]
    assert calls == [1]
    async with connection(path) as db:
        for setting, expected in [
            ("journal_mode", "wal"),
            ("synchronous", 2),
            ("busy_timeout", 10000),
        ]:
            assert (await db.execute_fetchall(f"PRAGMA {setting}"))[0][0] == expected


@pytest.mark.parametrize("mode", ["absent", "unknown", "read-error", "applied", "not-applied"])
async def test_pending_requires_definitive_evidence(tmp_path, identity, mode):
    path = tmp_path / "execution.db"
    log = WriteAheadLog(path)

    async def interrupted():
        raise TimeoutError("uncertain completion")

    with pytest.raises(TimeoutError):
        await log.execute(identity, interrupted)
    attempts = []

    async def write():
        attempts.append(1)
        return "retried"

    async def reconcile():
        if mode == "read-error":
            raise OSError("ledger unavailable")
        return Reconciliation(
            {
                "unknown": Outcome.UNKNOWN,
                "applied": Outcome.APPLIED,
                "not-applied": Outcome.NOT_APPLIED,
            }[mode],
            None,
        )

    if mode in ("absent", "unknown", "read-error"):
        with pytest.raises((NeedsReconciliation, OSError)):
            await log.execute(identity, write, None if mode == "absent" else reconcile)
        assert not attempts
        expected = ("PENDING", 1)
    else:
        value = await log.execute(identity, write, reconcile)
        assert value == ("retried" if mode == "not-applied" else None)
        assert await log.execute(identity, interrupted) == value
        assert len(attempts) == int(mode == "not-applied")
        expected = ("COMMITTED", 1 + len(attempts))
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT status, attempts FROM wal_entries").fetchone() == expected


@pytest.mark.parametrize("missing", [True, False], ids=["no-hook", "unknown"])
async def test_ambiguous_write_is_durably_referred_to_operator(tmp_path, missing):
    database, checkpoint = tmp_path / "business.db", tmp_path / "cp.db"
    task = TaskSpec(
        session_id="s", objective="Repair", target_db_fingerprint=seed_database(database)
    )
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as first:
        waiting = await first.start(task)
        plan = ExecutionPlan.model_validate(waiting["plan"])
        key = bind_step(plan, plan.plan_hash, 0, plan.steps[0])

        async def lost_receipt():
            raise TimeoutError("no receipt")

        with pytest.raises(TimeoutError):
            await first.wal.execute(key, lost_receipt)
    registry = ToolRegistry(tmp_path / "artifacts.db")

    async def write(args, context):
        pytest.fail("an ambiguous action must not be dispatched")

    async def unresolved(args, context):
        return Reconciliation(Outcome.UNKNOWN)

    registry.register(
        "apply_inventory_fix",
        "test write",
        ToolKind.WRITE,
        InventoryFix,
        write,
        reconcile=None if missing else unresolved,
    )
    async with open_harness(checkpoint, InventoryMock(), registry) as second:
        token = ApprovalToken(
            plan_hash=plan.plan_hash,
            approver="ops",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        stopped = await second.resume(task.session_id, token)
        assert stopped["status"] == RunStatus.NEEDS_RECONCILIATION and stopped["results"] == []
    async with open_harness(checkpoint, InventoryMock(), registry) as reopened:
        assert await reopened.recover(task.session_id) == stopped
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT quantity FROM inventory WHERE sku='SKU-100'").fetchone() == (-3,)
        assert db.execute("SELECT count(*) FROM audit_logs").fetchone() == (0,)


async def test_two_runtimes_cannot_branch_the_same_approval(tmp_path):
    database, checkpoint = tmp_path / "business.db", tmp_path / "cp.db"
    task = TaskSpec(
        session_id="s", objective="Repair", target_db_fingerprint=seed_database(database)
    )
    entered, release = asyncio.Event(), asyncio.Event()

    class SlowVerify(InventoryMock):
        async def stream(self, phase, messages, tools):
            if phase == Phase.VERIFY:
                entered.set()
                await release.wait()
            async for delta in super().stream(phase, messages, tools):
                yield delta

    async with (
        open_harness(checkpoint, SlowVerify(), build_registry(database)) as first,
        open_harness(checkpoint, InventoryMock(), build_registry(database)) as second,
    ):
        waiting = await first.start(task)
        with pytest.raises(ValueError, match="no approved checkpoint"):
            await second.recover(task.session_id)
        token = ApprovalToken(
            plan_hash=waiting["plan_hash"],
            approver="ops",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        approved = asyncio.create_task(first.resume(task.session_id, token))
        await asyncio.wait_for(entered.wait(), 10)
        revision = asyncio.create_task(
            second.resume(task.session_id, RevisionRequest(feedback="recheck"))
        )
        release.set()
        assert (await approved)["status"] == RunStatus.DONE
        with pytest.raises(ValueError, match="not waiting"):
            await revision
