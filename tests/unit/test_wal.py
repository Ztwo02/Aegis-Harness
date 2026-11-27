import asyncio
import sqlite3
from contextlib import closing

import pytest

from aegis_harness.reliability.plan_hash import StepIdentity
from aegis_harness.reliability.wal import (
    NeedsReconciliation,
    Outcome,
    Reconciliation,
    WriteAheadLog,
    connection,
)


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
