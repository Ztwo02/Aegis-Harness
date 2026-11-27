"""Run the offline inventory incident and resume it with an explicit plan approval."""

import argparse
import asyncio
import getpass
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from aegis_harness.core.graph import open_harness
from aegis_harness.core.types import ApprovalToken, RunStatus, TaskSpec

from .mock_model import InventoryMock
from .seed_db import seed_database
from .tools import build_registry


async def run(
    workdir: Path, session: str, approve: str | None, approver: str, recover: bool = False
) -> int:
    database = workdir / "enterprise.db"
    checkpoint = workdir / "checkpoints.db"
    if (approve is not None or recover) and not (database.is_file() and checkpoint.is_file()):
        raise ValueError("no saved demo in this directory")
    await asyncio.to_thread(workdir.mkdir, parents=True, exist_ok=True)
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as harness:
        if recover:
            state = await harness.recover(session)
        elif approve is not None:
            token = ApprovalToken(
                plan_hash=approve,
                approver=approver,
                expires_at=datetime.now(UTC) + timedelta(minutes=10),
            )
            state = await harness.resume(session, token)
        else:
            state = await harness.state(session)
            if not state:
                task = TaskSpec(
                    session_id=session,
                    objective="Repair negative inventory and verify order integrity.",
                    target_db_fingerprint=await asyncio.to_thread(seed_database, database),
                )
                state = await harness.start(task)
    report = {
        key: value
        for key, value in state.items()
        if key not in ("findings", "task", "history", "memory_snapshot")
    }
    print(json.dumps({"session_id": session, **report}, ensure_ascii=False, indent=2))
    return 0 if state["status"] in (RunStatus.AWAITING_APPROVAL, RunStatus.DONE) else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", type=Path, default=Path(".aegis-demo"))
    parser.add_argument("--session", default="inventory-demo")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--approve", metavar="PLAN_HASH", help="approve the displayed plan hash")
    action.add_argument(
        "--recover", action="store_true", help="continue an interrupted approved execution"
    )
    parser.add_argument("--approver", default=getpass.getuser())
    args = parser.parse_args()
    try:
        return asyncio.run(
            run(args.workdir, args.session, args.approve, args.approver, args.recover)
        )
    except (ValueError, sqlite3.Error) as exc:
        parser.exit(2, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
