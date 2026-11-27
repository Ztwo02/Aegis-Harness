"""Run one real graph in an isolated business database, or recover its checkpoint."""

import asyncio
import json
import os
import sys
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from aegis_harness.core.graph import open_harness
from aegis_harness.core.types import ApprovalToken, RunStatus, TaskSpec
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.seed_db import seed_database
from demos.enterprise_ops.tools import EnterpriseTools, build_registry


async def main(directory: Path, action: str) -> None:
    def hook(point):
        if point != os.environ.get("AEGIS_CRASH_HOOK"):
            return
        marker = directory / "ready.tmp"
        marker.write_text(point, encoding="ascii")
        marker.replace(directory / "ready")
        if os.environ["AEGIS_KILL_METHOD"] == "parent":
            threading.Event().wait()
        os._exit(137)

    # Observe entry to the business methods as well as their final database effects.
    def record(method):
        def observed(*args):
            with (directory / "calls").open("a", encoding="ascii") as trace:
                trace.write(method.__name__ + "\n")
            return method(*args)

        return observed

    database = directory / "business.db"
    with (
        patch.object(EnterpriseTools, "commit", record(EnterpriseTools.commit)),
        patch.object(EnterpriseTools, "reconcile", record(EnterpriseTools.reconcile)),
    ):
        async with open_harness(
            directory / "checkpoint.db", InventoryMock(), build_registry(database), crash_hook=hook
        ) as harness:
            if action == "recover":
                state = await harness.recover("incident")
                print(
                    json.dumps(
                        {
                            "status": state["status"],
                            "results": state["results"],
                            "health": state["health"],
                            "hash": state["approval"]["plan_hash"],
                        }
                    )
                )
                return
            task = TaskSpec(
                session_id="incident",
                objective="Repair negative inventory.",
                target_db_fingerprint=seed_database(database),
            )
            pending = await harness.start(task)
            assert pending["status"] == RunStatus.AWAITING_APPROVAL
            token = ApprovalToken(
                plan_hash=pending["plan_hash"],
                approver="fixture",
                expires_at=datetime.now(UTC) + timedelta(minutes=10),
            )
            await harness.resume("incident", token)
            raise AssertionError("selected crash point was never reached")


if __name__ == "__main__":
    asyncio.run(main(Path(sys.argv[1]), sys.argv[2]))
