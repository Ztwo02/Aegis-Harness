import json
import os
import random
import signal
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
POINTS = (
    "pre_pending",
    "post_pending_pre_exec",
    "post_exec_pre_commit",
    "post_commit_pre_checkpoint",
)
ROUNDS = [(POINTS[i % 4], ("exit", "parent")[(i // 4) % 2]) for i in range(50)]
random.Random(731).shuffle(ROUNDS)


def business(directory):
    with closing(sqlite3.connect(directory / "business.db")) as db:
        return (
            dict(db.execute("SELECT sku, quantity FROM inventory")),
            db.execute("SELECT count(*) FROM audit_logs").fetchone()[0],
            db.execute("SELECT count(*) FROM idempotency_ledger").fetchone()[0],
        )


def journal(directory):
    with closing(sqlite3.connect(directory / "checkpoint.executions.db")) as db:
        return db.execute(
            "SELECT status, attempts, result_json, plan_hash FROM wal_entries"
        ).fetchall()


def run_round(directory, point, method):
    directory.mkdir()
    command = [sys.executable, "-m", "tests.chaos.worker_entry", str(directory)]
    env = {
        k: v for k, v in os.environ.items() if k not in ("AEGIS_CRASH_HOOK", "AEGIS_KILL_METHOD")
    }
    with subprocess.Popen(
        [*command, "start"],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**env, "AEGIS_CRASH_HOOK": point, "AEGIS_KILL_METHOD": method},
    ) as proc:
        try:
            marker = directory / "ready"
            deadline = time.monotonic() + 90
            while not marker.exists() and proc.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            if not marker.exists():
                if proc.poll() is not None:
                    pytest.fail(f"{point}: worker exited before hook: {proc.communicate()}")
                pytest.fail(f"{point}: timed out before hook")
            if method == "parent":
                proc.kill()
            stdout, stderr = proc.communicate(timeout=15)
            assert proc.returncode == (
                137 if method == "exit" else (1 if os.name == "nt" else -signal.SIGKILL)
            ), (stdout, stderr)
            assert marker.read_text(encoding="ascii") == point
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=15)

    committed = point in ("post_exec_pre_commit", "post_commit_pre_checkpoint")
    assert business(directory) == (
        {"SKU-100": 0 if committed else -3, "SKU-200": 12},
        int(committed),
        int(committed),
    )
    rows = journal(directory)
    assert [row[0] for row in rows] == {
        "pre_pending": [],
        "post_pending_pre_exec": ["PENDING"],
        "post_exec_pre_commit": ["PENDING"],
        "post_commit_pre_checkpoint": ["COMMITTED"],
    }[point]
    resumed = subprocess.run(
        [*command, "recover"], cwd=ROOT, env=env, capture_output=True, text=True, timeout=90
    )
    assert resumed.returncode == 0, resumed.stderr
    recovery = json.loads(resumed.stdout)
    assert recovery["status"] == "DONE" and recovery["health"]["healthy"] is True
    assert business(directory) == ({"SKU-100": 0, "SKU-200": 12}, 1, 1)
    [(status, attempts, result, plan_hash)] = journal(directory)
    assert status == "COMMITTED" and attempts == (2 if point == "post_pending_pre_exec" else 1)
    receipt = {"sku": "SKU-100", "before": -3, "after": 0, "rows_affected": 1}
    assert json.loads(result) == recovery["results"][0] == receipt and plan_hash == recovery["hash"]
    with closing(sqlite3.connect(directory / "business.db")) as db:
        [ledger] = db.execute("SELECT result_json FROM idempotency_ledger").fetchone()
        assert json.loads(ledger) == receipt
    calls = (directory / "calls").read_text(encoding="ascii").splitlines()
    assert calls.count("commit") == 1
    assert calls.count("reconcile") == int(
        point in ("post_pending_pre_exec", "post_exec_pre_commit")
    )


@pytest.mark.parametrize("batch", range(10))
def test_fifty_process_recoveries(tmp_path, batch):
    # Every round has its own two processes and files. Only the launch order is shared.
    with ThreadPoolExecutor(max_workers=5) as workers:
        results = [
            workers.submit(run_round, tmp_path / str(i), point, method)
            for i, (point, method) in enumerate(ROUNDS[batch * 5 : (batch + 1) * 5])
        ]
        for result in results:
            result.result()
