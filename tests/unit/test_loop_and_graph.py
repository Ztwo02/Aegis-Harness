import asyncio
import hashlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from aegis_harness.core.events import EventBus
from aegis_harness.core.graph import open_harness
from aegis_harness.core.loop import (
    LoopDetector,
    LoopLimits,
    LoopStopped,
    MicroLoop,
    ModelDelta,
    ToolCall,
)
from aegis_harness.core.types import (
    ApprovalToken,
    ExecutionPlan,
    Phase,
    RevisionRequest,
    RunStatus,
    TaskSpec,
)
from aegis_harness.tools.registry import (
    NoArgs,
    RateLimited,
    ToolContext,
    ToolDenied,
    ToolKind,
    ToolRegistry,
)
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.seed_db import connect, seed_database
from demos.enterprise_ops.tools import build_registry


class ScriptedModel:
    def __init__(self, *turns, delay=0):
        self.turns = iter(turns)
        self.requests = []
        self.delay = delay

    async def stream(self, phase, messages, tools):
        self.requests.append((phase, messages, tools))
        if self.delay:
            await asyncio.sleep(self.delay)
        for delta in next(self.turns):
            yield delta


def call(name="read", call_id="r1", **args):
    return ModelDelta(call=ToolCall(id=call_id, name=name, args=args))


@pytest.fixture
def context():
    return ToolContext("session-1", Phase.INVESTIGATE, "0" * 64)


@pytest.fixture
def registry(tmp_path):
    tools = ToolRegistry(tmp_path / "artifacts.db")

    async def read(args, context):
        return "reading"

    tools.register("read", "Read a value", ToolKind.READ_ONLY, NoArgs, read)
    return tools


async def test_loop_appends_stream_and_tool_messages(registry, context):
    model = ScriptedModel([call()], [ModelDelta(text="all "), ModelDelta(text="done")])
    bus = EventBus()
    with bus.subscribe(context.session_id) as events, bus.subscribe("another") as other:
        result = await MicroLoop(model, registry, bus, LoopLimits()).run(context, "investigate")
    first, second = (request[1] for request in model.requests)
    assert second[: len(first)] == first
    assert second[-2]["tool_calls"][0]["id"] == second[-1]["tool_call_id"] == "r1"
    assert json.loads(second[-1]["content"]) == {
        "type": "untrusted_data",
        "source": "read",
        "data": "reading",
    }
    assert result.text == "all done"
    assert [events.get_nowait().name for _ in range(events.qsize())] == [
        "turn.start",
        "turn.end",
        "tool.start",
        "tool.end",
        "turn.start",
        "model.delta",
        "model.delta",
        "turn.end",
    ]
    assert other.empty()


@pytest.mark.parametrize(
    ("limits", "turn", "delay", "reason"),
    [
        (LoopLimits(max_turns=1), [call()], 0, "turn budget"),
        (LoopLimits(max_tool_calls=1), [call(), call(call_id="r2")], 0, "tool call budget"),
        (LoopLimits(max_tokens=1), [call()], 0, "token budget"),
        (LoopLimits(max_tokens=4000), [ModelDelta(text="库存低 " * 5000)], 0, "token budget"),
        (LoopLimits(timeout_seconds=0.03), [call()], 2, "deadline"),
    ],
)
async def test_hard_fuses_stop_the_loop(registry, context, limits, turn, delay, reason):
    model = ScriptedModel(turn, delay=delay)
    with pytest.raises(LoopStopped, match=reason):
        await MicroLoop(model, registry, EventBus(), limits).run(context, "inspect")


def test_loop_detector_sees_cycles_across_request_ids_and_argument_order():
    detector = LoopDetector(threshold=3)
    for i in range(5):
        detector.observe(ToolCall(id=str(i), name=("a", "b")[i % 2], args={"x": 1, "y": 2}))
    with pytest.raises(LoopStopped, match="repeated tool cycle"):
        detector.observe(ToolCall(id="new", name="b", args={"y": 2, "x": 1}))


async def test_registry_enforces_schema_rate_timeout_and_mask(registry, context):
    async def limited(args, context):
        return True

    async def slow(args, context):
        await asyncio.sleep(2)

    registry.register(
        "limited", "Once a minute", ToolKind.READ_ONLY, NoArgs, limited, calls_per_minute=1
    )
    registry.register("slow", "Slow read", ToolKind.READ_ONLY, NoArgs, slow, timeout_seconds=0.02)
    with pytest.raises(ValidationError):
        await registry.call("limited", {"unexpected": True}, context)
    assert await registry.call("limited", {}, context) is True
    with pytest.raises(RateLimited):
        await registry.call("limited", {}, context)
    with pytest.raises(TimeoutError):
        await registry.call("slow", {}, context)
    with pytest.raises(ToolDenied):
        await registry.call("submit_plan", {}, context)


async def test_large_tool_output_is_offloaded_before_model_history(registry, context):
    text = "库存" * 750
    assert await registry.artifacts.ingest(context.session_id, text) == text

    async def large(args, context):
        return text + "尾"

    registry.register("large", "Read full report", ToolKind.READ_ONLY, NoArgs, large)
    model = ScriptedModel([call("large")], [ModelDelta(text="done")])
    await MicroLoop(model, registry, EventBus(), LoopLimits()).run(context, "inspect")
    visible = json.loads(model.requests[1][1][-1]["content"])["data"]
    assert visible["length"] == 1501 and visible["preview"] == text[:200]
    page = {"artifact_ref_id": visible["artifact_ref_id"], "offset": 1499}
    assert await registry.call("read_artifact", page, context) == {
        "text": "存尾",
        "next_offset": None,
    }
    other = ToolContext("session-2", context.phase, context.target_db_fingerprint)
    with pytest.raises(ValueError, match="unknown artifact"):
        await registry.call("read_artifact", page, other)


@pytest.fixture
def incident(tmp_path):
    database = tmp_path / "enterprise.db"
    task = TaskSpec(
        session_id="incident-1",
        objective="Repair negative inventory.",
        target_db_fingerprint=seed_database(database),
    )
    return database, tmp_path / "checkpoints.db", task


def business_state(database):
    with connect(database) as db:
        return (
            dict(db.execute("SELECT sku, quantity FROM inventory")),
            db.execute("SELECT count(*) FROM audit_logs").fetchone()[0],
            db.execute("SELECT count(*) FROM idempotency_ledger").fetchone()[0],
        )


def approval(plan_hash, *, seconds=300):
    return ApprovalToken(
        plan_hash=plan_hash,
        approver="operator",
        expires_at=datetime.now(UTC) + timedelta(seconds=seconds),
    )


async def test_full_graph_persists_approval_then_commits_and_verifies(incident):
    database, checkpoint, task = incident
    bus = EventBus()
    with bus.subscribe(task.session_id) as events:
        async with open_harness(
            checkpoint, InventoryMock(), build_registry(database), events=bus
        ) as first:
            waiting = await first.start(task)
            assert waiting["status"] == RunStatus.AWAITING_APPROVAL
            assert business_state(database) == ({"SKU-100": -3, "SKU-200": 12}, 0, 0)
            encoded = json.dumps(
                waiting["plan"], sort_keys=True, separators=(",", ":"), ensure_ascii=False
            )
            assert waiting["plan_hash"] == hashlib.sha256(encoded.encode()).hexdigest()
            assert waiting["summaries"] == [
                {"sku": "SKU-100", "before": -3, "after": 0, "rows_affected": 1}
            ]
            with pytest.raises(ValueError, match="already exists"):
                await first.start(task)

        # Reopen both the runtime and the on-disk LangGraph checkpointer.
        registry = build_registry(database)
        async with open_harness(checkpoint, InventoryMock(), registry, events=bus) as second:
            assert await second.state(task.session_id) == waiting
            done = await second.resume(task.session_id, approval(waiting["plan_hash"]))
            assert done["status"] == RunStatus.DONE
            assert done["results"] == waiting["summaries"]
            assert done["health"] == {
                "healthy": True,
                "negative_inventory": 0,
                "foreign_key_violation": False,
            }
            with pytest.raises(ValueError, match="not waiting"):
                await second.resume(task.session_id, approval(waiting["plan_hash"]))
    seen = [events.get_nowait() for _ in range(events.qsize())]
    assert [e.phase for e in seen if e.name == "phase.enter"] == list(Phase)
    assert [e.name for e in seen if e.name.startswith("wal.")] == ["wal.pending", "wal.committed"]

    # A repeated business dispatch with the same key returns the original receipt.
    with connect(database) as db:
        (key,) = db.execute("SELECT idempotency_key FROM idempotency_ledger").fetchone()
    step = ExecutionPlan.model_validate(waiting["plan"]).steps[0]
    context = ToolContext(task.session_id, Phase.COMMIT_EXECUTION, task.target_db_fingerprint)
    assert await registry.execute_step(step, context, key) == done["results"][0]
    assert seed_database(database) == task.target_db_fingerprint
    assert business_state(database) == ({"SKU-100": 0, "SKU-200": 12}, 1, 1)


async def test_revision_goes_back_through_investigation_and_dry_run(incident):
    database, checkpoint, task = incident
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as harness:
        await harness.start(task)
        revised = await harness.resume(
            task.session_id, RevisionRequest(feedback="Recheck the SKU.")
        )
        assert revised["status"] == RunStatus.AWAITING_APPROVAL
        assert json.loads(revised["findings"])["revision_feedback"] == "Recheck the SKU."
        assert revised["approval"] is None
    assert business_state(database) == ({"SKU-100": -3, "SKU-200": 12}, 0, 0)


@pytest.mark.parametrize("invalid", ["hash", "expired", "other_session"])
async def test_invalid_approval_is_audited_before_any_write(incident, invalid):
    database, checkpoint, task = incident
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as harness:
        waiting = await harness.start(task)
        token = approval(waiting["plan_hash"])
        if invalid == "hash":
            token = approval("f" * 64)
        elif invalid == "expired":
            token = approval(waiting["plan_hash"], seconds=-1)
        else:
            other = await harness.start(task.model_copy(update={"session_id": "other-incident"}))
            token = approval(other["plan_hash"])
        rejected = await harness.resume(task.session_id, token)
        assert rejected["status"] == RunStatus.HARD_REJECT
        assert rejected["audit"][-1]["phase"] == Phase.AWAIT_APPROVAL
    assert business_state(database) == ({"SKU-100": -3, "SKU-200": 12}, 0, 0)


async def test_phase_masks_and_readonly_sql_enforced_at_dispatch(incident):
    database, checkpoint, task = incident
    registry = build_registry(database)
    assert {phase: {tool["name"] for tool in registry.schemas(phase)} for phase in Phase} == {
        Phase.INVESTIGATE: {"read_artifact", "inspect_schema", "run_readonly_sql"},
        Phase.PROPOSE_DRY_RUN: {"dry_run_sql_fix", "submit_plan"},
        Phase.AWAIT_APPROVAL: set(),
        Phase.COMMIT_EXECUTION: set(),
        Phase.VERIFY: {"run_health_check"},
    }
    context = ToolContext(task.session_id, Phase.INVESTIGATE, task.target_db_fingerprint)
    with pytest.raises(sqlite3.DatabaseError):
        await registry.call("run_readonly_sql", {"sql": "UPDATE inventory SET quantity=0"}, context)
    model = ScriptedModel([call("apply_inventory_fix", sku="SKU-100", expected_quantity=-3)])
    async with open_harness(checkpoint, model, registry) as harness:
        rejected = await harness.start(task)
        assert rejected["status"] == RunStatus.HARD_REJECT
    assert business_state(database) == ({"SKU-100": -3, "SKU-200": 12}, 0, 0)


async def test_commit_rechecks_actual_target_database(incident, tmp_path):
    database, checkpoint, task = incident
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as first:
        waiting = await first.start(task)
    replacement = tmp_path / "replacement.db"
    seed_database(replacement)
    async with open_harness(checkpoint, InventoryMock(), build_registry(replacement)) as second:
        rejected = await second.resume(task.session_id, approval(waiting["plan_hash"]))
        assert rejected["status"] == RunStatus.HARD_REJECT
        assert rejected["audit"][-1]["phase"] == Phase.COMMIT_EXECUTION
    assert (
        business_state(database)
        == business_state(replacement)
        == ({"SKU-100": -3, "SKU-200": 12}, 0, 0)
    )


@pytest.mark.parametrize(("sku", "counts"), [("SKU-100", (0, 0)), ("SKU-200", (1, 1))])
async def test_stale_row_and_failed_health_check_require_reconciliation(incident, sku, counts):
    database, checkpoint, task = incident
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as harness:
        waiting = await harness.start(task)
        with connect(database, mode="rw") as db, db:
            db.execute("UPDATE inventory SET quantity=-7 WHERE sku=?", (sku,))
        stopped = await harness.resume(task.session_id, approval(waiting["plan_hash"]))
    assert stopped["status"] == RunStatus.NEEDS_RECONCILIATION
    inventory, audit, ledger = business_state(database)
    assert inventory[sku] == -7 and (audit, ledger) == counts
    if sku == "SKU-200":
        assert stopped["health"]["healthy"] is False


async def test_multiple_steps_follow_dry_run_order(incident):
    database, checkpoint, task = incident
    with connect(database, mode="rw") as db:
        db.execute("UPDATE inventory SET quantity=-8 WHERE sku='SKU-200'")
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as harness:
        waiting = await harness.start(task)
        assert [s["step_index"] for s in waiting["plan"]["steps"]] == [0, 1]
        assert business_state(database) == ({"SKU-100": -3, "SKU-200": -8}, 0, 0)
        done = await harness.resume(task.session_id, approval(waiting["plan_hash"]))
    assert done["status"] == RunStatus.DONE
    assert [r["sku"] for r in done["results"]] == ["SKU-100", "SKU-200"]
    assert business_state(database) == ({"SKU-100": 0, "SKU-200": 0}, 2, 2)


@pytest.mark.parametrize("skip", [Phase.PROPOSE_DRY_RUN, Phase.VERIFY])
async def test_model_claims_require_real_tool_evidence(incident, skip):
    database, checkpoint, task = incident

    class MissingEvidence(InventoryMock):
        async def stream(self, phase, messages, tools):
            if phase == skip:
                yield (
                    call("submit_plan")
                    if phase == Phase.PROPOSE_DRY_RUN
                    else ModelDelta(text="healthy")
                )
                return
            async for delta in super().stream(phase, messages, tools):
                yield delta

    async with open_harness(checkpoint, MissingEvidence(), build_registry(database)) as harness:
        state = await harness.start(task)
        if skip == Phase.PROPOSE_DRY_RUN:
            assert state["status"] == RunStatus.FAILED
            assert business_state(database)[1:] == (0, 0)
        else:
            state = await harness.resume(task.session_id, approval(state["plan_hash"]))
            assert state["status"] == RunStatus.NEEDS_RECONCILIATION
            assert "run_health_check" in state["reason"]


async def test_cancelled_caller_keeps_checkpoint_open_through_verification(incident):
    database, checkpoint, task = incident
    verifying, release = asyncio.Event(), asyncio.Event()

    class PausedVerify(InventoryMock):
        async def stream(self, phase, messages, tools):
            if phase == Phase.VERIFY:
                verifying.set()
                await release.wait()
            async for delta in super().stream(phase, messages, tools):
                yield delta

    async with open_harness(checkpoint, PausedVerify(), build_registry(database)) as harness:
        waiting = await harness.start(task)
        request = asyncio.create_task(
            harness.resume(task.session_id, approval(waiting["plan_hash"]))
        )
        await asyncio.wait_for(verifying.wait(), timeout=5)
        request.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await request
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as reopened:
        assert (await reopened.state(task.session_id))["status"] == RunStatus.DONE
    assert business_state(database) == ({"SKU-100": 0, "SKU-200": 12}, 1, 1)
