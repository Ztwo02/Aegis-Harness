import asyncio
import json

import pytest
from pydantic import ValidationError

from aegis_harness.core.events import EventBus
from aegis_harness.core.loop import (
    LoopDetector,
    LoopLimits,
    LoopStopped,
    MicroLoop,
    ModelDelta,
    ToolCall,
)
from aegis_harness.core.types import Phase
from aegis_harness.tools.registry import (
    NoArgs,
    RateLimited,
    ToolContext,
    ToolDenied,
    ToolKind,
    ToolRegistry,
)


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
    assert json.loads(second[-1]["content"]) == "reading"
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
        (LoopLimits(max_tokens=4000), [ModelDelta(text="x" * 5000)], 0, "token budget"),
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
    visible = json.loads(model.requests[1][1][-1]["content"])
    assert visible["length"] == 1501 and visible["preview"] == text[:200]
    page = {"artifact_ref_id": visible["artifact_ref_id"], "offset": 1499}
    assert await registry.call("read_artifact", page, context) == {
        "text": "存尾",
        "next_offset": None,
    }
    other = ToolContext("session-2", context.phase, context.target_db_fingerprint)
    with pytest.raises(ValueError, match="unknown artifact"):
        await registry.call("read_artifact", page, other)
