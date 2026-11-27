import copy
import json
from datetime import UTC, datetime, timedelta

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage
from pydantic import ValidationError

from aegis_harness.context.artifacts import ArtifactStore, ReadArtifact
from aegis_harness.context.budget import ContextBudget, message_tokens, tokens
from aegis_harness.context.compactor import (
    DeterministicExtractor,
    LLMSchemaCompactor,
    Summary,
    compact,
    prefix,
    transform_context,
)
from aegis_harness.context.memory import Fact, MemorySnapshot, MemoryStore
from aegis_harness.core.events import EventBus
from aegis_harness.core.graph import open_harness
from aegis_harness.core.loop import LoopLimits, MicroLoop, ModelDelta, ToolCall
from aegis_harness.core.types import (
    ApprovalToken,
    Contract,
    Phase,
    RunStatus,
    TaskSpec,
)
from aegis_harness.tools.registry import ToolContext, ToolKind, ToolRegistry
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.seed_db import seed_database
from demos.enterprise_ops.tools import build_registry


def assert_byte_extension(old, new):
    assert len(new) > len(old)

    # Preserve actual wire dictionary ordering, including after checkpoint deserialization.
    def wire(messages):
        return json.dumps(messages, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    assert wire(new).startswith(wire(old)[:-1] + b",")


def test_budget_uses_offline_bpe_and_accounts_for_static_and_output():
    assert tokens("hello world") == 2 and tokens("库存修复") == 4
    budget = ContextBudget(window=2048, reserved_output=256)
    static = prefix(MemorySnapshot(facts=(Fact(key="语言", value="中文"),)))
    cost = budget.static_cost(static, [{"name": "read"}])
    assert cost > message_tokens(static)
    assert budget.usable_input(cost) == 2048 - 256 - cost
    with pytest.raises(ValueError):
        budget.usable_input(2048)


def test_bounded_facts_are_isolated_and_snapshots_immutable(tmp_path):
    store = MemoryStore(tmp_path / "memory.db", max_facts=2)
    for key in ("a", "b"):
        store.remember("one", Fact(key=key, value=key))
    frozen = store.snapshot("one")
    store.remember("one", Fact(key="a", value="updated"))
    store.remember("one", Fact(key="c", value="新"))
    store.remember("other", Fact(key="z", value="private"))
    assert frozen.facts == (Fact(key="a", value="a"), Fact(key="b", value="b"))
    assert MemoryStore(store.path, max_facts=2).snapshot("one").facts == (
        Fact(key="a", value="updated"),
        Fact(key="c", value="新"),
    )
    with pytest.raises(ValidationError):
        frozen.facts[0].value = "mutated"


async def test_exact_hysteresis_watermarks_and_no_mutation():
    static = prefix(MemorySnapshot())
    cost = ContextBudget.static_cost(static, [])
    budget = ContextBudget(window=cost + 100 + 1000, reserved_output=100)
    history = [
        {"role": "user", "name": "investigate", "content": "库存"},
        {"role": "assistant", "content": "x"},
    ]
    history[-1]["content"] += " x" * (849 - message_tokens(history))
    assert message_tokens(history) == 849
    extractor = DeterministicExtractor()
    kept, _, _, compressed = await transform_context(history, static, [], budget, extractor)
    assert kept == history and not compressed
    history[-1] = {**history[-1], "content": history[-1]["content"] + " x"}
    saved = copy.deepcopy(history)
    result, before, final, compressed = await transform_context(
        history, static, [], budget, extractor
    )
    assert before == 850 and compressed and final - cost == message_tokens(result) <= 500
    assert history == saved and static == prefix(MemorySnapshot())
    again, _, _, repeated = await transform_context(result, static, [], budget, extractor)
    assert not repeated and again == result


async def test_prefix_across_every_graph_turn_revision_and_reopen(tmp_path):
    database, checkpoint = tmp_path / "db.db", tmp_path / "cp.db"
    target = seed_database(database)
    task = TaskSpec(session_id="one", objective="排查库存", target_db_fingerprint=target)
    seen = []

    class Recording(InventoryMock):
        async def stream(self, phase, messages, tools):
            seen.append(copy.deepcopy(messages))
            async for delta in super().stream(phase, messages, tools):
                yield delta

    from aegis_harness.core.types import RevisionRequest

    async with open_harness(checkpoint, Recording(), build_registry(database)) as first:
        first.memory.remember(target, Fact(key="region", value="上海"))
        waiting = await first.start(task)
        first.memory.remember(target, Fact(key="region", value="北京"))
        waiting = await first.resume(task.session_id, RevisionRequest(feedback="请复查"))
    async with open_harness(checkpoint, Recording(), build_registry(database)) as second:
        done = await second.resume(
            task.session_id,
            ApprovalToken(
                plan_hash=waiting["plan_hash"],
                approver="人工",
                expires_at=datetime.now(UTC) + timedelta(minutes=2),
            ),
        )
        assert done["status"] == RunStatus.DONE
        assert "北京" in second.memory.snapshot(target).render()
    assert len(seen) == 11
    for request in seen:
        assert "上海" in request[1]["content"] and "北京" not in request[1]["content"]
    for old, new in zip(seen, seen[1:], strict=False):
        assert_byte_extension(old, new)


async def test_every_non_compaction_turn_is_a_byte_prefix_after_batch_rewrite(tmp_path):
    registry = ToolRegistry(tmp_path / "art.db")

    class Args(Contract):
        n: int

    async def read(args, context):
        return "库存 count " * 135 + str(args.n)

    registry.register("read", "stock", ToolKind.READ_ONLY, Args, read)
    seen = []

    class Model:
        async def stream(self, phase, messages, tools):
            seen.append(copy.deepcopy(messages))
            n = len(seen)
            if n < 9:
                yield ModelDelta(call=ToolCall(id=str(n), name="read", args={"n": n}))
            else:
                yield ModelDelta(text="done")

    events = EventBus()
    budget = ContextBudget(window=2200, reserved_output=128)
    loop = MicroLoop(
        Model(), registry, events, LoopLimits(max_turns=10, max_tokens=64_000), budget=budget
    )
    with events.subscribe() as queue:
        await loop.run(ToolContext("s", Phase.INVESTIGATE, "0" * 64), "排查")
    rewrites, turns = set(), 0
    while not queue.empty():
        event = queue.get_nowait()
        if event.name == "context.compacted":
            rewrites.add(turns)
            assert event.data["before"] * 100 >= event.data["usable"] * 85
            assert event.data["after"] * 2 <= event.data["usable"]
        elif event.name == "turn.start":
            turns += 1
    assert 0 < len(rewrites) < turns - 1
    for i in range(1, turns):
        assert seen[i][:2] == seen[0][:2]
        if i not in rewrites:
            assert_byte_extension(seen[i - 1], seen[i])
        pending = set()
        for msg in seen[i]:
            if msg["role"] == "tool":
                pending.remove(msg["tool_call_id"])
            else:
                assert not pending
                pending.update(call["id"] for call in msg.get("tool_calls", []))
        assert not pending


async def test_fixed_schema_model_compaction_with_real_structured_output_parser():
    class Fixture(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            assert tools == [Summary]
            return self.bind(tools=tools)

    args = {"facts": ["库存已核对"], "decisions": [], "open_questions": [], "artifact_refs": []}
    outputs = [
        AIMessage(content="", tool_calls=[{"name": "Summary", "args": result, "id": "s"}])
        for result in (args, {**args, "unexpected": "no"})
    ]
    compactor = LLMSchemaCompactor(Fixture(messages=iter(outputs)))
    history = [{"role": "user", "content": "check"}, {"role": "assistant", "content": " x" * 600}]
    result = await compact(history, 160, compactor)
    assert json.loads(result[0]["content"]) == args and message_tokens(result) <= 160
    with pytest.raises(ValidationError):
        await compactor.summarize(history)


async def test_artifact_pages_survive_reopen_and_nul_characters(tmp_path):
    path = tmp_path / "a.db"
    body = "库存" * 700 + "\0" + "明细" * 100
    ref = await ArtifactStore(path).ingest("s", body)
    again = ArtifactStore(path)
    assert (await again.ingest("s", body)) == ref
    offset, parts = 0, []
    while offset is not None:
        page = again.read(
            "s", ReadArtifact(artifact_ref_id=ref["artifact_ref_id"], offset=offset, limit=199)
        )
        parts.append(page["text"])
        offset = page["next_offset"]
    assert "".join(parts) == body
