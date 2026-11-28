"""The model can observe and propose. Each tool call passes through the registry."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from copy import deepcopy
from dataclasses import dataclass
from time import monotonic
from typing import Any, Literal, Protocol

from pydantic import Field, JsonValue

from aegis_harness.context.budget import ContextBudget, WireMessage, message_tokens, tokens
from aegis_harness.context.compactor import (
    DeterministicExtractor,
    Summarizer,
    prefix,
    transform_context,
)
from aegis_harness.context.memory import MemorySnapshot
from aegis_harness.reliability.injection_guard import envelope, inspect_external
from aegis_harness.tools.registry import ToolContext, ToolRegistry

from .events import EventBus
from .types import Contract, NonEmpty, Phase, TokenUsage, canonical_json


class ToolCall(Contract):
    id: NonEmpty
    name: NonEmpty
    args: dict[str, JsonValue]


class StreamNotice(Contract):
    name: NonEmpty
    data: dict[str, JsonValue] = Field(default_factory=dict)


class ModelDelta(Contract):
    text: str = ""
    call: ToolCall | None = None
    usage: TokenUsage | None = None
    notice: StreamNotice | None = None
    reset: bool = False


class StreamingModel(Protocol):
    def stream(
        self, phase: Phase, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]]
    ) -> AsyncIterator[ModelDelta]: ...


class LoopLimits(Contract):
    max_turns: int = Field(default=8, gt=0)
    max_tool_calls: int = Field(default=12, gt=0)
    max_tokens: int = Field(default=32_768, gt=0)
    timeout_seconds: float = Field(default=30, gt=0)
    repeat_threshold: int = Field(default=3, ge=2)


class LoopStopped(RuntimeError):
    """The micro loop hit a fuse before producing a usable answer."""


class LoopDetector:
    def __init__(self, threshold: int) -> None:
        self.threshold = threshold
        self.history: list[str] = []

    def observe(self, call: ToolCall) -> None:
        self.history.append(canonical_json([call.name, call.args]))
        for width in range(1, len(self.history) // self.threshold + 1):
            cycle = self.history[-width:]
            if self.history[-width * self.threshold :] == cycle * self.threshold:
                raise LoopStopped("repeated tool cycle")


@dataclass(frozen=True)
class Message:
    role: Literal["system", "user", "assistant", "tool"]
    content: str
    calls: tuple[ToolCall, ...] = ()
    call_id: str | None = None


def convert_to_llm(history: Sequence[Message]) -> list[dict[str, Any]]:
    messages = []
    for message in history:
        wire: dict[str, Any] = {"role": message.role, "content": message.content}
        if message.calls:
            wire["tool_calls"] = [
                {
                    "id": call.id,
                    "type": "function",
                    "function": {"name": call.name, "arguments": canonical_json(call.args)},
                }
                for call in message.calls
            ]
        if message.call_id is not None:
            wire["tool_call_id"] = message.call_id
        messages.append(wire)
    return messages


@dataclass(frozen=True)
class Observation:
    call: ToolCall
    result: JsonValue
    visible: JsonValue


@dataclass(frozen=True)
class LoopResult:
    text: str
    observations: list[Observation]
    history: list[WireMessage]


class MicroLoop:
    def __init__(
        self,
        model: StreamingModel,
        registry: ToolRegistry,
        events: EventBus,
        limits: LoopLimits,
        *,
        budget: ContextBudget | None = None,
        summarizer: Summarizer | None = None,
    ) -> None:
        self.model = model
        self.registry = registry
        self.events = events
        self.limits = limits
        self.budget = budget or ContextBudget()
        self.summarizer = summarizer or DeterministicExtractor()

    async def run(
        self,
        context: ToolContext,
        prompt: str,
        *,
        terminal_tool: str | None = None,
        snapshot: MemorySnapshot | None = None,
        previous: Sequence[WireMessage] = (),
    ) -> LoopResult:
        try:
            async with asyncio.timeout(self.limits.timeout_seconds):
                return await self._run(
                    context, prompt, terminal_tool, snapshot or MemorySnapshot(), previous
                )
        except (LoopStopped, TimeoutError) as exc:
            reason = str(exc) or "deadline exceeded"
            await self.events.emit(context.session_id, context.phase, "loop.stopped", reason=reason)
            raise LoopStopped(reason) from exc

    async def _run(
        self,
        context: ToolContext,
        prompt: str,
        terminal_tool: str | None,
        snapshot: MemorySnapshot,
        previous: Sequence[WireMessage],
    ) -> LoopResult:
        session, phase = context.session_id, context.phase
        static = prefix(snapshot)
        history = [*previous, {"role": "user", "name": phase.value.lower(), "content": prompt}]
        schemas = self.registry.schemas(phase)
        observations: list[Observation] = []
        detector = LoopDetector(self.limits.repeat_threshold)
        remaining = self.limits.max_tokens
        deadline = monotonic() + self.limits.timeout_seconds
        for turn in range(1, self.limits.max_turns + 1):
            history, before, cost, compressed = await transform_context(
                history, static, schemas, self.budget, self.summarizer
            )
            if compressed:
                await self.events.emit(
                    session,
                    phase,
                    "context.compacted",
                    before=before,
                    after=message_tokens(history),
                    usable=self.budget.usable_input(self.budget.static_cost(static, schemas)),
                )
            remaining -= cost
            if remaining < 0:
                raise LoopStopped("token budget exhausted")
            messages = deepcopy([*static, *history])
            await self.events.emit(session, phase, "turn.start", turn=turn)
            parts: list[str] = []
            calls: list[ToolCall] = []
            async for delta in self.model.stream(phase, messages, deepcopy(schemas)):
                if monotonic() >= deadline:
                    raise LoopStopped("deadline exceeded")
                if delta.reset:
                    parts.clear()
                    calls.clear()
                if delta.notice is not None:
                    await self.events.emit(session, phase, delta.notice.name, **delta.notice.data)
                if delta.usage is not None:
                    await self.events.emit(
                        session,
                        phase,
                        "llm.usage",
                        **delta.usage.model_dump(mode="json"),
                        cache_hit_rate=round(delta.usage.cache_hit_rate, 4),
                    )
                remaining -= tokens(delta.text)
                if delta.call is not None:
                    remaining -= tokens(canonical_json(delta.call.model_dump()))
                    calls.append(delta.call)
                    if len(observations) + len(calls) > self.limits.max_tool_calls:
                        raise LoopStopped("tool call budget exhausted")
                if remaining < 0:
                    raise LoopStopped("token budget exhausted")
                if delta.text:
                    parts.append(delta.text)
                    await self.events.emit(session, phase, "model.delta", text=delta.text)
            reply = "".join(parts)
            await self.events.emit(session, phase, "turn.end", turn=turn, tool_calls=len(calls))
            if not calls:
                if not reply.strip():
                    raise LoopStopped("empty model response")
                history.append({"role": "assistant", "content": reply})
                return LoopResult(reply, observations, history)
            if len({call.id for call in calls}) != len(calls):
                raise LoopStopped("duplicate tool call ID in turn")
            if any(call.name == terminal_tool for call in calls[:-1]):
                raise LoopStopped("terminal tool must be last")
            history.extend(convert_to_llm([Message("assistant", reply, tuple(calls))]))
            for call in calls:
                detector.observe(call)
                await self.events.emit(session, phase, "tool.start", tool=call.name, call_id=call.id)
                tool_started = monotonic()
                try:
                    result = await self.registry.call(call.name, call.args, context)
                except TimeoutError as exc:
                    raise LoopStopped(f"tool timeout: {call.name}") from exc
                inspect_external(call.name, result)
                ingested = await self.registry.artifacts.ingest(session, result)
                offloaded = (
                    ingested is not result
                    and isinstance(ingested, dict)
                    and "artifact_ref_id" in ingested
                )
                visible = envelope(call.name, ingested)
                observations.append(Observation(call, result, visible))
                history.extend(
                    convert_to_llm([Message("tool", canonical_json(visible), call_id=call.id)])
                )
                await self.events.emit(
                    session,
                    phase,
                    "tool.end",
                    tool=call.name,
                    call_id=call.id,
                    duration_ms=round((monotonic() - tool_started) * 1000.0, 2),
                    offloaded=offloaded,
                )
                if call.name == terminal_tool:
                    return LoopResult(reply, observations, history)
        raise LoopStopped("turn budget exhausted")
