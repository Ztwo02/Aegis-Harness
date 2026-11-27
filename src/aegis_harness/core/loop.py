"""The model can observe and propose. Each tool call passes through the registry."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from time import monotonic
from typing import Any, Literal, Protocol

from pydantic import Field, JsonValue

from aegis_harness.reliability.injection_guard import envelope, inspect_external
from aegis_harness.tools.registry import ToolContext, ToolRegistry

from .events import EventBus
from .types import Contract, NonEmpty, Phase, canonical_json


class ToolCall(Contract):
    id: NonEmpty
    name: NonEmpty
    args: dict[str, JsonValue]


class ModelDelta(Contract):
    text: str = ""
    call: ToolCall | None = None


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


def transform_context(
    history: Sequence[Message], schemas: Sequence[dict[str, Any]], remaining: int
) -> tuple[list[dict[str, Any]], int]:
    messages = convert_to_llm(history)
    # UTF-8 byte length is a conservative local bound for byte-based tokenizers.
    cost = len(canonical_json([messages, schemas]).encode("utf-8"))
    if cost > remaining:
        raise LoopStopped("token budget exhausted")
    return messages, remaining - cost


@dataclass(frozen=True)
class Observation:
    call: ToolCall
    result: JsonValue
    visible: JsonValue


@dataclass(frozen=True)
class LoopResult:
    text: str
    observations: list[Observation]


class MicroLoop:
    def __init__(
        self, model: StreamingModel, registry: ToolRegistry, events: EventBus, limits: LoopLimits
    ) -> None:
        self.model = model
        self.registry = registry
        self.events = events
        self.limits = limits

    async def run(
        self, context: ToolContext, prompt: str, *, terminal_tool: str | None = None
    ) -> LoopResult:
        try:
            async with asyncio.timeout(self.limits.timeout_seconds):
                return await self._run(context, prompt, terminal_tool)
        except (LoopStopped, TimeoutError) as exc:
            reason = str(exc) or "deadline exceeded"
            await self.events.emit(context.session_id, context.phase, "loop.stopped", reason=reason)
            raise LoopStopped(reason) from exc

    async def _run(
        self, context: ToolContext, prompt: str, terminal_tool: str | None
    ) -> LoopResult:
        session, phase = context.session_id, context.phase
        history = [
            Message("system", f"Phase {phase.value}. Use only the supplied tools."),
            Message("user", prompt),
        ]
        schemas = self.registry.schemas(phase)
        observations: list[Observation] = []
        detector = LoopDetector(self.limits.repeat_threshold)
        remaining = self.limits.max_tokens
        deadline = monotonic() + self.limits.timeout_seconds
        for turn in range(1, self.limits.max_turns + 1):
            messages, remaining = transform_context(history, schemas, remaining)
            await self.events.emit(session, phase, "turn.start", turn=turn)
            parts: list[str] = []
            calls: list[ToolCall] = []
            async for delta in self.model.stream(phase, messages, schemas):
                if monotonic() >= deadline:
                    raise LoopStopped("deadline exceeded")
                remaining -= len(delta.text.encode("utf-8"))
                if delta.call is not None:
                    remaining -= len(canonical_json(delta.call.model_dump()).encode("utf-8"))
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
                return LoopResult(reply, observations)
            if len({call.id for call in calls}) != len(calls):
                raise LoopStopped("duplicate tool call ID in turn")
            if any(call.name == terminal_tool for call in calls[:-1]):
                raise LoopStopped("terminal tool must be last")
            history.append(Message("assistant", reply, tuple(calls)))
            for call in calls:
                detector.observe(call)
                await self.events.emit(session, phase, "tool.start", tool=call.name)
                result = await self.registry.call(call.name, call.args, context)
                inspect_external(call.name, result)
                visible = envelope(call.name, await self.registry.artifacts.ingest(session, result))
                observations.append(Observation(call, result, visible))
                history.append(Message("tool", canonical_json(visible), call_id=call.id))
                await self.events.emit(session, phase, "tool.end", tool=call.name)
                if call.name == terminal_tool:
                    return LoopResult(reply, observations)
        raise LoopStopped("turn budget exhausted")
