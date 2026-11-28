"""Use the same phase mask for model discovery and actual dispatch."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from time import monotonic
from typing import Any, Generic, TypeVar

from pydantic import JsonValue

from aegis_harness.context.artifacts import ArtifactStore, ReadArtifact
from aegis_harness.core.types import Contract, Phase, PlanStep
from aegis_harness.core.types import ToolDenied as ToolDenied
from aegis_harness.reliability.wal import Reconciliation


class ToolKind(StrEnum):
    READ_ONLY = "READ_ONLY"
    DRY_RUN = "DRY_RUN"
    PLAN_SUBMIT = "PLAN_SUBMIT"
    WRITE = "WRITE"


MASK = {
    Phase.INVESTIGATE: {ToolKind.READ_ONLY},
    Phase.PROPOSE_DRY_RUN: {ToolKind.DRY_RUN, ToolKind.PLAN_SUBMIT},
    Phase.AWAIT_APPROVAL: set(),
    Phase.COMMIT_EXECUTION: {ToolKind.WRITE},
    Phase.VERIFY: {ToolKind.READ_ONLY},
}


class RateLimited(RuntimeError):
    """The tool exhausted its rolling one-minute allowance."""


@dataclass(frozen=True)
class ToolContext:
    session_id: str
    phase: Phase
    target_db_fingerprint: str
    idempotency_key: str | None = None
    expected_max_rows: int | None = None


class NoArgs(Contract):
    pass


async def _submit_plan(args: NoArgs, context: ToolContext) -> JsonValue:
    return {"submitted": True}


Args = TypeVar("Args", bound=Contract)


@dataclass(frozen=True)
class Tool(Generic[Args]):
    name: str
    description: str
    kind: ToolKind
    args_model: type[Args]
    handler: Callable[[Args, ToolContext], Awaitable[JsonValue]]
    phases: frozenset[Phase]
    timeout_seconds: float
    calls_per_minute: int
    reconcile: Callable[[Args, ToolContext], Awaitable[Reconciliation]] | None


class ToolRegistry:
    def __init__(self, artifact_db: Path) -> None:
        self.artifacts = ArtifactStore(artifact_db)
        self._tools: dict[str, Tool[Any]] = {}
        self._recent: dict[str, deque[float]] = {}
        self.register(
            "submit_plan",
            "Submit this proposal's successful dry runs in order.",
            ToolKind.PLAN_SUBMIT,
            NoArgs,
            _submit_plan,
        )
        self.register(
            "read_artifact",
            "Read a page of stored tool output from this session.",
            ToolKind.READ_ONLY,
            ReadArtifact,
            self._read_artifact,
            phases=frozenset({Phase.INVESTIGATE}),
        )

    async def _read_artifact(self, args: ReadArtifact, context: ToolContext) -> JsonValue:
        return await asyncio.to_thread(self.artifacts.read, context.session_id, args)

    def register(
        self,
        name: str,
        description: str,
        kind: ToolKind,
        args_model: type[Args],
        handler: Callable[[Args, ToolContext], Awaitable[JsonValue]],
        *,
        phases: frozenset[Phase] | None = None,
        timeout_seconds: float = 10,
        calls_per_minute: int = 120,
        reconcile: Callable[[Args, ToolContext], Awaitable[Reconciliation]] | None = None,
    ) -> None:
        if name in self._tools:
            raise ValueError(f"duplicate tool: {name}")
        allowed = frozenset(phase for phase, kinds in MASK.items() if kind in kinds)
        selected = allowed if phases is None else phases
        if not selected or not selected <= allowed:
            raise ValueError(f"invalid phases for {kind}: {selected}")
        if timeout_seconds <= 0 or calls_per_minute < 1:
            raise ValueError("tool limits must be positive")
        if reconcile is not None and kind != ToolKind.WRITE:
            raise ValueError("only write tools have reconciliation hooks")
        self._tools[name] = Tool(
            name,
            description,
            kind,
            args_model,
            handler,
            selected,
            timeout_seconds,
            calls_per_minute,
            reconcile,
        )
        self._recent[name] = deque()

    def schemas(self, phase: Phase) -> list[dict[str, Any]]:
        return [
            {
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.args_model.model_json_schema(),
            }
            for tool in self._tools.values()
            if phase in tool.phases and tool.kind != ToolKind.WRITE
        ]

    def kind(self, name: str) -> ToolKind:
        return self._tools[name].kind

    async def call(self, name: str, args: dict[str, JsonValue], context: ToolContext) -> JsonValue:
        tool = self._tools.get(name)
        if tool is None or context.phase not in tool.phases or tool.kind == ToolKind.WRITE:
            raise ToolDenied(f"{name} is unavailable in {context.phase}")
        return await self._invoke(tool, args, context)

    async def execute_step(
        self, step: PlanStep, context: ToolContext, idempotency_key: str
    ) -> JsonValue:
        if context.phase != Phase.COMMIT_EXECUTION:
            raise ToolDenied(f"{step.tool_name} is not a commit action")
        tool = self._write_tool(step)
        bound = replace(
            context, expected_max_rows=step.expected_max_rows, idempotency_key=idempotency_key
        )
        return await self._invoke(tool, step.args, bound)

    def validate_step(self, step: PlanStep) -> None:
        self._write_tool(step).args_model.model_validate(step.args, strict=True)

    def reconciler(
        self, step: PlanStep, context: ToolContext, key: str
    ) -> Callable[[], Awaitable[Reconciliation]] | None:
        tool = self._write_tool(step)
        hook = tool.reconcile
        if hook is None:
            return None

        async def read() -> Reconciliation:
            args = tool.args_model.model_validate(step.args, strict=True)
            bound = replace(context, expected_max_rows=step.expected_max_rows, idempotency_key=key)
            async with asyncio.timeout(tool.timeout_seconds):
                return await hook(args, bound)

        return read

    def _write_tool(self, step: PlanStep) -> Tool[Any]:
        tool = self._tools.get(step.tool_name)
        if tool is None or tool.kind != ToolKind.WRITE:
            raise ToolDenied(f"{step.tool_name} is not a registered write tool")
        return tool

    async def _invoke(
        self, tool: Tool[Any], args: dict[str, JsonValue], context: ToolContext
    ) -> JsonValue:
        validated = tool.args_model.model_validate(args, strict=True)
        recent = self._recent[tool.name]
        now = monotonic()
        while recent and recent[0] <= now - 60:
            recent.popleft()
        if len(recent) >= tool.calls_per_minute:
            raise RateLimited(f"rate limit exceeded: {tool.name}")
        recent.append(now)
        async with asyncio.timeout(tool.timeout_seconds):
            return await tool.handler(validated, context)
