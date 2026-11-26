"""Five LangGraph phases with a durable human approval boundary."""

import asyncio
import hashlib
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any, TypedDict, cast

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import JsonValue, ValidationError

from aegis_harness.tools.registry import ToolContext, ToolDenied, ToolKind, ToolRegistry

from .events import EventBus
from .loop import LoopLimits, MicroLoop, StreamingModel
from .types import (
    ApprovalToken,
    DryRunReceipt,
    ExecutionPlan,
    Phase,
    PlanStep,
    RevisionRequest,
    RunStatus,
    TaskSpec,
    canonical_json,
    digest,
)


class RunState(TypedDict, total=False):
    task: dict[str, Any]
    status: str
    feedback: str
    findings: str
    summaries: list[dict[str, JsonValue]]
    plan: dict[str, Any] | None
    plan_hash: str
    approval: dict[str, Any] | None
    results: list[JsonValue]
    health: JsonValue
    reason: str
    audit: list[dict[str, str]]


def _context(state: RunState, phase: Phase) -> ToolContext:
    task = TaskSpec.model_validate(state["task"])
    return ToolContext(task.session_id, phase, task.target_db_fingerprint)


def _approved_plan(state: RunState, token: ApprovalToken) -> ExecutionPlan:
    if token.expires_at <= datetime.now(UTC):
        raise ToolDenied("approval expired")
    if token.plan_hash != digest(state.get("plan")) or state.get("plan_hash") != token.plan_hash:
        raise ToolDenied("approval does not match the checkpointed plan hash")
    try:
        plan = ExecutionPlan.model_validate(state.get("plan"))
        task = TaskSpec.model_validate(state.get("task"))
    except ValidationError as exc:
        raise ToolDenied("invalid approved plan or task") from exc
    if (
        plan.session_id != task.session_id
        or plan.target_db_fingerprint != task.target_db_fingerprint
        or plan.dry_run_summary_hash != digest(state.get("summaries"))
    ):
        raise ToolDenied("approval does not match the checkpointed plan or target")
    return plan


def _after_approval(state: RunState) -> str:
    if state["status"] != RunStatus.RUNNING:
        return END
    return Phase.COMMIT_EXECUTION.value if state.get("approval") else Phase.INVESTIGATE.value


class Harness:
    def __init__(
        self,
        saver: SqliteSaver,
        model: StreamingModel,
        registry: ToolRegistry,
        events: EventBus,
        limits: LoopLimits,
    ) -> None:
        self.registry = registry
        self.events = events
        self.loop = MicroLoop(model, registry, events, limits)
        self._owner = asyncio.get_running_loop()
        self._lock = asyncio.Lock()
        graph = StateGraph(RunState)
        for phase, handler in (
            (Phase.INVESTIGATE, self._investigate),
            (Phase.PROPOSE_DRY_RUN, self._propose),
            (Phase.COMMIT_EXECUTION, self._commit),
            (Phase.VERIFY, self._verify),
        ):
            graph.add_node(
                phase.value, partial(self._invoke_phase, phase, handler), input_schema=RunState
            )
        graph.add_node(Phase.AWAIT_APPROVAL.value, self._interrupt)
        graph.add_edge(START, Phase.INVESTIGATE.value)
        for current, following in (
            (Phase.INVESTIGATE, Phase.PROPOSE_DRY_RUN),
            (Phase.PROPOSE_DRY_RUN, Phase.AWAIT_APPROVAL),
            (Phase.COMMIT_EXECUTION, Phase.VERIFY),
        ):

            def route(state: RunState, target: str = following.value) -> str:
                if state["status"] in (RunStatus.RUNNING, RunStatus.AWAITING_APPROVAL):
                    return target
                return END

            graph.add_conditional_edges(current.value, route, [following.value, END])
        graph.add_conditional_edges(
            Phase.AWAIT_APPROVAL.value,
            _after_approval,
            [Phase.INVESTIGATE.value, Phase.COMMIT_EXECUTION.value, END],
        )
        graph.add_edge(Phase.VERIFY.value, END)
        self._graph = graph.compile(checkpointer=saver)

    def _invoke_phase(
        self, phase: Phase, handler: Callable[[RunState], Awaitable[RunState]], state: RunState
    ) -> RunState:
        # SqliteSaver uses LangGraph's sync runner. Async tools and subscribers
        # all stay on the caller's loop, including after a checkpoint resume.
        future = asyncio.run_coroutine_threadsafe(self._phase(phase, handler, state), self._owner)
        return future.result()

    async def _phase(
        self, phase: Phase, handler: Callable[[RunState], Awaitable[RunState]], state: RunState
    ) -> RunState:
        await self.events.emit(state["task"]["session_id"], phase, "phase.enter")
        try:
            return await handler(state)
        except ToolDenied as exc:
            return await self._stop(state, phase, RunStatus.HARD_REJECT, str(exc))
        except Exception as exc:
            status = (
                RunStatus.NEEDS_RECONCILIATION
                if phase in (Phase.COMMIT_EXECUTION, Phase.VERIFY)
                else RunStatus.FAILED
            )
            return await self._stop(state, phase, status, str(exc) or type(exc).__name__)

    async def _stop(
        self, state: RunState, phase: Phase, status: RunStatus, reason: str
    ) -> RunState:
        name = "security.audit" if status == RunStatus.HARD_REJECT else "run.stopped"
        await self.events.emit(state["task"]["session_id"], phase, name, reason=reason)
        return {
            "status": status.value,
            "reason": reason,
            "audit": [
                *state.get("audit", []),
                {"phase": phase.value, "status": status.value, "reason": reason},
            ],
        }

    async def _investigate(self, state: RunState) -> RunState:
        prompt = canonical_json(
            {
                "objective": state["task"]["objective"],
                "revision_feedback": state.get("feedback", ""),
            }
        )
        result = await self.loop.run(_context(state, Phase.INVESTIGATE), prompt)
        evidence = [
            {"tool": item.call.name, "result": item.visible} for item in result.observations
        ]
        return {
            "findings": canonical_json(
                {
                    "task": state["task"]["objective"],
                    "revision_feedback": state.get("feedback", ""),
                    "summary": result.text,
                    "observations": evidence,
                }
            ),
            "status": RunStatus.RUNNING.value,
        }

    async def _propose(self, state: RunState) -> RunState:
        context = _context(state, Phase.PROPOSE_DRY_RUN)
        result = await self.loop.run(context, state["findings"], terminal_tool="submit_plan")
        if not result.observations or result.observations[-1].call.name != "submit_plan":
            raise ValueError("proposal must end with submit_plan")
        receipts = [
            DryRunReceipt.model_validate(item.result)
            for item in result.observations
            if self.registry.kind(item.call.name) == ToolKind.DRY_RUN
        ]
        if not receipts:
            raise ValueError("submit_plan requires at least one successful dry run")
        summaries = [receipt.summary for receipt in receipts]
        steps = tuple(
            PlanStep(step_index=i, **r.model_dump(exclude={"summary"}))
            for i, r in enumerate(receipts)
        )
        for step in steps:
            self.registry.validate_step(step)
        plan = ExecutionPlan(
            session_id=context.session_id,
            target_db_fingerprint=context.target_db_fingerprint,
            steps=steps,
            dry_run_summary_hash=digest(summaries),
        )
        await self.events.emit(
            context.session_id, Phase.AWAIT_APPROVAL, "approval.requested", plan_hash=plan.plan_hash
        )
        return {
            "plan": plan.model_dump(mode="json"),
            "plan_hash": plan.plan_hash,
            "summaries": summaries,
            "approval": None,
            "status": RunStatus.AWAITING_APPROVAL.value,
        }

    def _interrupt(self, state: RunState) -> RunState:
        # LangGraph re-enters this node on resume. Nothing before interrupt writes.
        reply = interrupt(
            {
                "session_id": state["task"]["session_id"],
                "plan": state["plan"],
                "plan_hash": state["plan_hash"],
                "dry_run": state["summaries"],
            }
        )

        async def decide(current: RunState) -> RunState:
            if "feedback" in reply:
                request = RevisionRequest.model_validate(reply)
                return {
                    "feedback": request.feedback,
                    "plan": None,
                    "plan_hash": "",
                    "summaries": [],
                    "approval": None,
                    "status": RunStatus.RUNNING.value,
                }
            token = ApprovalToken.model_validate(reply)
            _approved_plan(current, token)
            return {"approval": token.model_dump(mode="json"), "status": RunStatus.RUNNING.value}

        return self._invoke_phase(Phase.AWAIT_APPROVAL, decide, state)

    async def _commit(self, state: RunState) -> RunState:
        context = _context(state, Phase.COMMIT_EXECUTION)
        token = ApprovalToken.model_validate(state["approval"])
        plan = _approved_plan(state, token)
        results: list[JsonValue] = []
        for index in range(len(plan.steps)):
            try:
                # Bind the dispatch tuple to the approved snapshot again before each write.
                step = _approved_plan(state, token).steps[index]
                key_parts = (
                    context.session_id,
                    token.plan_hash,
                    str(step.step_index),
                    step.tool_name,
                    digest(step.args),
                )
                key = hashlib.sha256(":".join(key_parts).encode("utf-8")).hexdigest()
                value = await self.registry.execute_step(step, context, key)
                results.append(value)
                await self.events.emit(
                    context.session_id,
                    context.phase,
                    "step.committed",
                    step_index=index,
                    tool=step.tool_name,
                )
            except Exception as exc:
                status = (
                    RunStatus.HARD_REJECT
                    if isinstance(exc, ToolDenied)
                    else (RunStatus.NEEDS_RECONCILIATION)
                )
                failure = await self._stop(state, context.phase, status, str(exc))
                failure["results"] = results
                return failure
        return {"results": results, "status": RunStatus.RUNNING.value}

    async def _verify(self, state: RunState) -> RunState:
        context = _context(state, Phase.VERIFY)
        result = await self.loop.run(
            context, canonical_json(state["results"]), terminal_tool="run_health_check"
        )
        if not result.observations or result.observations[-1].call.name != "run_health_check":
            raise ValueError("verification requires run_health_check")
        health = result.observations[-1].result
        if not isinstance(health, dict) or health.get("healthy") is not True:
            failure = await self._stop(
                state, context.phase, RunStatus.NEEDS_RECONCILIATION, "business invariant failed"
            )
            failure["health"] = health
            return failure
        await self.events.emit(context.session_id, context.phase, "run.done")
        return {"health": health, "status": RunStatus.DONE.value}

    @staticmethod
    def _config(session_id: str) -> RunnableConfig:
        return {"configurable": {"thread_id": session_id}}

    async def state(self, session_id: str) -> RunState:
        snapshot = await asyncio.to_thread(self._graph.get_state, self._config(session_id))
        return cast(RunState, snapshot.values)

    async def _drive(self, session_id: str, update: RunState | Command[Any]) -> RunState:
        worker = asyncio.create_task(
            asyncio.to_thread(self._graph.invoke, update, self._config(session_id))
        )
        try:
            await asyncio.shield(worker)
        except asyncio.CancelledError:
            # A cancelled caller cannot stop a running SQLite worker. Keep its
            # checkpointer and session lock alive until the next durable boundary.
            await worker
            raise
        return await self.state(session_id)

    async def start(self, task: TaskSpec) -> RunState:
        async with self._lock:
            if await self.state(task.session_id):
                raise ValueError("session already exists")
            initial: RunState = {
                "task": task.model_dump(mode="json"),
                "status": RunStatus.RUNNING.value,
            }
            return await self._drive(task.session_id, initial)

    async def resume(self, session_id: str, decision: ApprovalToken | RevisionRequest) -> RunState:
        async with self._lock:
            config = self._config(session_id)
            snapshot = await asyncio.to_thread(self._graph.get_state, config)
            if snapshot.next != (Phase.AWAIT_APPROVAL.value,) or not snapshot.interrupts:
                raise ValueError("session is not waiting for approval")
            return await self._drive(session_id, Command(resume=decision.model_dump(mode="json")))


@asynccontextmanager
async def open_harness(
    checkpoint_db: Path,
    model: StreamingModel,
    registry: ToolRegistry,
    *,
    events: EventBus | None = None,
    limits: LoopLimits | None = None,
) -> AsyncIterator[Harness]:
    with SqliteSaver.from_conn_string(str(checkpoint_db)) as saver:
        yield Harness(saver, model, registry, events or EventBus(), limits or LoopLimits())
