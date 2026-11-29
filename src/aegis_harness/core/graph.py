"""Five LangGraph phases with a durable human approval boundary."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any, TypedDict, cast

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import JsonValue

from aegis_harness.context.budget import ContextBudget, WireMessage
from aegis_harness.context.compactor import Summarizer
from aegis_harness.context.memory import Fact, MemorySnapshot, MemoryStore
from aegis_harness.reliability.plan_hash import approved_plan, bind_step
from aegis_harness.reliability.wal import CrashHook, WriteAheadLog
from aegis_harness.tools.registry import ToolContext, ToolDenied, ToolKind, ToolRegistry

from .events import EventBus
from .loop import LoopLimits, LoopResult, MicroLoop, StreamingModel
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
    memory_snapshot: dict[str, Any]
    history: list[WireMessage]


def _context(state: RunState, phase: Phase) -> ToolContext:
    task = TaskSpec.model_validate(state["task"])
    return ToolContext(task.session_id, phase, task.target_db_fingerprint)


def _approved_plan(state: RunState, approval: object, thread_id: str) -> ExecutionPlan:
    return approved_plan(
        state.get("plan"),
        state.get("plan_hash"),
        approval,
        state.get("task"),
        state.get("summaries"),
        thread_id,
    )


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
        wal: WriteAheadLog,
        memory: MemoryStore,
        budget: ContextBudget | None,
        summarizer: Summarizer | None,
    ) -> None:
        self.registry = registry
        self.events = events
        self.wal = wal
        self.memory = memory
        self.loop = MicroLoop(model, registry, events, limits, budget=budget, summarizer=summarizer)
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
        self,
        phase: Phase,
        handler: Callable[[RunState], Awaitable[RunState]],
        state: RunState,
        config: RunnableConfig,
    ) -> RunState:
        # SqliteSaver uses LangGraph's sync runner. Async tools and subscribers
        # all stay on the caller's loop, including after a checkpoint resume.
        thread_id = config["configurable"]["thread_id"]
        future = asyncio.run_coroutine_threadsafe(
            self._phase(phase, handler, state, thread_id), self._owner
        )
        return future.result()

    async def _phase(
        self,
        phase: Phase,
        handler: Callable[[RunState], Awaitable[RunState]],
        state: RunState,
        thread_id: str,
    ) -> RunState:
        await self.events.emit(thread_id, phase, "phase.enter")
        try:
            if state["task"].get("session_id") != thread_id:
                raise ToolDenied("task session differs from the checkpoint thread")
            return await handler(state)
        except ToolDenied as exc:
            return await self._stop(state, phase, RunStatus.HARD_REJECT, str(exc), thread_id)
        except Exception as exc:
            status = (
                RunStatus.NEEDS_RECONCILIATION
                if phase in (Phase.COMMIT_EXECUTION, Phase.VERIFY)
                else RunStatus.FAILED
            )
            return await self._stop(state, phase, status, str(exc) or type(exc).__name__)

    async def _stop(
        self,
        state: RunState,
        phase: Phase,
        status: RunStatus,
        reason: str,
        thread_id: str | None = None,
    ) -> RunState:
        name = "security.audit" if status == RunStatus.HARD_REJECT else "run.stopped"
        await self.events.emit(thread_id or state["task"]["session_id"], phase, name, reason=reason)
        return {
            "status": status.value,
            "reason": reason,
            "audit": [
                *state.get("audit", []),
                {"phase": phase.value, "status": status.value, "reason": reason},
            ],
        }

    async def _run_loop(
        self, state: RunState, phase: Phase, prompt: str, terminal_tool: str | None = None
    ) -> LoopResult:
        snapshot = MemorySnapshot.model_validate(state.get("memory_snapshot", {}))
        return await self.loop.run(
            _context(state, phase),
            prompt,
            terminal_tool=terminal_tool,
            snapshot=snapshot,
            previous=state.get("history", []),
        )

    async def _investigate(self, state: RunState) -> RunState:
        prompt = canonical_json(
            {
                "objective": state["task"]["objective"],
                "revision_feedback": state.get("feedback", ""),
            }
        )
        result = await self._run_loop(state, Phase.INVESTIGATE, prompt)
        evidence = [
            {"tool": item.call.name, "result": item.visible} for item in result.observations
        ]
        return {
            "history": result.history,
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
        result = await self._run_loop(state, context.phase, state["findings"], "submit_plan")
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
        return {
            "plan": plan.model_dump(mode="json"),
            "history": result.history,
            "plan_hash": plan.plan_hash,
            "summaries": summaries,
            "approval": None,
            "status": RunStatus.AWAITING_APPROVAL.value,
        }

    def _interrupt(self, state: RunState, config: RunnableConfig) -> RunState:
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
            _approved_plan(current, reply, config["configurable"]["thread_id"])
            token = ApprovalToken.model_validate(reply)
            return {"approval": token.model_dump(mode="json"), "status": RunStatus.RUNNING.value}

        return self._invoke_phase(Phase.AWAIT_APPROVAL, decide, state, config)

    async def _commit(self, state: RunState) -> RunState:
        context = _context(state, Phase.COMMIT_EXECUTION)
        plan = _approved_plan(state, state.get("approval"), context.session_id)
        results: list[JsonValue] = []
        for index, step in enumerate(plan.steps):
            try:
                value = await self._commit_step(state, context, index, step)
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

    async def _commit_step(
        self, state: RunState, context: ToolContext, index: int, step: PlanStep
    ) -> JsonValue:
        def verify() -> ExecutionPlan:
            return _approved_plan(state, state.get("approval"), context.session_id)

        identity = bind_step(verify(), state["plan_hash"], index, step)

        async def dispatch() -> JsonValue:
            bind_step(verify(), identity.plan_hash, index, step)
            return await self.registry.execute_step(step, context, identity.key)

        return await self.wal.execute(
            identity, dispatch, self.registry.reconciler(step, context, identity.key)
        )

    async def _verify(self, state: RunState) -> RunState:
        context = _context(state, Phase.VERIFY)
        result = await self._run_loop(
            state, context.phase, canonical_json(state["results"]), "run_health_check"
        )
        if not result.observations or result.observations[-1].call.name != "run_health_check":
            raise ValueError("verification requires run_health_check")
        health = result.observations[-1].result
        if not isinstance(health, dict) or health.get("healthy") is not True:
            failure = await self._stop(
                state, context.phase, RunStatus.NEEDS_RECONCILIATION, "business invariant failed"
            )
            failure["health"] = health
            failure["history"] = result.history
            return failure
        await asyncio.to_thread(
            self.memory.remember,
            context.target_db_fingerprint,
            Fact(key="last_verified_session", value=context.session_id[:512]),
        )
        await self.events.emit(context.session_id, context.phase, "run.done")
        return {"health": health, "history": result.history, "status": RunStatus.DONE.value}

    @staticmethod
    def _config(session_id: str) -> RunnableConfig:
        return {"configurable": {"thread_id": session_id}}

    async def state(self, session_id: str) -> RunState:
        snapshot = await asyncio.to_thread(self._graph.get_state, self._config(session_id))
        return cast(RunState, snapshot.values)

    async def _drive(self, session_id: str, update: RunState | Command[Any] | None) -> RunState:
        worker = asyncio.create_task(
            asyncio.to_thread(
                self._graph.invoke, update, self._config(session_id), durability="sync"
            )
        )
        try:
            await asyncio.shield(worker)
        except asyncio.CancelledError:
            # A cancelled caller cannot stop a running SQLite worker. Keep its
            # checkpointer and session lock alive until the next durable boundary.
            await worker
            raise
        state = await self.state(session_id)
        if state.get("status") == RunStatus.AWAITING_APPROVAL:
            # Clients can fetch the plan as soon as they receive the event.
            await self.events.emit(
                session_id, Phase.AWAIT_APPROVAL, "approval.requested", plan_hash=state["plan_hash"]
            )
        return state

    async def start(self, task: TaskSpec) -> RunState:
        async with self._lock, self.wal.session_guard(task.session_id):
            if await self.state(task.session_id):
                raise ValueError("session already exists")
            initial: RunState = {
                "task": task.model_dump(mode="json"),
                "memory_snapshot": (
                    await asyncio.to_thread(self.memory.snapshot, task.target_db_fingerprint)
                ).model_dump(mode="json"),
                "status": RunStatus.RUNNING.value,
            }
            return await self._drive(task.session_id, initial)

    async def resume(self, session_id: str, decision: ApprovalToken | RevisionRequest) -> RunState:
        async with self._lock, self.wal.session_guard(session_id):
            config = self._config(session_id)
            snapshot = await asyncio.to_thread(self._graph.get_state, config)
            if snapshot.next != (Phase.AWAIT_APPROVAL.value,) or not snapshot.interrupts:
                raise ValueError("session is not waiting for approval")
            return await self._drive(session_id, Command(resume=decision.model_dump(mode="json")))

    async def recover(self, session_id: str) -> RunState:
        async with self._lock, self.wal.session_guard(session_id):
            snapshot = await asyncio.to_thread(self._graph.get_state, self._config(session_id))
            if not snapshot.next and snapshot.values:
                return cast(RunState, snapshot.values)
            if snapshot.next not in (
                (Phase.COMMIT_EXECUTION.value,),
                (Phase.VERIFY.value,),
            ) or not snapshot.values.get("approval"):
                raise ValueError("no approved checkpoint to recover")
            return await self._drive(session_id, None)


@asynccontextmanager
async def open_harness(
    checkpoint_db: Path,
    model: StreamingModel,
    registry: ToolRegistry,
    *,
    events: EventBus | None = None,
    limits: LoopLimits | None = None,
    crash_hook: CrashHook | None = None,
    budget: ContextBudget | None = None,
    summarizer: Summarizer | None = None,
) -> AsyncIterator[Harness]:
    with SqliteSaver.from_conn_string(str(checkpoint_db)) as saver:
        saver.conn.execute("PRAGMA busy_timeout=10000")
        saver.conn.execute("PRAGMA synchronous=FULL")
        bus = events or EventBus()
        wal = WriteAheadLog(
            checkpoint_db.with_suffix(".executions.db"), hook=crash_hook, events=bus
        )
        memory = await asyncio.to_thread(MemoryStore, checkpoint_db.with_suffix(".memory.db"))
        yield Harness(
            saver,
            model,
            registry,
            bus,
            limits or LoopLimits(),
            wal,
            memory,
            budget,
            summarizer,
        )
