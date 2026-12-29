"""FastAPI SSE streaming server and human approval control plane."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Literal, Self
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import Field, model_validator

from aegis_harness.api.sandbox import ConsoleRequest, InterruptAt, Sandbox
from aegis_harness.core.events import Event, EventBus
from aegis_harness.core.graph import Harness, RunState, open_harness
from aegis_harness.core.loop import StreamingModel
from aegis_harness.core.types import (
    ApprovalToken,
    Contract,
    Digest,
    RevisionRequest,
    RunStatus,
    TaskSpec,
    canonical_json,
)
from aegis_harness.observability.html_viewer import render_trace_html
from aegis_harness.observability.tracer import (
    LangfuseExporter,
    TraceRecord,
    TrajectoryTracer,
    load_trace,
    summarize_trace,
)
from aegis_harness.reliability.llm_gateway import GatewayConfig, LLMGateway
from aegis_harness.tools.mcp_adapter import MCPToolAdapter, runbook_server_config
from aegis_harness.tools.registry import ToolRegistry
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.scenarios import prepare_scenario
from demos.enterprise_ops.tools import build_registry

_TERMINAL_EVENTS = frozenset({"run.done", "run.stopped", "security.audit", "demo.interrupted"})


class CreateSessionRequest(Contract):
    session_id: str | None = Field(default=None, min_length=1)
    objective: str | None = Field(default=None, min_length=1)
    scenario: str = "negative_inventory"


class ApproveRequest(Contract):
    plan_hash: Digest | None = None
    approver: str = Field(default="operator", pattern=r"\S")
    ttl_seconds: int = Field(default=600, ge=10, le=86400)
    feedback: str | None = Field(default=None, pattern=r"\S")

    interrupt_at: InterruptAt | None = Field(
        default=None, description="Optional WAL boundary for an isolated /console/sessions run"
    )

    @model_validator(mode="after")
    def require_decision(self) -> Self:
        if (self.plan_hash is None) == (self.feedback is None):
            raise ValueError("provide exactly one of plan_hash or feedback")
        if self.feedback is not None and self.interrupt_at is not None:
            raise ValueError("interruption requires approval")
        return self


def _sanitize_state(session_id: str, state: RunState) -> dict[str, Any]:
    return {
        "session_id": session_id,
        "status": state.get("status"),
        "plan": state.get("plan"),
        "plan_hash": state.get("plan_hash"),
        "summaries": state.get("summaries"),
        "approval": state.get("approval"),
        "results": state.get("results"),
        "health": state.get("health"),
        "reason": state.get("reason"),
        "audit": state.get("audit"),
        "feedback": state.get("feedback"),
    }


def _sse_frame(event_name: str, data: object, event_id: int | None = None) -> str:
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_name}")
    lines.append(f"data: {canonical_json(data)}")
    return "\n".join(lines) + "\n\n"


class SessionRuntime:
    """In-process runtime bridging Harness, EventBus, TrajectoryTracer, and SSE clients."""

    def __init__(
        self,
        workdir: Path,
        *,
        model_factory: Callable[[], StreamingModel] | None = None,
        model_mode: Literal["mock", "deepseek"] = "mock",
        with_mcp: bool = False,
        langfuse: LangfuseExporter | None = None,
        registry_builder: Callable[[Path], ToolRegistry] | None = None,
    ) -> None:
        self.workdir = workdir
        self.database = workdir / "enterprise.db"
        self.checkpoint = workdir / "checkpoints.db"
        self.trace_dir = workdir / "traces"
        self._model_factory = model_factory
        self._model_mode = model_mode
        self._with_mcp = with_mcp
        self._registry_builder = registry_builder or build_registry
        self.bus = EventBus()
        self._langfuse = langfuse or LangfuseExporter()
        self.tracer = TrajectoryTracer(self.trace_dir, exporter=self._langfuse)
        self._stack = AsyncExitStack()
        self.harness: Harness | None = None
        self._buffers: dict[str, list[tuple[int, Event]]] = {}
        self._seqs: dict[str, int] = {}
        self._subscribers: dict[str, set[asyncio.Queue[tuple[int, Event]]]] = {}
        self._tasks: dict[str, asyncio.Task[RunState]] = {}
        self._pump_task: asyncio.Task[None] | None = None
        self._busy: set[str] = set()

    async def __aenter__(self) -> Self:
        await asyncio.to_thread(self.workdir.mkdir, parents=True, exist_ok=True)
        await asyncio.to_thread(self.trace_dir.mkdir, parents=True, exist_ok=True)
        model: StreamingModel
        if self._model_factory is not None:
            model = self._model_factory()
        elif self._model_mode == "deepseek":
            gateway = await self._stack.enter_async_context(
                LLMGateway(GatewayConfig.from_env())
            )
            model = gateway
        else:
            model = InventoryMock()

        registry = self._registry_builder(self.database)
        if self._with_mcp:
            adapter = await self._stack.enter_async_context(
                MCPToolAdapter(runbook_server_config())
            )
            adapter.register_into(registry)

        self.harness = await self._stack.enter_async_context(
            open_harness(self.checkpoint, model, registry, events=self.bus)
        )
        await self._stack.enter_async_context(self.tracer.capture(self.bus))
        self._pump_task = asyncio.create_task(self._pump_events())
        return self

    async def __aexit__(self, *_: object) -> None:
        for task in list(self._tasks.values()):
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks.values(), return_exceptions=True)
        if self._pump_task is not None:
            self._pump_task.cancel()
            try:
                await self._pump_task
            except asyncio.CancelledError:
                pass
        await self._stack.aclose()
        await self._langfuse.aclose()

    async def _pump_events(self) -> None:
        with self.bus.subscribe() as queue:
            while True:
                event = await queue.get()
                sid = event.session_id
                seq = self._seqs.get(sid, 0) + 1
                self._seqs[sid] = seq
                item = (seq, event)
                self._buffers.setdefault(sid, []).append(item)
                for subscriber in tuple(self._subscribers.get(sid, ())):
                    await subscriber.put(item)

    def _require_harness(self) -> Harness:
        if self.harness is None:
            raise RuntimeError("SessionRuntime is not started")
        return self.harness

    async def create_session(self, req: CreateSessionRequest) -> dict[str, Any]:
        harness = self._require_harness()
        session_id = req.session_id or f"session-{uuid4().hex[:8]}"
        if Sandbox.matches(session_id):
            raise HTTPException(status_code=409, detail="reserved console session ID")
        active = self._tasks.get(session_id)
        if active is not None and not active.done():
            raise HTTPException(status_code=409, detail="session is already running")
        if await harness.state(session_id):
            raise HTTPException(status_code=409, detail="session already exists")
        try:
            fp, default_objective = await asyncio.to_thread(
                prepare_scenario, self.database, req.scenario
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        task = TaskSpec(
            session_id=session_id,
            objective=req.objective or default_objective,
            target_db_fingerprint=fp,
        )
        return self._schedule(session_id, asyncio.create_task(harness.start(task)))

    async def create_demo(self, req: ConsoleRequest) -> dict[str, Any]:
        demo, task = await Sandbox.create(self.workdir, req)
        return self._schedule(demo.session_id, asyncio.create_task(demo.start(self.bus, task)))

    def _schedule(self, session_id: str, task: asyncio.Task[RunState]) -> dict[str, Any]:
        self._buffers.setdefault(session_id, [])
        self._tasks[session_id] = task
        return {
            "session_id": session_id,
            "status": RunStatus.RUNNING.value,
            "events_url": f"/sessions/{session_id}/events",
            "approve_url": f"/sessions/{session_id}/approve",
            "trace_url": f"/sessions/{session_id}/trace",
        }

    @asynccontextmanager
    async def _session(
        self, session_id: str, interrupt_at: InterruptAt | None = None
    ) -> AsyncIterator[tuple[Harness, Sandbox | None]]:
        if not Sandbox.matches(session_id):
            if interrupt_at is not None:
                raise HTTPException(status_code=400, detail="only console runs can be interrupted")
            yield self._require_harness(), None
            return
        demo = Sandbox(self.workdir, session_id)
        if not await asyncio.to_thread(demo.checkpoint.is_file):
            raise HTTPException(status_code=404, detail="session not found")
        async with demo.open(self.bus, interrupt_at) as harness:
            yield harness, demo

    async def _response(
        self, session_id: str, state: RunState, demo: Sandbox | None
    ) -> dict[str, Any]:
        if not state:
            raise HTTPException(status_code=404, detail="session not found")
        result = _sanitize_state(session_id, state)
        if demo:
            result["evidence"] = await asyncio.to_thread(demo.evidence)
            # The persisted graph remains RUNNING at an approved checkpoint.
            # Expose its resumable state only when no request is driving it.
            if state.get("status") == RunStatus.RUNNING and state.get("approval"):
                result["status"] = "INTERRUPTED"
        return result

    async def get_session(self, session_id: str) -> dict[str, Any]:
        task = self._tasks.get(session_id)
        if session_id in self._busy:
            return {"session_id": session_id, "status": RunStatus.RUNNING.value}
        if task is not None and not task.done():
            events = self._buffers[session_id]
            if not events or events[-1][1].name != "approval.requested":
                return {"session_id": session_id, "status": RunStatus.RUNNING.value}
            # The checkpoint is ready when the SSE notification reaches the client.
            await asyncio.shield(task)
        if task is not None and task.exception() is not None:
            raise HTTPException(status_code=500, detail="session failed to start")
        async with self._session(session_id) as (harness, demo):
            state = await harness.state(session_id)
            return await self._response(session_id, state, demo)

    async def session_exists(self, session_id: str) -> bool:
        if session_id in self._buffers or session_id in self._tasks:
            return True
        async with self._session(session_id) as (harness, _):
            return bool(await harness.state(session_id))

    async def decide(self, session_id: str, req: ApproveRequest) -> dict[str, Any]:
        decision: ApprovalToken | RevisionRequest
        if req.feedback is not None:
            decision = RevisionRequest(feedback=req.feedback)
        else:
            assert req.plan_hash is not None
            decision = ApprovalToken(
                plan_hash=req.plan_hash,
                approver=req.approver,
                expires_at=datetime.now(UTC) + timedelta(seconds=req.ttl_seconds),
            )
        return await self._advance(session_id, decision, req.interrupt_at)

    async def recover(self, session_id: str) -> dict[str, Any]:
        return await self._advance(session_id, None)

    async def _advance(
        self,
        session_id: str,
        decision: ApprovalToken | RevisionRequest | None,
        interrupt_at: InterruptAt | None = None,
    ) -> dict[str, Any]:
        if session_id in self._busy:
            raise HTTPException(status_code=409, detail="session is already running")
        self._busy.add(session_id)
        try:
            task = self._tasks.get(session_id)
            if task is not None and not task.done():
                await asyncio.shield(task)
            async with self._session(session_id, interrupt_at) as (harness, demo):
                if not await harness.state(session_id):
                    raise HTTPException(status_code=404, detail="session not found")
                if decision is None:
                    state = await harness.recover(session_id)
                elif demo and interrupt_at and isinstance(decision, ApprovalToken):
                    state = await demo.interruptible_resume(harness, decision, interrupt_at)
                else:
                    state = await harness.resume(session_id, decision)
                await asyncio.sleep(0)
                await self.tracer.flush(session_id)
                return await self._response(session_id, state, demo)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        finally:
            self._busy.discard(session_id)

    async def trace_records(self, session_id: str) -> list[TraceRecord]:
        records = self.tracer.records(session_id)
        # A resumed console may have earlier spans on disk from a previous process.
        if records and (not Sandbox.matches(session_id) or session_id in self._tasks):
            return records
        path = self.tracer.trace_path(session_id)
        if path is not None and await asyncio.to_thread(path.is_file):
            loaded = await asyncio.to_thread(load_trace, path)
            if loaded:
                known = {r.span_id for r in loaded}
                return loaded + [r for r in records if r.span_id not in known]
        if records:
            return records
        raise HTTPException(status_code=404, detail="trace not found")

    async def stream_events(
        self, session_id: str, *, last_id: int, follow: bool, until_pause: bool
    ) -> AsyncIterator[str]:
        # Emit connection header immediately so TTFT stays independent of slow tools/LLM.
        yield _sse_frame("stream.connected", {"session_id": session_id})
        queue: asyncio.Queue[tuple[int, Event]] = asyncio.Queue()
        subscribers = self._subscribers.setdefault(session_id, set())
        subscribers.add(queue)
        try:
            replay = [
                item for item in self._buffers.get(session_id, ()) if item[0] > last_id
            ]
            last_emitted_name: str | None = None
            for seq, event in replay:
                last_emitted_name = event.name
                yield _sse_frame(event.name, event.model_dump(mode="json"), event_id=seq)
            task = self._tasks.get(session_id)
            if not follow:
                return
            if until_pause and last_emitted_name == "approval.requested":
                return
            if last_emitted_name in _TERMINAL_EVENTS and (task is None or task.done()):
                return
            while True:
                seq, event = await queue.get()
                yield _sse_frame(event.name, event.model_dump(mode="json"), event_id=seq)
                if event.name in _TERMINAL_EVENTS:
                    break
                if until_pause and event.name == "approval.requested":
                    break
        finally:
            subscribers.discard(queue)
            if not subscribers:
                self._subscribers.pop(session_id, None)


def create_app(
    workdir: Path = Path(".aegis-demo"),
    *,
    model_factory: Callable[[], StreamingModel] | None = None,
    model_mode: Literal["mock", "deepseek"] = "mock",
    with_mcp: bool = False,
    langfuse: LangfuseExporter | None = None,
    registry_builder: Callable[[Path], ToolRegistry] | None = None,
) -> FastAPI:
    runtime = SessionRuntime(
        workdir,
        model_factory=model_factory,
        model_mode=model_mode,
        with_mcp=with_mcp,
        langfuse=langfuse,
        registry_builder=registry_builder,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with runtime:
            app.state.runtime = runtime
            yield

    app = FastAPI(title="AegisHarness API", version="0.1.0", lifespan=lifespan)

    assets = Path(__file__).with_name("console")
    app.mount("/console/assets", StaticFiles(directory=assets), name="console-assets")

    @app.get("/", include_in_schema=False)
    async def console() -> FileResponse:
        return FileResponse(
            assets / "index.html",
            headers={
                "Cache-Control": "no-cache",
                "Content-Security-Policy": (
                    "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'"
                ),
                "Referrer-Policy": "no-referrer",
            },
        )

    @app.post("/console/sessions", status_code=202)
    async def create_demo(req: ConsoleRequest) -> dict[str, Any]:
        """Start an isolated local inventory exercise using InventoryMock."""
        return await runtime.create_demo(req)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "aegis-harness"}

    @app.post("/sessions", status_code=202)
    async def create_session(req: CreateSessionRequest) -> dict[str, Any]:
        return await runtime.create_session(req)

    @app.get("/sessions/{session_id}")
    async def get_session(session_id: str) -> dict[str, Any]:
        return await runtime.get_session(session_id)

    @app.get("/sessions/{session_id}/events")
    async def session_events(
        session_id: str,
        request: Request,
        follow: Annotated[bool, Query()] = True,
        until_pause: Annotated[bool, Query()] = False,
    ) -> StreamingResponse:
        if not await runtime.session_exists(session_id):
            raise HTTPException(status_code=404, detail="session not found")
        raw_last = request.headers.get("last-event-id", "0")
        try:
            last_id = max(0, int(raw_last))
        except ValueError:
            last_id = 0
        return StreamingResponse(
            runtime.stream_events(
                session_id, last_id=last_id, follow=follow, until_pause=until_pause
            ),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/sessions/{session_id}/approve")
    async def approve_session(session_id: str, req: ApproveRequest) -> dict[str, Any]:
        return await runtime.decide(session_id, req)

    @app.post("/sessions/{session_id}/recover")
    async def recover_session(session_id: str) -> dict[str, Any]:
        return await runtime.recover(session_id)

    @app.get("/sessions/{session_id}/trace", response_model=None)
    async def session_trace(
        session_id: str,
        format: Annotated[Literal["json", "html"], Query()] = "json",
    ) -> HTMLResponse | dict[str, Any]:
        records = await runtime.trace_records(session_id)
        if format == "html":
            return HTMLResponse(render_trace_html(records))
        return {
            "summary": summarize_trace(records).model_dump(mode="json"),
            "records": [r.model_dump(mode="json") for r in records],
        }

    return app
