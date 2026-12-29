"""OTel-semantic JSONL trajectory tracer and lightweight optional Langfuse exporter."""

from __future__ import annotations

import asyncio
import base64
import os
import re
import threading
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Self, cast
from uuid import uuid4

import httpx
from pydantic import AwareDatetime, Field, JsonValue

from aegis_harness.core.events import Event, EventBus
from aegis_harness.core.types import Contract, NonEmpty, Phase, canonical_json, digest


def _safe_session_filename(session_id: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "_", session_id).strip("._")
    return cleaned or "session"


def _append_line(path: Path, line: str, lock: threading.Lock) -> None:
    with lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()


class TraceRecord(Contract):
    trace_id: NonEmpty
    span_id: NonEmpty
    parent_span_id: str | None = None
    session_id: NonEmpty
    phase: Phase
    name: NonEmpty
    kind: Literal["span", "event", "generation"] = "event"
    timestamp: AwareDatetime
    duration_ms: float | None = Field(default=None, ge=0)
    attributes: dict[str, JsonValue] = Field(default_factory=dict)


class TraceSummary(Contract):
    session_id: NonEmpty
    trace_id: NonEmpty
    status: str
    event_count: int = Field(ge=0)
    phases: list[str]
    turns: int = Field(ge=0)
    tool_calls: int = Field(ge=0)
    compactions: int = Field(ge=0)
    wal_events: int = Field(ge=0)
    security_audits: int = Field(ge=0)
    prompt_tokens: int = Field(ge=0)
    completion_tokens: int = Field(ge=0)
    prompt_cache_hit_tokens: int = Field(ge=0)
    prompt_cache_miss_tokens: int = Field(ge=0)
    cache_hit_rate: float = Field(ge=0.0)
    total_duration_ms: float = Field(ge=0.0)


class LangfuseConfig(Contract):
    public_key: str = ""
    secret_key: str = ""
    host: NonEmpty = "https://cloud.langfuse.com"

    @property
    def enabled(self) -> bool:
        return bool(self.public_key and self.secret_key)

    @classmethod
    def from_env(cls) -> Self:
        return cls(
            public_key=os.environ.get("LANGFUSE_PUBLIC_KEY", ""),
            secret_key=os.environ.get("LANGFUSE_SECRET_KEY", ""),
            host=os.environ.get("LANGFUSE_HOST", "https://cloud.langfuse.com").rstrip("/"),
        )


class LangfuseExporter:
    """Zero-SDK async batch exporter targeting Langfuse's public ingestion HTTP API."""

    def __init__(
        self,
        config: LangfuseConfig | None = None,
        *,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config or LangfuseConfig.from_env()
        self._owns_client = client is None
        self._client = client
        # Offline demos should not require an HTTP client or proxy configuration.
        if self.config.enabled and client is None:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(10.0), transport=transport)

    async def aclose(self) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()

    def _auth_header(self) -> str:
        raw = f"{self.config.public_key}:{self.config.secret_key}".encode()
        return "Basic " + base64.b64encode(raw).decode("ascii")

    def build_batch(self, records: Sequence[TraceRecord]) -> list[dict[str, Any]]:
        if not records:
            return []
        first = records[0]
        batch: list[dict[str, Any]] = [
            {
                "id": uuid4().hex,
                "type": "trace-create",
                "timestamp": first.timestamp.isoformat(),
                "body": {
                    "id": first.trace_id,
                    "sessionId": first.session_id,
                    "name": f"aegis-harness:{first.session_id}",
                    "metadata": {"service": "aegis-harness"},
                },
            }
        ]
        for rec in records:
            event_type = {
                "generation": "generation-create",
                "span": "span-create",
                "event": "event-create",
            }[rec.kind]
            body: dict[str, Any] = {
                "id": rec.span_id,
                "traceId": rec.trace_id,
                "name": rec.name,
                "startTime": rec.timestamp.isoformat(),
                "metadata": {"phase": rec.phase.value, **rec.attributes},
            }
            if rec.parent_span_id is not None:
                body["parentObservationId"] = rec.parent_span_id
            if rec.kind == "generation":
                body["model"] = rec.attributes.get("model", "deepseek-chat")
                body["usage"] = {
                    "input": int(rec.attributes.get("prompt_tokens") or 0),  # type: ignore[arg-type]
                    "output": int(rec.attributes.get("completion_tokens") or 0),  # type: ignore[arg-type]
                    "total": int(rec.attributes.get("total_tokens") or 0),  # type: ignore[arg-type]
                }
            batch.append(
                {
                    "id": uuid4().hex,
                    "type": event_type,
                    "timestamp": rec.timestamp.isoformat(),
                    "body": body,
                }
            )
        return batch

    async def export(self, records: Sequence[TraceRecord]) -> bool:
        if not self.config.enabled or not records or self._client is None:
            return False
        url = f"{self.config.host.rstrip('/')}/api/public/ingestion"
        headers = {"Authorization": self._auth_header(), "Content-Type": "application/json"}
        try:
            response = await self._client.post(
                url, headers=headers, json={"batch": self.build_batch(records)}
            )
            return 200 <= response.status_code < 300
        except (httpx.HTTPError, OSError):
            return False


class TrajectoryTracer:
    """Captures EventBus lifecycle events into OTel-semantic JSONL trajectories."""

    def __init__(
        self, trace_dir: Path | None = None, *, exporter: LangfuseExporter | None = None
    ) -> None:
        self.trace_dir = trace_dir
        self.exporter = exporter
        self._records: dict[str, list[TraceRecord]] = {}
        self._exported_counts: dict[str, int] = {}
        self._phase_spans: dict[str, tuple[str, datetime]] = {}
        self._turn_spans: dict[str, tuple[str, datetime]] = {}
        self._tool_spans: dict[tuple[str, str], tuple[str, datetime]] = {}
        self._file_lock = threading.Lock()

    @staticmethod
    def trace_id_for(session_id: str) -> str:
        return digest(["aegis-trace", session_id])[:32]

    def trace_path(self, session_id: str) -> Path | None:
        if self.trace_dir is None:
            return None
        return self.trace_dir / f"{_safe_session_filename(session_id)}.jsonl"

    def records(self, session_id: str) -> list[TraceRecord]:
        return list(self._records.get(session_id, ()))

    async def record(self, event: Event) -> TraceRecord:
        session = event.session_id
        records = self._records.setdefault(session, [])
        trace_id = self.trace_id_for(session)
        span_id = digest([trace_id, len(records), event.name, event.timestamp.isoformat()])[:16]
        parent_span_id: str | None = None
        duration_ms: float | None = None
        kind: Literal["span", "event", "generation"] = "event"

        if event.name == "phase.enter":
            self._phase_spans[session] = (span_id, event.timestamp)
            kind = "span"
        else:
            phase_span = self._phase_spans.get(session)
            if phase_span is not None:
                parent_span_id = phase_span[0]

        if event.name == "turn.start":
            self._turn_spans[session] = (span_id, event.timestamp)
            kind = "span"
        elif event.name == "turn.end":
            started = self._turn_spans.pop(session, None)
            if started is not None:
                duration_ms = max(0.0, (event.timestamp - started[1]).total_seconds() * 1000.0)
            kind = "span"
        elif event.name == "tool.start":
            call_key = (session, str(event.data.get("call_id") or event.data.get("tool") or ""))
            self._tool_spans[call_key] = (span_id, event.timestamp)
            if session in self._turn_spans:
                parent_span_id = self._turn_spans[session][0]
            kind = "span"
        elif event.name == "tool.end":
            call_key = (session, str(event.data.get("call_id") or event.data.get("tool") or ""))
            started = self._tool_spans.pop(call_key, None)
            raw_dur = event.data.get("duration_ms")
            if isinstance(raw_dur, (int, float)):
                duration_ms = float(raw_dur)
            elif started is not None:
                duration_ms = max(0.0, (event.timestamp - started[1]).total_seconds() * 1000.0)
            if session in self._turn_spans:
                parent_span_id = self._turn_spans[session][0]
            kind = "span"
        elif event.name == "llm.usage":
            kind = "generation"
            if session in self._turn_spans:
                parent_span_id = self._turn_spans[session][0]
            raw_latency = event.data.get("latency_ms")
            if isinstance(raw_latency, (int, float)):
                duration_ms = float(raw_latency)
        elif event.name == "wal.committed":
            kind = "span"

        record = TraceRecord(
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=parent_span_id,
            session_id=session,
            phase=event.phase,
            name=event.name,
            kind=kind,
            timestamp=event.timestamp,
            duration_ms=round(duration_ms, 2) if duration_ms is not None else None,
            attributes=dict(event.data),
        )
        records.append(record)
        path = self.trace_path(session)
        if path is not None:
            await asyncio.to_thread(
                _append_line,
                path,
                canonical_json(record.model_dump(mode="json")),
                self._file_lock,
            )
        return record

    async def flush(self, session_id: str | None = None) -> None:
        if self.exporter is None or not self.exporter.config.enabled:
            return
        targets = [session_id] if session_id is not None else list(self._records)
        for sid in targets:
            all_records = self._records.get(sid, ())
            sent = self._exported_counts.get(sid, 0)
            pending = all_records[sent:]
            if pending and await self.exporter.export(pending):
                self._exported_counts[sid] = len(all_records)

    @asynccontextmanager
    async def capture(self, bus: EventBus, session_id: str | None = None) -> AsyncIterator[None]:
        sentinel = object()
        with bus.subscribe(session_id) as queue:

            async def _pump() -> None:
                while True:
                    item: object = await queue.get()
                    if item is sentinel:
                        return
                    await self.record(cast(Event, item))

            task = asyncio.create_task(_pump())
            try:
                yield
            finally:
                cast(asyncio.Queue[Any], queue).put_nowait(sentinel)
                await task
                await self.flush(session_id)


def _read_lines(path: Path) -> list[str]:
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def load_trace(path: Path) -> list[TraceRecord]:
    return [TraceRecord.model_validate_json(line) for line in _read_lines(path)]


def summarize_trace(records: Sequence[TraceRecord]) -> TraceSummary:
    if not records:
        raise ValueError("cannot summarize an empty trace")
    session_id = records[0].session_id
    trace_id = records[0].trace_id
    phases: list[str] = []
    seen_phases: set[str] = set()
    turns = 0
    tool_calls = 0
    compactions = 0
    wal_events = 0
    security_audits = 0
    prompt_tokens = 0
    completion_tokens = 0
    cache_hits = 0
    cache_misses = 0
    status = "RUNNING"

    for rec in records:
        if rec.phase.value not in seen_phases:
            seen_phases.add(rec.phase.value)
            phases.append(rec.phase.value)
        if rec.name == "turn.end":
            turns += 1
        elif rec.name == "tool.end":
            tool_calls += 1
        elif rec.name == "context.compacted":
            compactions += 1
        elif rec.name.startswith("wal."):
            wal_events += 1
        elif rec.name == "security.audit":
            security_audits += 1
            status = "HARD_REJECT"
        elif rec.name == "approval.requested":
            status = "AWAITING_APPROVAL"
        elif rec.name == "demo.interrupted":
            status = "INTERRUPTED"
        elif rec.name == "run.done":
            status = "DONE"
        elif rec.name == "run.stopped":
            status = "STOPPED"
        elif rec.name == "llm.usage":
            prompt_tokens += int(rec.attributes.get("prompt_tokens") or 0)  # type: ignore[arg-type]
            completion_tokens += int(rec.attributes.get("completion_tokens") or 0)  # type: ignore[arg-type]
            cache_hits += int(rec.attributes.get("prompt_cache_hit_tokens") or 0)  # type: ignore[arg-type]
            cache_misses += int(rec.attributes.get("prompt_cache_miss_tokens") or 0)  # type: ignore[arg-type]

    duration_ms = max(0.0, (records[-1].timestamp - records[0].timestamp).total_seconds() * 1000.0)
    hit_rate = (cache_hits / prompt_tokens) if prompt_tokens > 0 else 0.0
    return TraceSummary(
        session_id=session_id,
        trace_id=trace_id,
        status=status,
        event_count=len(records),
        phases=phases,
        turns=turns,
        tool_calls=tool_calls,
        compactions=compactions,
        wal_events=wal_events,
        security_audits=security_audits,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        prompt_cache_hit_tokens=cache_hits,
        prompt_cache_miss_tokens=cache_misses,
        cache_hit_rate=round(hit_rate, 4),
        total_duration_ms=round(duration_ms, 2),
    )
