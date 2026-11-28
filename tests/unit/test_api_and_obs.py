import asyncio
import json
import statistics
import time

import httpx
import pytest
from typer.testing import CliRunner

from aegis_harness.api.server import create_app
from aegis_harness.cli import app as cli_app
from aegis_harness.core.events import EventBus
from aegis_harness.core.graph import open_harness
from aegis_harness.core.loop import ModelDelta
from aegis_harness.core.types import Phase, RunStatus, TokenUsage, digest
from aegis_harness.observability.html_viewer import export_trace_html, render_trace_html
from aegis_harness.observability.tracer import (
    LangfuseConfig,
    LangfuseExporter,
    TrajectoryTracer,
    load_trace,
    summarize_trace,
)
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.seed_db import connect, seed_database
from demos.enterprise_ops.tools import build_registry


async def test_trajectory_tracer_and_html_viewer_with_xss_escaping(tmp_path):
    database = tmp_path / "business.db"
    checkpoint = tmp_path / "checkpoint.db"
    trace_dir = tmp_path / "traces"

    class TelemetryMock(InventoryMock):
        async def stream(self, phase, messages, tools):
            async for delta in super().stream(phase, messages, tools):
                yield delta
            if phase == Phase.INVESTIGATE:
                yield ModelDelta(
                    usage=TokenUsage(
                        prompt_tokens=400,
                        completion_tokens=40,
                        total_tokens=440,
                        prompt_cache_hit_tokens=300,
                        prompt_cache_miss_tokens=100,
                        model="deepseek-chat",
                        latency_ms=42.5,
                        ttft_ms=11.0,
                    )
                )

    bus = EventBus()
    tracer = TrajectoryTracer(trace_dir)
    from datetime import UTC, datetime, timedelta

    from aegis_harness.core.types import ApprovalToken, TaskSpec

    task = TaskSpec(
        session_id="obs-<script>alert(1)</script>",
        objective="Check negative inventory.",
        target_db_fingerprint=seed_database(database),
    )

    async with tracer.capture(bus):
        async with open_harness(checkpoint, TelemetryMock(), build_registry(database), events=bus) as h:
            waiting = await h.start(task)
            done = await h.resume(
                task.session_id,
                ApprovalToken(
                    plan_hash=waiting["plan_hash"],
                    approver="ops",
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                ),
            )
            assert done["status"] == RunStatus.DONE

    trace_path = tracer.trace_path(task.session_id)
    assert trace_path is not None and trace_path.is_file()
    records = load_trace(trace_path)
    summary = summarize_trace(records)
    assert summary.status == "DONE"
    assert summary.wal_events >= 2
    assert summary.prompt_cache_hit_tokens == 900
    assert summary.cache_hit_rate == pytest.approx(0.75)

    html_path = export_trace_html(trace_path)
    rendered = render_trace_html(records)
    assert html_path.is_file()
    assert "KV-Cache Hit Rate" in rendered
    assert "<script>alert(1)</script>" not in rendered
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in rendered


async def test_langfuse_exporter_disabled_and_enabled_mock(tmp_path):
    disabled = LangfuseExporter(LangfuseConfig())
    assert not disabled.config.enabled
    assert await disabled.export([]) is False
    await disabled.aclose()

    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(207, json={"successes": []})
        return httpx.Response(500, text="server error")

    bus = EventBus()
    tracer = TrajectoryTracer(tmp_path / "traces")
    async with tracer.capture(bus):
        await bus.emit("lf-1", Phase.INVESTIGATE, "phase.enter")
        await bus.emit(
            "lf-1",
            Phase.INVESTIGATE,
            "llm.usage",
            prompt_tokens=100,
            completion_tokens=20,
            total_tokens=120,
            model="deepseek-chat",
        )
    records = tracer.records("lf-1")

    exporter = LangfuseExporter(
        LangfuseConfig(public_key="pk-test", secret_key="sk-test", host="https://lf.local"),
        transport=httpx.MockTransport(handler),
    )
    try:
        assert await exporter.export(records) is True
        assert await exporter.export(records) is False  # HTTP 500 is non-fatal
    finally:
        await exporter.aclose()

    assert len(requests) == 2
    assert str(requests[0].url) == "https://lf.local/api/public/ingestion"
    assert requests[0].headers["authorization"].startswith("Basic ")
    body = json.loads(requests[0].content)
    types = [item["type"] for item in body["batch"]]
    assert types == ["trace-create", "span-create", "generation-create"]


async def test_fastapi_sse_approval_revision_and_trace_endpoints(tmp_path):
    app = create_app(tmp_path / "api-work")
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = await client.get("/health")
            assert health.status_code == 200 and health.json()["status"] == "ok"

            created = await client.post("/sessions", json={"session_id": "api-s1"})
            assert created.status_code == 202

            seen_events: list[str] = []
            async with client.stream(
                "GET", "/sessions/api-s1/events", params={"until_pause": "true"}
            ) as stream:
                assert stream.status_code == 200
                async for line in stream.aiter_lines():
                    if line.startswith("event:"):
                        seen_events.append(line.split(":", 1)[1].strip())

            assert seen_events[0] == "stream.connected"
            assert "approval.requested" in seen_events

            paused = (await client.get("/sessions/api-s1")).json()
            assert paused["status"] == RunStatus.AWAITING_APPROVAL

            # Revision feedback loops back to INVESTIGATE -> PROPOSE_DRY_RUN -> AWAITING_APPROVAL
            revised = await client.post(
                "/sessions/api-s1/approve", json={"feedback": "Double check SKU-100."}
            )
            assert revised.status_code == 200
            assert revised.json()["status"] == RunStatus.AWAITING_APPROVAL

            # Invalid plan hash triggers HARD_REJECT without mutating DB
            created_bad = await client.post("/sessions", json={"session_id": "api-bad"})
            assert created_bad.status_code == 202
            async with client.stream(
                "GET", "/sessions/api-bad/events", params={"until_pause": "true"}
            ) as stream:
                async for _ in stream.aiter_lines():
                    pass
            rejected = await client.post(
                "/sessions/api-bad/approve", json={"plan_hash": digest("tampered")}
            )
            assert rejected.status_code == 200
            assert rejected.json()["status"] == RunStatus.HARD_REJECT

            # Approve valid plan hash on api-s1
            approved = await client.post(
                "/sessions/api-s1/approve", json={"plan_hash": revised.json()["plan_hash"]}
            )
            assert approved.status_code == 200
            assert approved.json()["status"] == RunStatus.DONE

            trace_json = await client.get("/sessions/api-s1/trace")
            assert trace_json.status_code == 200
            assert trace_json.json()["summary"]["status"] == "DONE"

            trace_html = await client.get("/sessions/api-s1/trace", params={"format": "html"})
            assert trace_html.status_code == 200
            assert "<!DOCTYPE html>" in trace_html.text

            with connect(tmp_path / "api-work" / "enterprise.db") as db:
                qty = db.execute("SELECT quantity FROM inventory WHERE sku='SKU-100'").fetchone()[0]
                assert qty == 0


async def test_sse_latency_fifty_requests_under_slow_tool_chain(tmp_path):
    class SlowMock(InventoryMock):
        async def stream(self, phase, messages, tools):
            await asyncio.sleep(0.25)
            async for delta in super().stream(phase, messages, tools):
                yield delta

    app = create_app(tmp_path / "sse-bench", model_factory=SlowMock)
    ttfts_ms: list[float] = []
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for i in range(50):
                sid = f"sse-lat-{i}"
                t0 = time.perf_counter()
                res = await client.post("/sessions", json={"session_id": sid})
                assert res.status_code == 202
                async with client.stream(
                    "GET", f"/sessions/{sid}/events", params={"follow": "false"}
                ) as stream:
                    assert stream.status_code == 200
                    async for line in stream.aiter_lines():
                        if line.startswith("event:"):
                            ttfts_ms.append((time.perf_counter() - t0) * 1000.0)
                            break

    assert len(ttfts_ms) == 50
    mean_ms = statistics.fmean(ttfts_ms)
    p95_ms = sorted(ttfts_ms)[int(0.95 * len(ttfts_ms)) - 1]
    print(f"SSE TTFT (50 requests, slow 250ms model): mean={mean_ms:.2f}ms p95={p95_ms:.2f}ms")
    assert mean_ms < 50.0
    assert p95_ms < 50.0


def test_cli_demo_approve_and_trace_end_to_end(tmp_path):
    runner = CliRunner()
    workdir = tmp_path / "cli-work"
    html_out = tmp_path / "cli-trace.html"

    started = runner.invoke(
        cli_app,
        ["demo", "--workdir", str(workdir), "--session", "cli-1", "--json"],
    )
    assert started.exit_code == 0, started.output
    start_payload = json.loads(started.stdout)
    assert start_payload["status"] == RunStatus.AWAITING_APPROVAL

    approved = runner.invoke(
        cli_app,
        [
            "approve",
            start_payload["plan_hash"],
            "--workdir",
            str(workdir),
            "--session",
            "cli-1",
            "--approver",
            "cli-tester",
            "--trace-html",
            str(html_out),
            "--json",
        ],
    )
    assert approved.exit_code == 0, approved.output
    done_payload = json.loads(approved.stdout)
    assert done_payload["status"] == RunStatus.DONE
    assert html_out.is_file()

    trace_file = workdir / "traces" / "cli-1.jsonl"
    assert trace_file.is_file()
    traced = runner.invoke(cli_app, ["trace", str(trace_file), "--html", str(tmp_path / "out.html")])
    assert traced.exit_code == 0, traced.output
    assert (tmp_path / "out.html").is_file()
