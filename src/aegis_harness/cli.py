"""Rich + Typer CLI entry point (`aegis`) for AegisHarness."""

from __future__ import annotations

import asyncio
import getpass
import json
import os
import webbrowser
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Literal

import typer
import uvicorn
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from aegis_harness.api.server import create_app
from aegis_harness.core.events import EventBus
from aegis_harness.core.graph import RunState, open_harness
from aegis_harness.core.loop import StreamingModel
from aegis_harness.core.types import ApprovalToken, RevisionRequest, RunStatus, TaskSpec
from aegis_harness.observability.html_viewer import export_trace_html
from aegis_harness.observability.tracer import TrajectoryTracer, load_trace, summarize_trace
from aegis_harness.reliability.llm_gateway import GatewayConfig, LLMGateway
from aegis_harness.tools.mcp_adapter import MCPToolAdapter, runbook_server_config
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.scenarios import prepare_scenario
from demos.enterprise_ops.tools import build_registry

app = typer.Typer(
    name="aegis",
    help="Crash-safe, approval-bound Python Agent Harness CLI.",
    no_args_is_help=True,
)
console = Console()


def _sanitized(session_id: str, state: RunState) -> dict[str, Any]:
    return {
        "session_id": session_id,
        **{
            key: value
            for key, value in state.items()
            if key not in ("findings", "task", "history", "memory_snapshot")
        },
    }


async def _run_session(
    *,
    action: Literal["start", "approve", "revise", "recover"],
    workdir: Path,
    session: str,
    scenario: str = "negative_inventory",
    plan_hash: str | None = None,
    feedback: str | None = None,
    approver: str = "operator",
    model_mode: Literal["mock", "deepseek"] = "mock",
    with_mcp: bool = False,
    trace_html: Path | None = None,
) -> tuple[dict[str, Any], Path | None]:
    database = workdir / "enterprise.db"
    checkpoint = workdir / "checkpoints.db"
    trace_dir = workdir / "traces"
    if action != "start" and not (database.is_file() and checkpoint.is_file()):
        raise typer.BadParameter(f"no saved session found in {workdir}")
    await asyncio.to_thread(workdir.mkdir, parents=True, exist_ok=True)

    bus = EventBus()
    tracer = TrajectoryTracer(trace_dir)
    async with AsyncExitStack() as stack:
        model: StreamingModel
        if model_mode == "deepseek":
            cfg = GatewayConfig.from_env()
            if not cfg.api_key:
                raise typer.BadParameter("DEEPSEEK_API_KEY or OPENAI_API_KEY must be set")
            model = await stack.enter_async_context(LLMGateway(cfg))
        else:
            model = InventoryMock()

        registry = build_registry(database)
        if with_mcp:
            adapter = await stack.enter_async_context(MCPToolAdapter(runbook_server_config()))
            adapter.register_into(registry)

        harness = await stack.enter_async_context(
            open_harness(checkpoint, model, registry, events=bus)
        )
        await stack.enter_async_context(tracer.capture(bus))

        if action == "recover":
            state = await harness.recover(session)
        elif action == "approve":
            assert plan_hash is not None
            token = ApprovalToken(
                plan_hash=plan_hash,
                approver=approver,
                expires_at=datetime.now(UTC) + timedelta(minutes=10),
            )
            state = await harness.resume(session, token)
        elif action == "revise":
            assert feedback is not None
            state = await harness.resume(session, RevisionRequest(feedback=feedback))
        else:
            existing = await harness.state(session)
            if existing:
                state = existing
            else:
                fp, objective = await asyncio.to_thread(prepare_scenario, database, scenario)
                state = await harness.start(
                    TaskSpec(session_id=session, objective=objective, target_db_fingerprint=fp)
                )

    trace_path = tracer.trace_path(session)
    html_out: Path | None = None
    if trace_html is not None and trace_path is not None and trace_path.is_file():
        html_out = export_trace_html(trace_path, trace_html)
    return _sanitized(session, state), html_out


def _render_report(report: dict[str, Any], html_out: Path | None) -> None:
    status = str(report.get("status", "UNKNOWN"))
    console.print(
        Panel(
            f"[bold]Session:[/bold] {report['session_id']}\n"
            f"[bold]Status:[/bold] {status}\n"
            f"[bold]Plan Hash:[/bold] {report.get('plan_hash') or '-'}",
            title="AegisHarness",
        )
    )
    summaries = report.get("summaries") or []
    if summaries:
        table = Table(title="Dry-Run Summaries")
        table.add_column("Step", style="cyan")
        table.add_column("Summary")
        for idx, item in enumerate(summaries):
            table.add_row(str(idx), json.dumps(item, ensure_ascii=False))
        console.print(table)
    if report.get("results"):
        console.print("[bold green]Commit Results:[/bold green]", report["results"])
    if report.get("health"):
        console.print("[bold]Health Check:[/bold]", report["health"])
    if html_out is not None:
        console.print(f"[cyan]HTML Trace:[/cyan] {html_out}")


@app.command()
def demo(
    workdir: Annotated[Path, typer.Option("--workdir", help="State directory")] = Path(".aegis-demo"),
    session: Annotated[str, typer.Option("--session", help="Session ID")] = "inventory-demo",
    scenario: Annotated[str, typer.Option("--scenario", help="Scenario preset")] = "negative_inventory",
    model_mode: Annotated[Literal["mock", "deepseek"], typer.Option("--model-mode")] = "mock",
    with_mcp: Annotated[bool, typer.Option("--with-mcp", help="Mount stdio MCP runbook server")] = False,
    trace_html: Annotated[Path | None, typer.Option("--trace-html", help="Export HTML trace")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON output")] = False,
) -> None:
    """Run or inspect an enterprise operations incident up to the approval checkpoint."""
    report, html_out = asyncio.run(
        _run_session(
            action="start",
            workdir=workdir,
            session=session,
            scenario=scenario,
            model_mode=model_mode,
            with_mcp=with_mcp,
            trace_html=trace_html,
        )
    )
    if as_json:
        typer.echo(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        _render_report(report, html_out)
    if report["status"] not in (RunStatus.AWAITING_APPROVAL, RunStatus.DONE):
        raise typer.Exit(code=1)


@app.command()
def approve(
    plan_hash: Annotated[str | None, typer.Argument(help="Approved SHA-256 plan_hash")] = None,
    workdir: Annotated[Path, typer.Option("--workdir")] = Path(".aegis-demo"),
    session: Annotated[str, typer.Option("--session")] = "inventory-demo",
    approver: Annotated[str, typer.Option("--approver")] = "",
    feedback: Annotated[str | None, typer.Option("--feedback", help="Request revision instead")] = None,
    model_mode: Annotated[Literal["mock", "deepseek"], typer.Option("--model-mode")] = "mock",
    with_mcp: Annotated[bool, typer.Option("--with-mcp")] = False,
    trace_html: Annotated[Path | None, typer.Option("--trace-html")] = None,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Approve a pending plan_hash or submit revision feedback."""
    if (plan_hash is None) == (feedback is None):
        raise typer.BadParameter("provide either PLAN_HASH or --feedback")
    actor = approver or getpass.getuser() or "operator"
    report, html_out = asyncio.run(
        _run_session(
            action="revise" if feedback is not None else "approve",
            workdir=workdir,
            session=session,
            plan_hash=plan_hash,
            feedback=feedback,
            approver=actor,
            model_mode=model_mode,
            with_mcp=with_mcp,
            trace_html=trace_html,
        )
    )
    if as_json:
        typer.echo(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        _render_report(report, html_out)
    if report["status"] not in (RunStatus.AWAITING_APPROVAL, RunStatus.DONE):
        raise typer.Exit(code=1)


@app.command()
def recover(
    workdir: Annotated[Path, typer.Option("--workdir")] = Path(".aegis-demo"),
    session: Annotated[str, typer.Option("--session")] = "inventory-demo",
    model_mode: Annotated[Literal["mock", "deepseek"], typer.Option("--model-mode")] = "mock",
    with_mcp: Annotated[bool, typer.Option("--with-mcp")] = False,
    trace_html: Annotated[Path | None, typer.Option("--trace-html")] = None,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Recover an interrupted approved session from its LangGraph & SQLite WAL checkpoints."""
    report, html_out = asyncio.run(
        _run_session(
            action="recover",
            workdir=workdir,
            session=session,
            model_mode=model_mode,
            with_mcp=with_mcp,
            trace_html=trace_html,
        )
    )
    if as_json:
        typer.echo(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        _render_report(report, html_out)
    if report["status"] != RunStatus.DONE:
        raise typer.Exit(code=1)


@app.command()
def serve(
    host: Annotated[str, typer.Option("--host")] = "127.0.0.1",
    port: Annotated[int, typer.Option("--port")] = 8000,
    workdir: Annotated[Path, typer.Option("--workdir")] = Path(".aegis-demo"),
    model_mode: Annotated[Literal["mock", "deepseek"], typer.Option("--model-mode")] = "mock",
    with_mcp: Annotated[bool, typer.Option("--with-mcp")] = False,
) -> None:
    """Start the web console at /, API documentation at /docs, and SSE streaming."""
    fastapi_app = create_app(workdir, model_mode=model_mode, with_mcp=with_mcp)
    uvicorn.run(fastapi_app, host=host, port=port)


@app.command()
def trace(
    trace_file: Annotated[Path, typer.Argument(exists=True, dir_okay=False)],
    html: Annotated[Path | None, typer.Option("--html", help="Output HTML path")] = None,
    open_browser: Annotated[bool, typer.Option("--open", help="Open HTML in browser")] = False,
) -> None:
    """Inspect a JSONL trajectory file and export a single-file interactive HTML waterfall."""
    records = load_trace(trace_file)
    summary = summarize_trace(records)
    out = export_trace_html(trace_file, html)
    table = Table(title=f"Trace Summary: {summary.session_id}")
    table.add_column("Metric", style="cyan")
    table.add_column("Value")
    table.add_row("Status", summary.status)
    table.add_row("Events", str(summary.event_count))
    table.add_row("Phases", " -> ".join(summary.phases))
    table.add_row("Turns / Tools", f"{summary.turns} / {summary.tool_calls}")
    table.add_row("WAL / Security", f"{summary.wal_events} / {summary.security_audits}")
    table.add_row(
        "Tokens (Prompt / Completion)",
        f"{summary.prompt_tokens} / {summary.completion_tokens}",
    )
    table.add_row("KV-Cache Hit Rate", f"{summary.cache_hit_rate * 100:.1f}%")
    table.add_row("Duration", f"{summary.total_duration_ms:.2f} ms")
    table.add_row("HTML Waterfall", str(out))
    console.print(table)
    if open_browser:
        webbrowser.open(out.resolve().as_uri())


@app.command(name="eval")
def eval_cmd(
    mode: Annotated[Literal["fixture", "live"], typer.Option("--mode")] = "fixture",
    category: Annotated[str | None, typer.Option("--category")] = None,
    limit: Annotated[int | None, typer.Option("--limit")] = None,
    report: Annotated[Path | None, typer.Option("--report")] = None,
    min_pass_rate: Annotated[float, typer.Option("--min-pass-rate")] = 1.0,
) -> None:
    """Run the 40-case fault-injection evaluation harness."""
    from evals.runner import main as eval_main

    argv: list[str] = ["--mode", mode, "--min-pass-rate", str(min_pass_rate)]
    if category is not None:
        argv.extend(["--category", category])
    if limit is not None:
        argv.extend(["--limit", str(limit)])
    if report is not None:
        argv.extend(["--report", str(report)])
    raise SystemExit(eval_main(argv))


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUTF8", "1")
    app()
