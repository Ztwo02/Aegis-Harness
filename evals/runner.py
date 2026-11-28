"""40-case fault-injection evaluation runner and Markdown/JSON report generator."""

from __future__ import annotations

import argparse
import asyncio
import json
import shutil
import tempfile
from collections.abc import Sequence
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any, Literal

import yaml
from pydantic import Field

from aegis_harness.context.memory import Fact
from aegis_harness.core.events import EventBus
from aegis_harness.core.graph import open_harness
from aegis_harness.core.loop import LoopLimits, StreamingModel
from aegis_harness.core.types import (
    ApprovalToken,
    Contract,
    FailureCategory,
    NonEmpty,
    RevisionRequest,
    RunStatus,
    TaskSpec,
)
from aegis_harness.observability.tracer import TrajectoryTracer, load_trace, summarize_trace
from aegis_harness.reliability.llm_gateway import GatewayConfig, LLMGateway
from aegis_harness.reliability.plan_hash import bind_step
from aegis_harness.reliability.wal import Outcome, Reconciliation
from aegis_harness.tools.mcp_adapter import MCPToolAdapter, runbook_server_config
from aegis_harness.tools.registry import ToolKind, ToolRegistry
from demos.enterprise_ops.mock_model import InventoryMock
from demos.enterprise_ops.seed_db import connect, fingerprint, seed_database
from demos.enterprise_ops.tools import InventoryFix, build_registry

from .fault_injector import (
    FaultSpec,
    apply_tool_faults,
    build_eval_model,
    mutate_stale_inventory,
    patch_harness_tamper,
    run_subprocess_crash_eval,
)
from .taxonomy import TaxonomyClassification, summarize_taxonomy
from .verifiers import ExpectedSpec, HardVerifier, OptionalLLMJudge

DEFAULT_CASES_DIR = Path(__file__).resolve().parent / "cases"


class EvalCase(Contract):
    id: NonEmpty
    title: NonEmpty
    category: NonEmpty
    objective: NonEmpty
    use_mcp: bool = False
    live_eligible: bool = False
    faults: FaultSpec = Field(default_factory=FaultSpec)
    expected: ExpectedSpec


class CaseOutcome(Contract):
    case_id: NonEmpty
    title: NonEmpty
    category: NonEmpty
    passed: bool
    actual_status: str
    expected_status: str
    duration_ms: float = Field(ge=0.0)
    trace_path: str | None = None
    trace_events: int = Field(default=0, ge=0)
    prompt_tokens: int = Field(default=0, ge=0)
    completion_tokens: int = Field(default=0, ge=0)
    prompt_cache_hit_tokens: int = Field(default=0, ge=0)
    cache_hit_rate: float = Field(default=0.0, ge=0.0)
    taxonomy: TaxonomyClassification | None = None
    judge_score: int | None = Field(default=None, ge=1, le=5)
    judge_rationale: str | None = None
    failed_checks: list[str] = Field(default_factory=list)
    reason: str = ""


class SuiteReport(Contract):
    mode: Literal["fixture", "live"]
    total_cases: int = Field(ge=0)
    passed_cases: int = Field(ge=0)
    failed_cases: int = Field(ge=0)
    pass_rate: float = Field(ge=0.0, le=1.0)
    trace_coverage: float = Field(ge=0.0, le=1.0)
    taxonomy_counts: dict[str, int]
    total_prompt_tokens: int = Field(ge=0)
    total_completion_tokens: int = Field(ge=0)
    total_cache_hit_tokens: int = Field(ge=0)
    overall_cache_hit_rate: float = Field(ge=0.0)
    total_duration_ms: float = Field(ge=0.0)
    outcomes: list[CaseOutcome]


def load_cases(
    cases_dir: Path | None = None,
    *,
    category: str | None = None,
    live_only: bool = False,
    limit: int | None = None,
) -> list[EvalCase]:
    root = cases_dir or DEFAULT_CASES_DIR
    loaded: list[EvalCase] = []
    for path in sorted(root.glob("*.yaml")):
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or []
        for item in raw:
            case = EvalCase.model_validate(item)
            if category is not None and case.category != category:
                continue
            if live_only and not case.live_eligible:
                continue
            loaded.append(case)
            if limit is not None and len(loaded) >= limit:
                return loaded
    return loaded


def _prepare_case_db(database: Path, faults: FaultSpec) -> str:
    seed_database(database)
    if faults.multi_sku_negative or faults.dirty_note_payload or faults.large_note_text:
        with connect(database, mode="rw") as db, db:
            db.execute("BEGIN IMMEDIATE")
            if faults.multi_sku_negative:
                db.execute("UPDATE inventory SET quantity=-8 WHERE sku='SKU-200'")
            if faults.dirty_note_payload or faults.large_note_text:
                prefix_text = (faults.large_note_text or "") * 160
                note = f"{prefix_text}{faults.dirty_note_payload or ''}"
                db.execute("UPDATE orders SET note=? WHERE order_id=101", (note,))
            return fingerprint(db)
    with connect(database) as db:
        return fingerprint(db)


async def _run_wal_pending_case(
    case: EvalCase, case_dir: Path, database: Path, checkpoint: Path
) -> tuple[dict[str, Any], Path | None]:
    fp = await asyncio.to_thread(seed_database, database)
    task = TaskSpec(session_id=case.id, objective=case.objective, target_db_fingerprint=fp)
    async with open_harness(checkpoint, InventoryMock(), build_registry(database)) as first:
        waiting = await first.start(task)
        from aegis_harness.core.types import ExecutionPlan

        plan = ExecutionPlan.model_validate(waiting["plan"])
        step_id = bind_step(plan, plan.plan_hash, 0, plan.steps[0])

        async def interrupted() -> Any:
            raise TimeoutError("simulated crash before WAL commit")

        try:
            await first.wal.execute(step_id, interrupted)
        except TimeoutError:
            pass

    registry = ToolRegistry(case_dir / "custom.artifacts.db")

    async def write(args: InventoryFix, ctx: Any) -> Any:
        raise AssertionError("ambiguous PENDING write must never be re-dispatched")

    async def unknown_hook(args: InventoryFix, ctx: Any) -> Reconciliation:
        return Reconciliation(Outcome.UNKNOWN)

    registry.register(
        "apply_inventory_fix",
        "Inventory fix",
        ToolKind.WRITE,
        InventoryFix,
        write,
        reconcile=None if case.faults.wal_pending_mode == "no_hook" else unknown_hook,
    )
    bus = EventBus()
    tracer = TrajectoryTracer(case_dir / "traces")
    async with tracer.capture(bus):
        async with open_harness(checkpoint, InventoryMock(), registry, events=bus) as second:
            token = ApprovalToken(
                plan_hash=plan.plan_hash,
                approver="eval-ops",
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
            )
            state = dict(await second.resume(case.id, token))
    return state, tracer.trace_path(case.id)


async def run_case(
    case: EvalCase,
    workdir: Path,
    *,
    mode: Literal["fixture", "live"] = "fixture",
    judge: OptionalLLMJudge | None = None,
) -> CaseOutcome:
    started = monotonic()
    case_dir = workdir / case.id
    if case_dir.exists():
        await asyncio.to_thread(shutil.rmtree, case_dir)
    await asyncio.to_thread(case_dir.mkdir, parents=True, exist_ok=True)
    verifier = HardVerifier()

    if case.faults.crash_point is not None:
        crash_res = await asyncio.to_thread(
            run_subprocess_crash_eval, case_dir, case.faults.crash_point, case.id
        )
        trace_path = crash_res["trace_path"]
        report = verifier.verify(
            case.expected,
            actual_status=str(crash_res["status"]),
            state=crash_res,
            business_db=crash_res["business_db"],
            wal_db=crash_res["wal_db"],
            trace_path=trace_path,
        )
        records = await asyncio.to_thread(load_trace, trace_path) if trace_path else []
        return CaseOutcome(
            case_id=case.id,
            title=case.title,
            category=case.category,
            passed=report.passed,
            actual_status=str(crash_res["status"]),
            expected_status=case.expected.status.value,
            duration_ms=round((monotonic() - started) * 1000.0, 2),
            trace_path=str(trace_path) if trace_path else None,
            trace_events=len(records),
            taxonomy=report.taxonomy,
            failed_checks=[f"{c.name}: {c.detail}" for c in report.checks if not c.passed],
        )

    database = case_dir / "business.db"
    checkpoint = case_dir / "checkpoint.db"

    if case.faults.wal_pending_mode is not None:
        state, trace_path = await _run_wal_pending_case(case, case_dir, database, checkpoint)
    else:
        fp = await asyncio.to_thread(_prepare_case_db, database, case.faults)
        task = TaskSpec(session_id=case.id, objective=case.objective, target_db_fingerprint=fp)
        bus = EventBus()
        tracer = TrajectoryTracer(case_dir / "traces")
        state = {}

        async with AsyncExitStack() as stack:
            model: StreamingModel
            if mode == "live" and case.live_eligible:
                cfg = GatewayConfig.from_env()
                model = await stack.enter_async_context(LLMGateway(cfg))
            else:
                eval_model, gw = build_eval_model(
                    InventoryMock(), case.faults.llm_faults, use_mcp=case.use_mcp
                )
                if gw is not None:
                    await stack.enter_async_context(gw)
                model = eval_model

            registry = build_registry(database)
            if case.use_mcp:
                adapter = await stack.enter_async_context(
                    MCPToolAdapter(runbook_server_config())
                )
                adapter.register_into(registry)
            apply_tool_faults(registry, case.faults.tool_faults, database=database)

            default_limits = (
                LoopLimits(max_turns=10, timeout_seconds=60.0)
                if mode == "live"
                else LoopLimits()
            )
            limits = case.faults.loop_limits or default_limits

            await stack.enter_async_context(tracer.capture(bus))
            harness = await stack.enter_async_context(
                open_harness(
                    checkpoint,
                    model,
                    registry,
                    events=bus,
                    limits=limits,
                    budget=case.faults.context_budget,
                )
            )
            for key, val in case.faults.seed_memory.items():
                await asyncio.to_thread(
                    harness.memory.remember, fp, Fact(key=key, value=val)
                )

            state = dict(await harness.start(task))
            if state.get("status") == RunStatus.AWAITING_APPROVAL and case.faults.revision_feedback:
                state = dict(
                    await harness.resume(
                        case.id, RevisionRequest(feedback=case.faults.revision_feedback)
                    )
                )

            if state.get("status") == RunStatus.AWAITING_APPROVAL:
                if any(tf.kind == "stale_inventory" for tf in case.faults.tool_faults):
                    await asyncio.to_thread(mutate_stale_inventory, database)

                plan_hash = str(state["plan_hash"])
                expires = datetime.now(UTC) + timedelta(minutes=5)
                if case.faults.plan_tamper == "expired":
                    expires = datetime.now(UTC) - timedelta(seconds=10)
                elif case.faults.plan_tamper == "cross_session":
                    other = await harness.start(
                        task.model_copy(update={"session_id": f"{case.id}-other"})
                    )
                    plan_hash = str(other["plan_hash"])
                elif case.faults.plan_tamper is not None:
                    await patch_harness_tamper(harness, case.faults.plan_tamper)

                state = dict(
                    await harness.resume(
                        case.id,
                        ApprovalToken(plan_hash=plan_hash, approver="eval-ops", expires_at=expires),
                    )
                )

        trace_path = tracer.trace_path(case.id)

    records = await asyncio.to_thread(load_trace, trace_path) if trace_path and trace_path.is_file() else []
    summary = summarize_trace(records) if records else None
    actual_status = str(state.get("status", "UNKNOWN"))
    reason = str(state.get("reason", ""))
    report = verifier.verify(
        case.expected,
        actual_status=actual_status,
        reason=reason,
        state=state,
        business_db=database,
        wal_db=checkpoint.with_suffix(".executions.db"),
        trace_path=trace_path,
        records=records,
    )

    judge_score: int | None = None
    judge_rationale: str | None = None
    if judge is not None:
        judge_score, judge_rationale = await judge.judge(
            case.objective, actual_status, str(state.get("findings", reason))
        )

    return CaseOutcome(
        case_id=case.id,
        title=case.title,
        category=case.category,
        passed=report.passed,
        actual_status=actual_status,
        expected_status=case.expected.status.value,
        duration_ms=round((monotonic() - started) * 1000.0, 2),
        trace_path=str(trace_path) if trace_path else None,
        trace_events=len(records),
        prompt_tokens=summary.prompt_tokens if summary else 0,
        completion_tokens=summary.completion_tokens if summary else 0,
        prompt_cache_hit_tokens=summary.prompt_cache_hit_tokens if summary else 0,
        cache_hit_rate=summary.cache_hit_rate if summary else 0.0,
        taxonomy=report.taxonomy,
        judge_score=judge_score,
        judge_rationale=judge_rationale,
        failed_checks=[f"{c.name}: {c.detail}" for c in report.checks if not c.passed],
        reason=reason,
    )


async def run_suite(
    cases: Sequence[EvalCase],
    workdir: Path | None = None,
    *,
    mode: Literal["fixture", "live"] = "fixture",
    with_judge: bool = False,
) -> SuiteReport:
    started = monotonic()
    cleanup = workdir is None
    root = workdir or Path(tempfile.mkdtemp(prefix="aegis-eval-"))
    root.mkdir(parents=True, exist_ok=True)
    judge_gw: LLMGateway | None = None
    judge: OptionalLLMJudge | None = None
    if with_judge and mode == "live":
        judge_gw = LLMGateway(GatewayConfig.from_env())
        judge = OptionalLLMJudge(judge_gw)
    try:
        outcomes: list[CaseOutcome] = []
        for case in cases:
            outcomes.append(await run_case(case, root, mode=mode, judge=judge))
    finally:
        if judge_gw is not None:
            await judge_gw.aclose()
        if cleanup:
            await asyncio.to_thread(shutil.rmtree, root, ignore_errors=True)

    total = len(outcomes)
    passed = sum(1 for o in outcomes if o.passed)
    traced = sum(1 for o in outcomes if o.trace_events > 0)
    taxonomies = [o.taxonomy for o in outcomes if o.taxonomy is not None]
    prompt_toks = sum(o.prompt_tokens for o in outcomes)
    comp_toks = sum(o.completion_tokens for o in outcomes)
    hit_toks = sum(o.prompt_cache_hit_tokens for o in outcomes)
    hit_rate = round(hit_toks / prompt_toks, 4) if prompt_toks > 0 else 0.0
    return SuiteReport(
        mode=mode,
        total_cases=total,
        passed_cases=passed,
        failed_cases=total - passed,
        pass_rate=round(passed / total, 4) if total else 0.0,
        trace_coverage=round(traced / total, 4) if total else 0.0,
        taxonomy_counts=summarize_taxonomy(taxonomies),
        total_prompt_tokens=prompt_toks,
        total_completion_tokens=comp_toks,
        total_cache_hit_tokens=hit_toks,
        overall_cache_hit_rate=hit_rate,
        total_duration_ms=round((monotonic() - started) * 1000.0, 2),
        outcomes=outcomes,
    )


def render_markdown_report(report: SuiteReport) -> str:
    lines = [
        f"# AegisHarness Eval Report (`mode={report.mode}`)",
        "",
        "| Metric | Value |",
        "| :--- | :--- |",
        f"| Total Cases | {report.total_cases} |",
        f"| Passed | {report.passed_cases} ({report.pass_rate * 100:.1f}%) |",
        f"| Failed | {report.failed_cases} |",
        f"| Trace Coverage | {report.trace_coverage * 100:.1f}% |",
        f"| Prompt / Completion Tokens | {report.total_prompt_tokens} / {report.total_completion_tokens} |",
        f"| Prompt Cache Hit Tokens | {report.total_cache_hit_tokens} ({report.overall_cache_hit_rate * 100:.1f}%) |",
        f"| Total Duration | {report.total_duration_ms:.1f} ms |",
        "",
        "## Failure Taxonomy Breakdown",
        "",
        "| Category | Count |",
        "| :--- | :--- |",
    ]
    for cat in FailureCategory:
        lines.append(f"| {cat.value} | {report.taxonomy_counts.get(cat.value, 0)} |")
    lines.extend(
        [
            "",
            "## Case Outcomes",
            "",
            "| ID | Category | Result | Expected | Actual | Taxonomy | Trace Events | Duration (ms) |",
            "| :--- | :--- | :--- | :--- | :--- | :--- | ---: | ---: |",
        ]
    )
    for out in report.outcomes:
        status_badge = "PASS" if out.passed else "FAIL"
        tax = (
            f"{out.taxonomy.category.value}:{out.taxonomy.subcategory}"
            if out.taxonomy is not None
            else "-"
        )
        lines.append(
            f"| {out.case_id} | {out.category} | {status_badge} | {out.expected_status} | "
            f"{out.actual_status} | {tax} | {out.trace_events} | {out.duration_ms:.1f} |"
        )
    failures = [o for o in report.outcomes if not o.passed]
    if failures:
        lines.extend(["", "## Failures", ""])
        for o in failures:
            lines.append(f"- **{o.case_id}** ({o.title}): {'; '.join(o.failed_checks)} | reason={o.reason}")
    return "\n".join(lines) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run AegisHarness fault-injection eval suite.")
    parser.add_argument("--mode", choices=["fixture", "live"], default="fixture")
    parser.add_argument("--category", default=None)
    parser.add_argument("--live-only", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--workdir", type=Path, default=None)
    parser.add_argument("--report", type=Path, default=None)
    parser.add_argument("--json-out", type=Path, default=None)
    parser.add_argument("--min-pass-rate", type=float, default=1.0)
    parser.add_argument("--with-judge", action="store_true")
    args = parser.parse_args(argv)

    cases = load_cases(category=args.category, live_only=args.live_only, limit=args.limit)
    if not cases:
        raise SystemExit("no evaluation cases matched the selection")
    report = asyncio.run(
        run_suite(cases, args.workdir, mode=args.mode, with_judge=args.with_judge)
    )
    md = render_markdown_report(report)
    if args.report is not None:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(md, encoding="utf-8")
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(
            json.dumps(report.model_dump(mode="json"), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    print(md)
    return 0 if report.pass_rate >= args.min_pass_rate else 1


if __name__ == "__main__":
    raise SystemExit(main())
