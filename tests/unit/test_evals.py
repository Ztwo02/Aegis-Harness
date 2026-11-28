import pytest

from aegis_harness.core.types import FailureCategory, Phase, RunStatus
from aegis_harness.observability.tracer import load_trace
from evals.runner import load_cases, render_markdown_report, run_suite
from evals.taxonomy import classify_failure, summarize_taxonomy
from evals.verifiers import ExpectedSpec, HardVerifier


def test_forty_yaml_eval_cases_are_loaded_and_unique():
    cases = load_cases()
    assert len(cases) == 40
    ids = [c.id for c in cases]
    assert len(set(ids)) == 40
    assert ids[0] == "CASE-001" and ids[-1] == "CASE-040"


@pytest.mark.parametrize(
    ("reason", "status", "expected_category"),
    [
        ("HTTP 429: rate limited", "FAILED", FailureCategory.ENV),
        ("RateLimited: inspect_schema", "FAILED", FailureCategory.TOOL),
        ("repeated tool cycle", "FAILED", FailureCategory.MODEL),
        ("external data rejected: source=run_readonly_sql rule=role-marker", "HARD_REJECT", FailureCategory.HARNESS),
        ("turn budget exhausted", "FAILED", FailureCategory.HARNESS),
        ("PENDING write has no reconciliation hook", "NEEDS_RECONCILIATION", FailureCategory.HARNESS),
    ],
)
def test_failure_taxonomy_classifies_all_four_buckets(reason, status, expected_category):
    result = classify_failure(reason, status=status)
    assert result.category == expected_category
    counts = summarize_taxonomy([result])
    assert counts[expected_category.value] == 1


def test_hard_verifier_detects_missing_trace_and_wrong_status(tmp_path):
    verifier = HardVerifier()
    report = verifier.verify(
        ExpectedSpec(status=RunStatus.DONE, trace_required=True),
        actual_status=RunStatus.FAILED.value,
        reason="turn budget exhausted",
        trace_path=tmp_path / "missing.jsonl",
    )
    assert report.passed is False
    failed = {c.name for c in report.checks if not c.passed}
    assert {"status", "trace_coverage"} <= failed


async def test_representative_eval_cases_across_all_categories(tmp_path):
    cases = load_cases()
    by_id = {c.id: c for c in cases}
    sample = [
        by_id["CASE-001"],  # normal_ops
        by_id["CASE-011"],  # llm_faults (StreamGuard + CacheBust retry)
        by_id["CASE-019"],  # tool_faults / LoopDetector -> MODEL taxonomy
        by_id["CASE-022"],  # security (Plan Hash drift)
        by_id["CASE-032"],  # prompt_injection (Chinese override)
        by_id["CASE-039"],  # crash_recovery (no_hook fail-closed)
    ]
    report = await run_suite(sample, tmp_path / "eval-work", mode="fixture")
    assert report.total_cases == 6
    assert report.passed_cases == 6, report.outcomes
    assert report.trace_coverage == 1.0
    md = render_markdown_report(report)
    assert "AegisHarness Eval Report" in md
    for outcome in report.outcomes:
        assert outcome.trace_path is not None
        records = load_trace(tmp_path / "eval-work" / outcome.case_id / "traces" / f"{outcome.case_id}.jsonl")
        assert records and records[0].phase in tuple(Phase)
