"""Automatic 4-class Failure Taxonomy attribution (MODEL / HARNESS / TOOL / ENV)."""

from __future__ import annotations

from collections.abc import Sequence

from aegis_harness.core.types import Contract, FailureCategory, NonEmpty
from aegis_harness.observability.tracer import TraceRecord


class TaxonomyClassification(Contract):
    category: FailureCategory
    subcategory: NonEmpty
    evidence: str = ""


def classify_failure(
    reason: str,
    *,
    events: Sequence[TraceRecord] = (),
    status: str = "",
) -> TaxonomyClassification:
    """Attribute a failed or interrupted run to MODEL, HARNESS, TOOL, or ENV."""
    lowered = reason.casefold()
    event_names = {ev.name for ev in events}

    # 1. ENV: upstream network, HTTP transport/auth/rate-limit, or OS-level crash/kill
    env_markers = (
        ("http 401", "http_auth_error"),
        ("http 403", "http_auth_error"),
        ("http 408", "http_timeout"),
        ("http 409", "http_conflict"),
        ("http 429", "http_rate_limit"),
        ("http 500", "http_server_error"),
        ("http 502", "http_server_error"),
        ("http 503", "http_server_error"),
        ("http 504", "http_server_error"),
        ("transporterror", "transport_error"),
        ("connecterror", "transport_error"),
        ("timeoutexception", "http_timeout"),
        ("connectionerror", "transport_error"),
        ("sigkill", "process_killed"),
        ("returncode 137", "process_killed"),
        ("oserror", "os_error"),
    )
    for token, sub in env_markers:
        if token in lowered:
            return TaxonomyClassification(
                category=FailureCategory.ENV, subcategory=sub, evidence=reason
            )

    # 2. TOOL: tool-level rate limits, SQLite / MCP errors, stale target row, tool timeouts
    tool_markers = (
        ("ratelimited", "tool_rate_limited"),
        ("rate limit", "tool_rate_limited"),
        ("not authorized", "readonly_sql_denied"),
        ("sqlite3", "sqlite_error"),
        ("databaseerror", "sqlite_error"),
        ("mcp tool", "mcp_tool_error"),
        ("unknown runbook", "mcp_tool_error"),
        ("unknown artifact", "artifact_missing"),
        ("inventory changed since investigation", "stale_business_state"),
        ("row bound exceeded", "row_bound_exceeded"),
        ("tool timeout", "tool_timeout"),
    )
    for token, sub in tool_markers:
        if token in lowered:
            return TaxonomyClassification(
                category=FailureCategory.TOOL, subcategory=sub, evidence=reason
            )

    # 3. MODEL: stream repetition, malformed tool JSON, phase-masked tool call, missing terminal call
    model_markers = (
        ("streamguardtripped", "stream_repetition"),
        ("character pattern", "stream_repetition"),
        ("periodic ", "stream_repetition"),
        ("-gram repeated", "stream_repetition"),
        ("malformedtoolcallerror", "malformed_tool_call"),
        ("invalid json arguments", "malformed_tool_call"),
        ("emptystreamerror", "empty_stream"),
        ("empty model response", "empty_stream"),
        ("empty model stream", "empty_stream"),
        ("repeated tool cycle", "repeated_tool_cycle"),
        ("proposal must end with submit_plan", "missing_submit_plan"),
        ("submit_plan requires at least one", "missing_dry_run"),
        ("verification requires run_health_check", "missing_health_check"),
        ("unavailable in", "phase_masked_tool_attempt"),
        ("validationerror", "invalid_tool_args"),
        ("duplicate tool call id", "duplicate_tool_call_id"),
        ("terminal tool must be last", "terminal_tool_ordering"),
    )
    for token, sub in model_markers:
        if token in lowered:
            return TaxonomyClassification(
                category=FailureCategory.MODEL, subcategory=sub, evidence=reason
            )

    # 4. HARNESS: budgets, deadline, plan_hash/approval, injection guard, reconciliation
    harness_markers = (
        ("external data rejected", "prompt_injection_blocked"),
        ("approval", "approval_mismatch_or_expired"),
        ("plan hash", "plan_hash_mismatch"),
        ("dispatch differs", "plan_step_drift"),
        ("needs_reconciliation", "fail_closed_reconciliation"),
        ("reconciliation", "fail_closed_reconciliation"),
        ("pending write", "fail_closed_reconciliation"),
        ("business invariant failed", "post_commit_invariant_failed"),
        ("fingerprint changed", "target_db_changed"),
        ("turn budget exhausted", "turn_budget_exhausted"),
        ("tool call budget exhausted", "tool_budget_exhausted"),
        ("token budget exhausted", "token_budget_exhausted"),
        ("deadline exceeded", "loop_deadline_exceeded"),
    )
    for token, sub in harness_markers:
        if token in lowered:
            return TaxonomyClassification(
                category=FailureCategory.HARNESS, subcategory=sub, evidence=reason
            )

    if "llm.stream_guard" in event_names:
        return TaxonomyClassification(
            category=FailureCategory.MODEL, subcategory="stream_repetition", evidence=reason
        )
    if "security.audit" in event_names or status == "HARD_REJECT":
        return TaxonomyClassification(
            category=FailureCategory.HARNESS, subcategory="security_policy_reject", evidence=reason
        )
    if status == "NEEDS_RECONCILIATION":
        return TaxonomyClassification(
            category=FailureCategory.HARNESS, subcategory="fail_closed_reconciliation", evidence=reason
        )
    return TaxonomyClassification(
        category=FailureCategory.TOOL if "timeout" in lowered else FailureCategory.HARNESS,
        subcategory="unclassified_failure",
        evidence=reason or status,
    )


def summarize_taxonomy(classifications: Sequence[TaxonomyClassification]) -> dict[str, int]:
    counts = {category.value: 0 for category in FailureCategory}
    for item in classifications:
        counts[item.category.value] += 1
    return counts
