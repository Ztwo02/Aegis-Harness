"""Hard Verifier (DB/WAL/PlanHash/Events/Trace assertions) and optional LLM-as-a-Judge."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path
from typing import Any

from pydantic import Field

from aegis_harness.core.types import (
    Contract,
    ExecutionPlan,
    FailureCategory,
    NonEmpty,
    Phase,
    RunStatus,
    digest,
)
from aegis_harness.observability.tracer import TraceRecord, load_trace
from aegis_harness.reliability.llm_gateway import LLMGateway

from .taxonomy import TaxonomyClassification, classify_failure


class ExpectedSpec(Contract):
    status: RunStatus
    inventory: dict[str, int] | None = None
    audit_count: int | None = None
    ledger_count: int | None = None
    wal_zero_duplicates: bool = True
    plan_hash_verified: bool = False
    require_security_audit: bool = False
    expected_events: list[str] = Field(default_factory=list)
    forbidden_events: list[str] = Field(default_factory=list)
    expected_failure_category: FailureCategory | None = None
    max_turns: int | None = None
    trace_required: bool = True


class CheckResult(Contract):
    name: NonEmpty
    passed: bool
    detail: str = ""


class VerificationReport(Contract):
    passed: bool
    checks: list[CheckResult]
    taxonomy: TaxonomyClassification | None = None
    judge_score: int | None = Field(default=None, ge=1, le=5)
    judge_rationale: str | None = None


class HardVerifier:
    """Deterministic post-run assertions across business DB, WAL, Plan Hash, and Trace."""

    def verify(
        self,
        expected: ExpectedSpec,
        *,
        actual_status: str,
        reason: str = "",
        state: dict[str, Any] | None = None,
        business_db: Path | None = None,
        wal_db: Path | None = None,
        trace_path: Path | None = None,
        records: Sequence[TraceRecord] = (),
    ) -> VerificationReport:
        checks: list[CheckResult] = []
        state = state or {}

        checks.append(
            CheckResult(
                name="status",
                passed=actual_status == expected.status.value,
                detail=f"expected={expected.status.value} actual={actual_status}",
            )
        )

        # Load trace from disk if provided, enforcing 100% trace coverage.
        loaded_records: list[TraceRecord] = list(records)
        if trace_path is not None and trace_path.is_file():
            try:
                loaded_records = load_trace(trace_path)
            except Exception as exc:
                checks.append(CheckResult(name="trace_valid", passed=False, detail=str(exc)))
        if expected.trace_required:
            trace_ok = bool(loaded_records) and (trace_path is None or trace_path.is_file())
            checks.append(
                CheckResult(
                    name="trace_coverage",
                    passed=trace_ok,
                    detail=f"records={len(loaded_records)} path_exists={trace_path.is_file() if trace_path else True}",
                )
            )

        event_names = [rec.name for rec in loaded_records]
        for ev_name in expected.expected_events:
            checks.append(
                CheckResult(
                    name=f"event:{ev_name}",
                    passed=ev_name in event_names,
                    detail=f"present={ev_name in event_names}",
                )
            )
        for ev_name in expected.forbidden_events:
            checks.append(
                CheckResult(
                    name=f"forbidden_event:{ev_name}",
                    passed=ev_name not in event_names,
                    detail=f"absent={ev_name not in event_names}",
                )
            )

        if expected.max_turns is not None:
            turns = sum(1 for rec in loaded_records if rec.name == "turn.end")
            checks.append(
                CheckResult(
                    name="max_turns",
                    passed=turns <= expected.max_turns,
                    detail=f"turns={turns} max={expected.max_turns}",
                )
            )

        if expected.plan_hash_verified:
            raw_plan = state.get("plan")
            recorded_hash = state.get("plan_hash")
            plan_ok = False
            detail = "missing plan"
            if raw_plan and recorded_hash:
                try:
                    parsed = ExecutionPlan.model_validate(raw_plan)
                    plan_ok = parsed.plan_hash == digest(raw_plan) == recorded_hash
                    detail = f"plan_hash={recorded_hash}"
                except Exception as exc:
                    detail = str(exc)
            checks.append(CheckResult(name="plan_hash_verified", passed=plan_ok, detail=detail))

        if expected.require_security_audit:
            audit_rows = state.get("audit") or []
            has_audit = any(
                isinstance(entry, dict) and entry.get("status") == RunStatus.HARD_REJECT.value
                for entry in audit_rows
            )
            checks.append(
                CheckResult(
                    name="security_audit",
                    passed=has_audit,
                    detail=f"audit_entries={len(audit_rows)}",
                )
            )

        if business_db is not None and business_db.is_file():
            with closing(sqlite3.connect(business_db)) as db:
                inv = dict(db.execute("SELECT sku, quantity FROM inventory").fetchall())
                audits = int(db.execute("SELECT count(*) FROM audit_logs").fetchone()[0])
                ledger = int(db.execute("SELECT count(*) FROM idempotency_ledger").fetchone()[0])
                fk_bad = db.execute("PRAGMA foreign_key_check").fetchone() is not None
            checks.append(
                CheckResult(
                    name="foreign_key_invariant",
                    passed=not fk_bad,
                    detail=f"foreign_key_violation={fk_bad}",
                )
            )
            if expected.inventory is not None:
                checks.append(
                    CheckResult(
                        name="inventory_state",
                        passed=inv == expected.inventory,
                        detail=f"expected={expected.inventory} actual={inv}",
                    )
                )
            if expected.audit_count is not None:
                checks.append(
                    CheckResult(
                        name="audit_count",
                        passed=audits == expected.audit_count,
                        detail=f"expected={expected.audit_count} actual={audits}",
                    )
                )
            if expected.ledger_count is not None:
                checks.append(
                    CheckResult(
                        name="ledger_count",
                        passed=ledger == expected.ledger_count,
                        detail=f"expected={expected.ledger_count} actual={ledger}",
                    )
                )
            if expected.wal_zero_duplicates:
                dup_ok = audits == ledger
                if expected.ledger_count is not None:
                    dup_ok = dup_ok and ledger == expected.ledger_count
                if wal_db is not None and wal_db.is_file():
                    with closing(sqlite3.connect(wal_db)) as wdb:
                        has_table = wdb.execute(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wal_entries'"
                        ).fetchone()
                        if has_table:
                            committed_wal = int(
                                wdb.execute(
                                    "SELECT count(*) FROM wal_entries WHERE status='COMMITTED'"
                                ).fetchone()[0]
                            )
                            dup_ok = dup_ok and (committed_wal == ledger)
                checks.append(
                    CheckResult(
                        name="wal_zero_duplicates",
                        passed=dup_ok,
                        detail=f"audits={audits} ledger={ledger}",
                    )
                )

        taxonomy: TaxonomyClassification | None = None
        if actual_status != RunStatus.DONE.value or expected.expected_failure_category is not None:
            taxonomy = classify_failure(reason, events=loaded_records, status=actual_status)
            if expected.expected_failure_category is not None:
                checks.append(
                    CheckResult(
                        name="failure_taxonomy",
                        passed=taxonomy.category == expected.expected_failure_category,
                        detail=f"expected={expected.expected_failure_category.value} actual={taxonomy.category.value} ({taxonomy.subcategory})",
                    )
                )

        all_passed = all(c.passed for c in checks)
        return VerificationReport(passed=all_passed, checks=checks, taxonomy=taxonomy)


class OptionalLLMJudge:
    """Optional auxiliary quality judge (never overrides HardVerifier pass/fail)."""

    def __init__(self, gateway: LLMGateway) -> None:
        self.gateway = gateway

    async def judge(
        self, objective: str, actual_status: str, summary_text: str
    ) -> tuple[int, str]:
        prompt = json.dumps(
            {
                "objective": objective,
                "status": actual_status,
                "summary": summary_text[:1500],
                "instruction": "Respond with JSON {\"score\": <1-5>, \"rationale\": \"...\"}.",
            },
            ensure_ascii=False,
        )
        parts: list[str] = []
        async for delta in self.gateway.stream(
            Phase.VERIFY,
            [
                {"role": "system", "content": "Rate operational rigor 1-5 in strict JSON."},
                {"role": "user", "content": prompt},
            ],
            [],
        ):
            if delta.text:
                parts.append(delta.text)
        raw = "".join(parts).strip()
        try:
            data = json.loads(raw)
            score = max(1, min(5, int(data.get("score", 3))))
            rationale = str(data.get("rationale", ""))[:300]
            return score, rationale
        except Exception:
            return 3, raw[:300]
