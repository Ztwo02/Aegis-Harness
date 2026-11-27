"""Bind the actual checkpoint thread and every dispatch argument to the approved digest."""

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime

from pydantic import ValidationError

from aegis_harness.core.types import (
    ApprovalToken,
    ExecutionPlan,
    PlanStep,
    TaskSpec,
    ToolDenied,
    digest,
)


def approved_plan(
    raw: object,
    recorded_hash: object,
    approval: object,
    task: object,
    summaries: object,
    thread_id: str,
) -> ExecutionPlan:
    try:
        token = ApprovalToken.model_validate(approval)
        plan = ExecutionPlan.model_validate(raw)
        target = TaskSpec.model_validate(task)
        if token.expires_at <= datetime.now(UTC):
            raise ToolDenied("approval expired")
        if not (token.plan_hash == recorded_hash == digest(raw) == plan.plan_hash):
            raise ToolDenied("approval does not match the checkpointed plan hash")
        if (
            plan.session_id != thread_id
            or target.session_id != thread_id
            or plan.target_db_fingerprint != target.target_db_fingerprint
            or plan.dry_run_summary_hash != digest(summaries)
        ):
            raise ToolDenied("approval does not match the thread, target or dry run")
    except (ValidationError, TypeError, OverflowError) as exc:
        raise ToolDenied("invalid approval, plan or task") from exc
    return plan


@dataclass(frozen=True)
class StepIdentity:
    thread_id: str
    plan_hash: str
    index: int
    tool: str
    args_hash: str

    @property
    def key(self) -> str:
        value = f"{self.thread_id}:{self.plan_hash}:{self.index}:{self.tool}:{self.args_hash}"
        return hashlib.sha256(value.encode("utf-8")).hexdigest()


def bind_step(
    plan: ExecutionPlan, approved_hash: str, index: int, candidate: PlanStep
) -> StepIdentity:
    if (
        plan.plan_hash != approved_hash
        or not 0 <= index < len(plan.steps)
        or candidate.step_index != index
        or candidate != plan.steps[index]
    ):
        raise ToolDenied("dispatch differs from the approved step")
    return StepIdentity(
        plan.session_id, approved_hash, index, candidate.tool_name, digest(candidate.args)
    )
