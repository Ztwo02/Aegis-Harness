"""Serializable contracts shared by the graph, model and tool boundaries."""

import hashlib
import json
from enum import StrEnum
from typing import Annotated, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, model_validator

NonEmpty = Annotated[str, Field(min_length=1)]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


def canonical_json(value: object) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def digest(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class ToolDenied(ValueError):
    """A phase, integrity or data-boundary check denied the operation."""


class Phase(StrEnum):
    INVESTIGATE = "INVESTIGATE"
    PROPOSE_DRY_RUN = "PROPOSE_DRY_RUN"
    AWAIT_APPROVAL = "AWAIT_APPROVAL"
    COMMIT_EXECUTION = "COMMIT_EXECUTION"
    VERIFY = "VERIFY"


class RunStatus(StrEnum):
    RUNNING = "RUNNING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    DONE = "DONE"
    HARD_REJECT = "HARD_REJECT"
    NEEDS_RECONCILIATION = "NEEDS_RECONCILIATION"
    FAILED = "FAILED"


class RiskLevel(StrEnum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class FailureCategory(StrEnum):
    MODEL = "MODEL"
    HARNESS = "HARNESS"
    TOOL = "TOOL"
    ENV = "ENV"


class TaskSpec(Contract):
    session_id: NonEmpty
    objective: NonEmpty
    target_db_fingerprint: Digest
    risk_level: RiskLevel = RiskLevel.HIGH


class WriteIntent(Contract):
    tool_name: NonEmpty
    args: dict[str, JsonValue]
    expected_max_rows: int = Field(gt=0)


class DryRunReceipt(WriteIntent):
    summary: dict[str, JsonValue]


class PlanStep(WriteIntent):
    step_index: int = Field(ge=0)


class ExecutionPlan(Contract):
    session_id: NonEmpty
    target_db_fingerprint: Digest
    steps: Annotated[tuple[PlanStep, ...], Field(min_length=1)]
    dry_run_summary_hash: Digest

    @model_validator(mode="after")
    def ordered_steps(self) -> Self:
        if any(step.step_index != i for i, step in enumerate(self.steps)):
            raise ValueError("step indices must start at zero and follow execution order")
        return self

    @property
    def plan_hash(self) -> str:
        return digest(self.model_dump(mode="json"))


class ApprovalToken(Contract):
    plan_hash: Digest
    approver: Annotated[str, Field(pattern=r"\S")]
    expires_at: AwareDatetime


class RevisionRequest(Contract):
    feedback: Annotated[str, Field(pattern=r"\S")]


class TokenUsage(Contract):
    prompt_tokens: int = Field(default=0, ge=0)
    completion_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    prompt_cache_hit_tokens: int = Field(default=0, ge=0)
    prompt_cache_miss_tokens: int = Field(default=0, ge=0)
    model: str = ""
    latency_ms: float | None = Field(default=None, ge=0)
    ttft_ms: float | None = Field(default=None, ge=0)

    @property
    def cache_hit_rate(self) -> float:
        return self.prompt_cache_hit_tokens / self.prompt_tokens if self.prompt_tokens > 0 else 0.0
