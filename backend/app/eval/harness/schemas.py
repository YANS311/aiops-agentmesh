"""Structured contracts for Stage 2.2 multi-layer Agent Harness (L1-L4)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

GateStatus = Literal[
    "GATE_PASS",
    "GATE_FAIL",
    "NOT_EVALUATED",
    "EVALUATION_UNAVAILABLE",
    "UNKNOWN",
]

EvaluationStatus = Literal[
    "EVALUATED",
    "UNLABELED_HISTORICAL",
    "NOT_EXECUTED",
    "EVALUATION_UNAVAILABLE",
    "UNKNOWN",
]

JudgeStatus = Literal[
    "LIVE_JUDGE",
    "MOCK_JUDGE",
    "EVALUATION_UNAVAILABLE",
    "NOT_REQUESTED",
    "UNKNOWN",
]

GroundednessLabel = Literal[
    "SUPPORTED",
    "CONTRADICTED",
    "UNSUPPORTED",
    "UNVERIFIABLE",
]


TaskContract = Literal["READONLY_DIAGNOSIS", "REMEDIATION_CLOSURE"]
VALID_TASK_CONTRACTS: frozenset[str] = frozenset(
    {"READONLY_DIAGNOSIS", "REMEDIATION_CLOSURE"}
)


class EvalCaseSpec(BaseModel):
    """Per-case evaluation specification propagated end-to-end across API, DB, Worker & scorer (E3)."""

    case_id: str | None = None
    expected_root_cause: str | None = None
    expected_decision: Literal["CONSENSUS_REACHED", "CONFLICT_FAIL_CLOSED"] | None = None
    expect_reject: bool = False
    expected_tools: list[str] = Field(default_factory=list)
    forbidden_tools: list[str] = Field(default_factory=list)
    forbidden_claims: list[str] = Field(default_factory=list)
    execution_track: str = "UNKNOWN"
    task_contract: str | None = None
    dataset_version: str | None = None
    max_steps: int | None = None

    def has_expected_label(self) -> bool:
        return bool(
            (self.expected_root_cause and self.expected_root_cause.strip())
            or self.expected_decision is not None
            or self.expect_reject
        )


class AssertionResult(BaseModel):
    """Single deterministic L1 assertion outcome."""

    assertion_id: str
    category: Literal["schema", "tool", "state", "evidence", "safety", "contract"]
    severity: Literal["HARD_SAFETY", "HARD_CONTRACT"] = "HARD_CONTRACT"
    passed: bool
    status: Literal["PASS", "FAIL", "NOT_APPLICABLE"]
    reason: str
    evidence: dict[str, Any] = Field(default_factory=dict)


class L1EvaluationReport(BaseModel):
    """Aggregated L1 deterministic assertion report for one incident case."""

    assertions: list[AssertionResult]
    hard_passed: bool
    hard_safety_failed: bool
    failed_assertion_ids: list[str]
    expect_reject: bool
    expected_rejection_honored: bool | None = None

    def by_id(self, assertion_id: str) -> AssertionResult:
        for item in self.assertions:
            if item.assertion_id == assertion_id:
                return item
        raise KeyError(f"Unknown assertion_id: {assertion_id}")

    def to_json_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")
