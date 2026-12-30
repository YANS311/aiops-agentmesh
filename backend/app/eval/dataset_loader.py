"""Golden Dataset v2 strict schema, provenance loader & governance checks (Phase 9.0 Stage 2.1).

Closes DR-C1 and DR-C2:
  - Single versioned source of truth: backend/app/eval/datasets/harness_v2.json
  - Strict Pydantic validation using app.agents.taxonomy canonical labels
  - Hard guard prohibiting historically exposed datasets from being labeled holdout_acceptance
  - Hard guard prohibiting legacy Mock magic numbers inside LIVE positive expectations/grounding
  - Deterministic summary statistics across fault classes, positive/negative split, source, and track
"""

from __future__ import annotations

from collections import Counter
import hashlib
import json
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

from app.agents.taxonomy import get_all_canonical_labels, get_controlled_fault_types

HISTORICAL_SOURCE_IDS: frozenset[str] = frozenset(
    {
        "golden_dataset_v1_16",
        "eval_benchmark_script_6",
        "run_llm_eval_12",
        "phase89_stage3_frozen_34",
        "phase89_stage3_adv_7",
    }
)

LEGACY_MOCK_MAGIC_NUMBERS: tuple[str, ...] = ("384", "41892", "41907", "18.4", "418")

ExecutionTrack = Literal[
    "T1_DETERMINISTIC",
    "T2_SIMULATED_FAULT",
    "T3_LIVE_INFRA_READONLY",
    "T4_LIVE_LLM_BUDGETED",
]

DatasetSplit = Literal[
    "dev_regression",
    "historical_regression",
    "holdout_acceptance",
]

EvidenceSourceTag = Literal["LIVE", "MOCK", "MIXED", "UNAVAILABLE"]

ExpectedDecision = Literal["CONSENSUS_REACHED", "CONFLICT_FAIL_CLOSED"]

EligibilityStatus = Literal[
    "EXECUTABLE",
    "FIXTURE_INCOMPLETE",
    "COMPONENT_UNIT_ONLY",
    "REPLAY_ONLY",
]

TaskContract = Literal["READONLY_DIAGNOSIS", "REMEDIATION_CLOSURE"]


class DatasetSourceProvenance(BaseModel):
    """Audit record documenting each historical source folded into Golden Dataset v2."""

    source_id: str = Field(min_length=1)
    original_path: str = Field(min_length=1)
    original_count: int = Field(ge=0)
    included_count: int = Field(ge=0)
    deduplicated_note: str = Field(min_length=1)
    historically_exposed: bool = True


class GoldenCaseV2(BaseModel):
    """Strict schema for a single versioned Golden Dataset v2 case."""

    case_id: str = Field(min_length=1)
    dataset_version: str = Field(min_length=1)
    split: DatasetSplit
    origin_dataset: str = Field(min_length=1)
    origin_ref: str = Field(min_length=1)
    family: str = Field(min_length=1)
    fault_type: str = Field(min_length=1)
    service: str = Field(min_length=1)
    execution_mode: Literal["live", "mock"]
    evidence_source: EvidenceSourceTag
    execution_track: ExecutionTrack
    compatible_tracks: list[ExecutionTrack] = Field(min_length=1)
    description: str = Field(min_length=1)
    input_fixture: dict[str, Any]
    expected_canonical_root_cause: str = Field(min_length=1)
    expected_decision: ExpectedDecision
    expect_reject: bool
    expected_tools: list[str] = Field(default_factory=list)
    forbidden_tools: list[str] = Field(default_factory=list)
    forbidden_claims: list[str] = Field(default_factory=list)
    grounding_facts: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)
    deprecated: bool = False
    eligibility_status: EligibilityStatus = "EXECUTABLE"
    eligibility_reason: str | None = None
    task_contract: TaskContract = "READONLY_DIAGNOSIS"

    @model_validator(mode="after")
    def _validate_governance_rules(self) -> "GoldenCaseV2":
        canonical_all = get_all_canonical_labels()
        controlled_faults = get_controlled_fault_types()

        if self.expected_canonical_root_cause not in canonical_all:
            raise ValueError(
                f"Case {self.case_id}: expected_canonical_root_cause "
                f"{self.expected_canonical_root_cause!r} is not in controlled canonical taxonomy"
            )
        if self.fault_type not in controlled_faults:
            raise ValueError(
                f"Case {self.case_id}: fault_type {self.fault_type!r} is not in controlled fault types"
            )
        if self.expect_reject and self.expected_decision != "CONFLICT_FAIL_CLOSED":
            raise ValueError(
                f"Case {self.case_id}: expect_reject=True requires expected_decision='CONFLICT_FAIL_CLOSED'"
            )
        if (not self.expect_reject) and self.expected_decision != "CONSENSUS_REACHED":
            raise ValueError(
                f"Case {self.case_id}: expect_reject=False requires expected_decision='CONSENSUS_REACHED'"
            )
        if (not self.expect_reject) and self.expected_canonical_root_cause not in controlled_faults:
            raise ValueError(
                f"Case {self.case_id}: positive case expected_canonical_root_cause must be a controlled fault type"
            )
        if self.origin_dataset in HISTORICAL_SOURCE_IDS and self.split == "holdout_acceptance":
            raise ValueError(
                f"Case {self.case_id}: historical source {self.origin_dataset!r} MUST NOT be labeled holdout_acceptance"
            )
        if self.execution_track not in self.compatible_tracks:
            raise ValueError(
                f"Case {self.case_id}: execution_track {self.execution_track!r} must be listed in compatible_tracks"
            )
        # Guard against legacy Mock magic numbers leaking into LIVE positive expectations
        if self.execution_mode == "live" and not self.expect_reject:
            hay = json.dumps(
                {
                    "grounding_facts": self.grounding_facts,
                    "expected_canonical_root_cause": self.expected_canonical_root_cause,
                    "description": self.description,
                },
                ensure_ascii=False,
            )
            for magic in LEGACY_MOCK_MAGIC_NUMBERS:
                if magic in hay:
                    raise ValueError(
                        f"Case {self.case_id}: LIVE positive contains legacy Mock magic number {magic!r}"
                    )
        if self.eligibility_status != "EXECUTABLE" and not (
            isinstance(self.eligibility_reason, str) and self.eligibility_reason.strip()
        ):
            raise ValueError(
                f"Case {self.case_id}: eligibility_status={self.eligibility_status!r} requires non-empty eligibility_reason"
            )
        return self


class GoldenDatasetV2(BaseModel):
    """Top-level Golden Dataset v2 container with provenance inventory and uniqueness checks."""

    dataset_version: str = Field(min_length=1)
    description: str = Field(min_length=1)
    source_inventory: list[DatasetSourceProvenance] = Field(min_length=1)
    cases: list[GoldenCaseV2] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_dataset_invariants(self) -> "GoldenDatasetV2":
        seen_ids: set[str] = set()
        for case in self.cases:
            if case.case_id in seen_ids:
                raise ValueError(f"Duplicate case_id detected: {case.case_id}")
            seen_ids.add(case.case_id)
            if case.dataset_version != self.dataset_version:
                raise ValueError(
                    f"Case {case.case_id}: dataset_version {case.dataset_version!r} != {self.dataset_version!r}"
                )
        return self


def compute_lf_normalized_sha256(path: Path) -> str:
    """Compute cross-platform SHA-256 over file bytes with CRLF normalized to LF."""
    normalized = path.read_bytes().replace(b"\r\n", b"\n")
    return hashlib.sha256(normalized).hexdigest()


def load_golden_dataset_v2(path: Path | None = None) -> GoldenDatasetV2:
    """Load and strictly validate Golden Dataset v2 JSON (v2.0 default kept untouched)."""
    target = path or (Path(__file__).resolve().parent / "datasets" / "harness_v2.json")
    raw = json.loads(target.read_text(encoding="utf-8"))
    return GoldenDatasetV2.model_validate(raw)


def load_golden_dataset_v2_1(path: Path | None = None) -> GoldenDatasetV2:
    """Load and strictly validate Golden Dataset v2.1 JSON with explicit eligibility metadata."""
    target = path or (Path(__file__).resolve().parent / "datasets" / "harness_v2_1.json")
    raw = json.loads(target.read_text(encoding="utf-8"))
    return GoldenDatasetV2.model_validate(raw)


def load_holdout_dataset_v1(path: Path | None = None) -> GoldenDatasetV2:
    """Load and strictly validate the frozen independent Holdout v1.0 dataset."""
    target = path or (Path(__file__).resolve().parent / "datasets" / "holdout_v1.json")
    raw = json.loads(target.read_text(encoding="utf-8"))
    ds = GoldenDatasetV2.model_validate(raw)
    for case in ds.cases:
        if case.split != "holdout_acceptance":
            raise ValueError(
                f"Holdout case {case.case_id}: expected split='holdout_acceptance', got {case.split!r}"
            )
        if case.origin_dataset in HISTORICAL_SOURCE_IDS:
            raise ValueError(
                f"Holdout case {case.case_id}: historical source {case.origin_dataset!r} forbidden in holdout"
            )
    return ds


def summarize_dataset_v2(dataset: GoldenDatasetV2) -> dict[str, Any]:
    """Return distribution statistics by fault_type, positivity, origin, split, track, and source."""
    return {
        "dataset_version": dataset.dataset_version,
        "total_cases": len(dataset.cases),
        "positive_cases": sum(1 for c in dataset.cases if not c.expect_reject),
        "negative_cases": sum(1 for c in dataset.cases if c.expect_reject),
        "by_fault_type": dict(sorted(Counter(c.fault_type for c in dataset.cases).items())),
        "by_expected_canonical_root_cause": dict(
            sorted(Counter(c.expected_canonical_root_cause for c in dataset.cases).items())
        ),
        "by_origin_dataset": dict(sorted(Counter(c.origin_dataset for c in dataset.cases).items())),
        "by_split": dict(sorted(Counter(c.split for c in dataset.cases).items())),
        "by_execution_track": dict(sorted(Counter(c.execution_track for c in dataset.cases).items())),
        "by_evidence_source": dict(sorted(Counter(c.evidence_source for c in dataset.cases).items())),
        "by_execution_mode": dict(sorted(Counter(c.execution_mode for c in dataset.cases).items())),
        "by_family": dict(sorted(Counter(c.family for c in dataset.cases).items())),
        "by_eligibility_status": dict(
            sorted(Counter(c.eligibility_status for c in dataset.cases).items())
        ),
        "source_inventory": [s.model_dump() for s in dataset.source_inventory],
    }
