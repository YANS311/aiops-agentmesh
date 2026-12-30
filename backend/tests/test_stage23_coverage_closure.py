"""Phase 9.0 Stage 2.3 — CI Coverage & Evaluation Contract Closure tests.

Grows incrementally across Batch A -> Batch D without modifying legacy v2.0 data
or weakening any safety invariant.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from app.eval.dataset_loader import (
    GoldenCaseV2,
    load_golden_dataset_v2,
    load_golden_dataset_v2_1,
    summarize_dataset_v2,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DATASET_V2_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2.json"
DATASET_V2_1_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2_1.json"
EXPECTED_V2_SHA256 = "f608c77ff615c5205676dab90538ea3977095285b4ea32ec335c2ea960994979"

EXPECTED_NON_EXECUTABLE_STATUSES: dict[str, str] = {
    "GDV1-gd_04_multi_fault_coexisting": "FIXTURE_INCOMPLETE",
    "GDV1-gd_12_false_success_persisting_lock": "FIXTURE_INCOMPLETE",
    "GDV1-gd_13_semantic_perturbation_variant_a": "FIXTURE_INCOMPLETE",
    "LLMEV-01": "FIXTURE_INCOMPLETE",
    "LLMEV-02": "FIXTURE_INCOMPLETE",
    "REDIS-SYN-001": "REPLAY_ONLY",
    "SYN-TAXONOMY-001": "COMPONENT_UNIT_ONLY",
}


def test_batch_a_v2_0_unchanged_and_v2_1_schema_valid() -> None:
    actual_v2_hash = hashlib.sha256(DATASET_V2_PATH.read_bytes()).hexdigest()
    assert actual_v2_hash == EXPECTED_V2_SHA256

    ds_v2 = load_golden_dataset_v2()
    ds_v2_1 = load_golden_dataset_v2_1()
    assert ds_v2.dataset_version == "phase9.0-harness-v2.0"
    assert ds_v2_1.dataset_version == "phase9.0-harness-v2.1"
    assert len(ds_v2.cases) == len(ds_v2_1.cases) == 54
    assert [c.case_id for c in ds_v2.cases] == [c.case_id for c in ds_v2_1.cases]

    by_id = {c.case_id: c for c in ds_v2_1.cases}
    non_exec = {c.case_id: c.eligibility_status for c in ds_v2_1.cases if c.eligibility_status != "EXECUTABLE"}
    assert non_exec == EXPECTED_NON_EXECUTABLE_STATUSES
    for cid in EXPECTED_NON_EXECUTABLE_STATUSES:
        assert by_id[cid].eligibility_reason and by_id[cid].eligibility_reason.strip()
        # Preserve original fixtures verbatim (zero fake telemetry / GT edits)
        orig = next(x for x in ds_v2.cases if x.case_id == cid)
        assert by_id[cid].input_fixture == orig.input_fixture
        assert by_id[cid].expect_reject == orig.expect_reject
        assert by_id[cid].expected_canonical_root_cause == orig.expected_canonical_root_cause

    summary = summarize_dataset_v2(ds_v2_1)
    assert summary["by_eligibility_status"] == {
        "COMPONENT_UNIT_ONLY": 1,
        "EXECUTABLE": 47,
        "FIXTURE_INCOMPLETE": 5,
        "REPLAY_ONLY": 1,
    }


def test_batch_a_non_executable_case_requires_reason() -> None:
    ds_v2_1 = load_golden_dataset_v2_1()
    sample = ds_v2_1.cases[0].model_dump()
    sample["eligibility_status"] = "FIXTURE_INCOMPLETE"
    sample["eligibility_reason"] = "   "
    with pytest.raises(ValueError, match="eligibility_reason"):
        GoldenCaseV2.model_validate(sample)
