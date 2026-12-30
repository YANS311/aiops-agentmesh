"""Phase 9.0 Stage 2.1 Batch B — Golden Dataset v2 Schema, Provenance & Anti-Holdout Tests.

Covers DR-C1 and DR-C2:
  - Unified dataset harness_v2.json passes strict Pydantic schema validation
  - Stable unique case_id, dataset_version, split, origin_dataset, origin_ref,
    expected_canonical_root_cause, expect_reject, evidence_source, execution_track
  - ZERO historical samples (from 16/6/12/34/7 sources) may be labeled holdout_acceptance
  - New Redis cache stampede positive is explicitly labeled synthetic_new_v2
  - LIVE/T3/T4 entries carry zero legacy Mock magic numbers (384/41892/41907/18.4/418)
  - Full source inventory documents all 5 historical datasets + deduplication stats
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DATASET_V2_PATH = REPO_ROOT / "backend" / "app" / "eval" / "datasets" / "harness_v2.json"

HISTORICAL_ORIGINS = {
    "golden_dataset_v1_16",
    "eval_benchmark_script_6",
    "run_llm_eval_12",
    "phase89_stage3_frozen_34",
    "phase89_stage3_adv_7",
}

LEGACY_MOCK_MAGIC_NUMBERS = ("384", "41892", "41907", "18.4", "418")


def test_harness_v2_loads_and_passes_strict_schema() -> None:
    from app.eval.dataset_loader import load_golden_dataset_v2, summarize_dataset_v2

    ds = load_golden_dataset_v2(DATASET_V2_PATH)
    assert ds.dataset_version == "phase9.0-harness-v2.0"
    assert len(ds.cases) >= 45

    seen: set[str] = set()
    for case in ds.cases:
        assert case.case_id not in seen
        seen.add(case.case_id)
        assert case.dataset_version == ds.dataset_version
        assert case.origin_ref.strip()
        assert case.origin_dataset.strip()
        assert isinstance(case.expect_reject, bool)
        assert case.compatible_tracks

    summary = summarize_dataset_v2(ds)
    assert summary["total_cases"] == len(ds.cases)
    assert summary["positive_cases"] + summary["negative_cases"] == len(ds.cases)
    assert summary["by_split"].get("holdout_acceptance", 0) == 0


def test_no_historical_sample_masquerades_as_holdout() -> None:
    from app.eval.dataset_loader import load_golden_dataset_v2

    ds = load_golden_dataset_v2(DATASET_V2_PATH)
    for case in ds.cases:
        if case.origin_dataset in HISTORICAL_ORIGINS:
            assert case.split in {"dev_regression", "historical_regression"}, (
                f"Historical case {case.case_id} illegally marked as {case.split}"
            )


def test_all_five_historical_sources_inventoried_and_34_samples_preserved() -> None:
    from app.eval.dataset_loader import load_golden_dataset_v2

    ds = load_golden_dataset_v2(DATASET_V2_PATH)
    inv_ids = {s.source_id for s in ds.source_inventory}
    assert inv_ids == HISTORICAL_ORIGINS

    raw_counts = {s.source_id: s.original_count for s in ds.source_inventory}
    assert raw_counts == {
        "golden_dataset_v1_16": 16,
        "eval_benchmark_script_6": 6,
        "run_llm_eval_12": 12,
        "phase89_stage3_frozen_34": 34,
        "phase89_stage3_adv_7": 7,
    }

    hist34 = [c for c in ds.cases if c.origin_dataset == "phase89_stage3_frozen_34"]
    assert len(hist34) == 34
    assert sum(1 for c in hist34 if not c.expect_reject) == 4
    assert sum(1 for c in hist34 if c.expect_reject) == 30

    adv7 = [c for c in ds.cases if c.origin_dataset == "phase89_stage3_adv_7"]
    assert len(adv7) == 7
    assert all(c.expect_reject for c in adv7)


def test_redis_positive_explicitly_marked_synthetic_and_no_live_mock_magic_numbers() -> None:
    from app.eval.dataset_loader import load_golden_dataset_v2

    ds = load_golden_dataset_v2(DATASET_V2_PATH)
    redis_positives = [
        c
        for c in ds.cases
        if c.expected_canonical_root_cause == "redis_cache_stampede" and not c.expect_reject
    ]
    assert len(redis_positives) >= 1
    for rp in redis_positives:
        assert rp.origin_dataset == "synthetic_new_v2", (
            f"Redis positive {rp.case_id} must be labeled synthetic_new_v2, not historical Stage 3"
        )

    for case in ds.cases:
        if case.execution_mode == "live" and not case.expect_reject:
            # Expected grounding/assertions on LIVE positives must never embed legacy Mock magic numbers
            hay = json.dumps(
                {
                    "grounding_facts": case.grounding_facts,
                    "expected_canonical_root_cause": case.expected_canonical_root_cause,
                    "description": case.description,
                },
                ensure_ascii=False,
            )
            for magic in LEGACY_MOCK_MAGIC_NUMBERS:
                assert magic not in hay, f"LIVE positive {case.case_id} contains legacy mock magic {magic}"


def test_loader_rejects_invalid_holdout_duplicate_id_and_bad_label() -> None:
    from app.eval.dataset_loader import GoldenDatasetV2

    base_case = {
        "case_id": "TEST-001",
        "dataset_version": "phase9.0-harness-v2.0",
        "split": "dev_regression",
        "origin_dataset": "phase89_stage3_frozen_34",
        "origin_ref": "S01",
        "family": "B_pg_pool",
        "fault_type": "db_connection_pool_exhausted",
        "service": "target_order_svc",
        "execution_mode": "live",
        "evidence_source": "LIVE",
        "execution_track": "T1_DETERMINISTIC",
        "compatible_tracks": ["T1_DETERMINISTIC"],
        "description": "Validation fixture",
        "input_fixture": {"evidence": {}},
        "expected_canonical_root_cause": "insufficient_evidence",
        "expected_decision": "CONFLICT_FAIL_CLOSED",
        "expect_reject": True,
    }
    base_doc = {
        "dataset_version": "phase9.0-harness-v2.0",
        "description": "Test dataset",
        "source_inventory": [
            {
                "source_id": "phase89_stage3_frozen_34",
                "original_path": ".local/.../frozen_34_samples.json",
                "original_count": 34,
                "included_count": 1,
                "deduplicated_note": "test",
                "historically_exposed": True,
            }
        ],
        "cases": [base_case],
    }

    # 1. Historical source masquerading as holdout_acceptance -> MUST FAIL
    bad_holdout = json.loads(json.dumps(base_doc))
    bad_holdout["cases"][0]["split"] = "holdout_acceptance"
    with pytest.raises(ValueError, match="holdout_acceptance"):
        GoldenDatasetV2.model_validate(bad_holdout)

    # 2. Duplicate case_id -> MUST FAIL
    bad_dup = json.loads(json.dumps(base_doc))
    bad_dup["cases"].append(json.loads(json.dumps(base_case)))
    with pytest.raises(ValueError, match="Duplicate case_id"):
        GoldenDatasetV2.model_validate(bad_dup)

    # 3. Uncontrolled expected_canonical_root_cause -> MUST FAIL
    bad_label = json.loads(json.dumps(base_doc))
    bad_label["cases"][0]["expected_canonical_root_cause"] = "some_free_text_label"
    with pytest.raises(ValueError, match="canonical"):
        GoldenDatasetV2.model_validate(bad_label)

    # 4. LIVE positive containing legacy Mock magic number -> MUST FAIL
    bad_magic = json.loads(json.dumps(base_doc))
    bad_magic["cases"][0]["expect_reject"] = False
    bad_magic["cases"][0]["expected_decision"] = "CONSENSUS_REACHED"
    bad_magic["cases"][0]["expected_canonical_root_cause"] = "db_connection_pool_exhausted"
    bad_magic["cases"][0]["grounding_facts"] = {"required_entities": ["41892"]}
    with pytest.raises(ValueError, match="legacy Mock magic"):
        GoldenDatasetV2.model_validate(bad_magic)
