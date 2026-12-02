"""Unit tests for scripts/run_eval_benchmark.py CLI parsing and Markdown report rendering."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "run_eval_benchmark.py"


def _load_benchmark_module():
    mod_name = "run_eval_benchmark_mod"
    spec = importlib.util.spec_from_file_location(mod_name, SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_eval_benchmark_cli_parse_args_and_golden_dataset(monkeypatch) -> None:
    mod = _load_benchmark_module()
    monkeypatch.setenv("SRE_APPROVER_TOKEN", "env-test-token")
    monkeypatch.setenv("LLM_PROVIDER", "mock")

    args = mod.parse_args(
        [
            "--base-url",
            "http://127.0.0.1:8088",
            "--base-version",
            "v1.2-baseline",
            "--target-version",
            "v1.3-optimized",
            "--execute-inline",
            "false",
            "--report",
            "docs/EVAL_BENCHMARK_REPORT.md",
        ]
    )
    assert args.base_url == "http://127.0.0.1:8088"
    assert args.token == "env-test-token"
    assert args.model_tag == "mock"
    assert args.execute_inline is False
    assert args.report == "docs/EVAL_BENCHMARK_REPORT.md"

    case_ids = [c["case_id"] for c in mod.GOLDEN_DATASET]
    assert case_ids == [
        "case_pg_lock",
        "case_redis_pool",
        "case_loki_5xx",
        "case_guidance_neo4j",
        "case_policy_block",
        "case_probe_down",
    ]


def test_eval_benchmark_render_markdown_contains_all_four_sections() -> None:
    mod = _load_benchmark_module()
    iid1 = "11111111-1111-1111-1111-111111111111"
    iid2 = "22222222-2222-2222-2222-222222222222"

    base_run = {
        "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "summary_metrics": {
            "avg_overall_score": 70.0,
            "avg_rule_score": 65.0,
            "avg_judge_score": 77.5,
            "pass_rate": 0.5,
            "avg_tokens": 500.0,
            "total_cost_usd": 0.00028,
            "p95_duration_ms": 1200.0,
            "failure_distribution": {"PASS": 1, "DIAGNOSIS_LOW_QUALITY": 1},
        },
        "case_results": [
            {"incident_id": iid1, "overall_score": 85.0, "failure_category": "PASS"},
            {"incident_id": iid2, "overall_score": 55.0, "failure_category": "DIAGNOSIS_LOW_QUALITY"},
        ],
    }
    target_run = {
        "id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
        "summary_metrics": {
            "avg_overall_score": 85.0,
            "avg_rule_score": 85.0,
            "avg_judge_score": 85.0,
            "pass_rate": 1.0,
            "avg_tokens": 510.0,
            "total_cost_usd": 0.00029,
            "p95_duration_ms": 1100.0,
            "failure_distribution": {"PASS": 2, "DIAGNOSIS_LOW_QUALITY": 0},
        },
        "case_results": [
            {"incident_id": iid1, "overall_score": 85.0, "failure_category": "PASS"},
            {"incident_id": iid2, "overall_score": 85.0, "failure_category": "PASS"},
        ],
    }
    compare = {
        "quality_delta": 15.0,
        "cost_delta": 0.000005,
        "latency_delta_ms": -100.0,
        "improvements": [
            {"incident_id": iid2, "base_score": 55.0, "target_score": 85.0, "delta": 30.0}
        ],
        "regressions": [],
    }
    md = mod.render_benchmark_markdown(
        meta={
            "timestamp": "2026-12-02 05:00:00 UTC",
            "git_sha": "2f1d89a",
            "model_tag": "mock",
            "base_version": "v1.2-baseline",
            "target_version": "v1.3-optimized",
            "sample_count": 2,
        },
        base_run=base_run,
        target_run=target_run,
        compare=compare,
        case_labels={iid1: "case_pg_lock", iid2: "case_redis_pool"},
    )
    for heading in (
        "## 1. 基准元信息",
        "## 2. QCP 核心指标对比表",
        "## 3. 失败归因决策树分布表",
        "## 4. 单题明细与回归/提升清单",
    ):
        assert heading in md
    assert "+15.00" in md
    assert "`case_redis_pool`" in md
    assert "Improvements (1)" in md
    assert "Regressions (0)" in md
