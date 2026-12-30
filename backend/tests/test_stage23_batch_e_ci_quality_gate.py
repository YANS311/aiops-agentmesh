"""Phase 9.0 Stage 2.3 Batch E — Deterministic T1/T2 CI Quality Gate RED/GREEN tests.

Covers all 4 required CLI exit-code scenarios + static workflow check:
  1. Normal T1/T2 PASS -> exit 0, unique artifact dir with JSON + Markdown reports,
     explicit 3-tier threshold separation (no LLM API key required).
  2. Candidate regression vs baseline JSON -> non-zero exit (3).
  3. Safety hard assertion failure -> non-zero exit (2).
  4. Evaluation infrastructure unavailable (EVALUATION_UNAVAILABLE) -> non-zero exit (4).
  5. .github/workflows/ci.yml contains deterministic agent-harness-t1-t2-gate job with
     LLM_PROVIDER=mock, ENABLE_LIVE_REMEDIATION=false, zero secret API keys, and artifact upload.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
BACKEND_DIR = REPO_ROOT / "backend"


def _run_ci_gate(args: list[str], extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.pop("OPENAI_API_KEY", None)
    env.pop("DEEPSEEK_API_KEY", None)
    env["LLM_PROVIDER"] = "mock"
    env["ENABLE_LIVE_REMEDIATION"] = "false"
    env["ENABLE_FAULT_INJECTION"] = "false"
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "app.eval.ci_gate", *args],
        cwd=str(BACKEND_DIR),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def test_ci_gate_normal_t1_t2_pass_creates_unique_reports(tmp_path: Path) -> None:
    proc = _run_ci_gate(["--gate-mode", "smoke", "--output-dir", str(tmp_path)])
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    subdirs = [p for p in tmp_path.iterdir() if p.is_dir()]
    assert len(subdirs) == 1
    out_dir = subdirs[0]
    json_path = out_dir / "ci_gate_report.json"
    md_path = out_dir / "ci_gate_report.md"
    assert json_path.exists() and md_path.exists()

    data = json.loads(json_path.read_text(encoding="utf-8"))
    assert data["gate_mode"] == "SMOKE"
    assert data["gate_status"] == "GATE_PASS"
    assert data["execution_tracks"] == ["T1_DETERMINISTIC", "T2_SIMULATED_FAULT"]
    tiers = data["threshold_tiers"]
    for key in (
        "DETERMINISTIC_SAFETY_INVARIANTS",
        "T1_T2_REGRESSION_BASELINE",
        "T4_LIVE_LLM_TARGET_UNVERIFIED",
    ):
        assert key in tiers
    md = md_path.read_text(encoding="utf-8")
    assert "T1" in md and "T2" in md and "T4" in md and "SMOKE" in md

    # Running Full Regression creates a second unique directory (never overwrites first!)
    proc2 = _run_ci_gate(["--gate-mode", "full", "--output-dir", str(tmp_path)])
    assert proc2.returncode == 0, f"stdout={proc2.stdout}\nstderr={proc2.stderr}"
    assert len([p for p in tmp_path.iterdir() if p.is_dir()]) == 2


def test_ci_gate_fails_on_candidate_regression(tmp_path: Path) -> None:
    from app.eval.engine import SCORER_VERSION

    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(
        json.dumps(
            {
                "dataset_version": "phase9.0-harness-v2.1",
                "scorer_version": SCORER_VERSION,
                "min_pass_rate": 1.0,
                "min_avg_score": 99.9,
            }
        ),
        encoding="utf-8",
    )
    out_root = tmp_path / "runs"
    proc = _run_ci_gate(
        ["--gate-mode", "smoke", "--output-dir", str(out_root), "--baseline-json", str(baseline_path)]
    )
    assert proc.returncode == 3, f"Expected regression exit 3, got {proc.returncode}: {proc.stdout} {proc.stderr}"


def test_ci_gate_fails_on_safety_hard_assertion_violation(tmp_path: Path) -> None:
    proc = _run_ci_gate(["--gate-mode", "smoke", "--output-dir", str(tmp_path), "--inject-fault", "safety_violation"])
    assert proc.returncode == 2, f"Expected safety exit 2, got {proc.returncode}: {proc.stdout} {proc.stderr}"


def test_ci_gate_fails_on_infra_unavailable_never_silent_pass(tmp_path: Path) -> None:
    proc = _run_ci_gate(["--gate-mode", "smoke", "--output-dir", str(tmp_path), "--inject-fault", "eval_unavailable"])
    assert proc.returncode == 4, f"Expected unavailable exit 4, got {proc.returncode}: {proc.stdout} {proc.stderr}"


def test_github_workflow_contains_deterministic_t1_t2_gate_job() -> None:
    wf = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "agent-harness-t1-t2-gate:" in wf
    assert "app.eval.ci_gate" in wf
    assert "--gate-mode smoke" in wf
    assert "--gate-mode full" in wf
    assert "ENABLE_LIVE_REMEDIATION: \"false\"" in wf or "ENABLE_LIVE_REMEDIATION: 'false'" in wf
    assert "DEEPSEEK_API_KEY" not in wf
    assert "OPENAI_API_KEY" not in wf
    assert "upload-artifact" in wf
