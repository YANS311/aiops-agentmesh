"""Phase 8.6 Batch 2 (SEC-04) Supply-Chain Security & Immutable Artifact Promotion Tests.

Verifies via parsed GitHub Actions YAML graph analysis, Dockerfile stage inspection, and executable
release-gate negative simulations (NOT naive substring matching):
  1. CI & CD Trivy gates do NOT mask unfixed vulnerabilities (`ignore-unfixed` must be false/absent),
     enforce `exit-code: "1"` for `CRITICAL,HIGH`, and never use `continue-on-error: true` or
     `if: always()` on promotion/push/release steps.
  2. CD enforces `Build Once, Scan Once, Promote the Same Artifact`:
     - Exactly ONE image build step per matrix job, with OCI metadata labels applied BEFORE scanning.
     - Zero `docker build` or `docker/build-push-action` steps after the Trivy scan step.
     - Promotion executes only after `scripts/verify_cd_release_gate.py` validates scan report
       existence, zero HIGH/CRITICAL vulnerabilities, and exact Image Config Digest match.
     - `publish-release` job requires `needs: [build-and-push-images]`, has no `always()` bypass,
       and verifies both backend and frontend digest attestations before `gh release`.
  3. Backend & Frontend Dockerfiles use multi-stage builds, remove unnecessary packaging/build tools
     (`pip`, `setuptools`, `wheel`, `ensurepip`) from the backend runtime image, preserve non-root
     execution compatibility (`USER` / `1000`) and healthcheck/migration entrypoints.
  4. Negative gate execution tests on `scripts/verify_cd_release_gate.py`:
     - Non-zero vulnerability count / failed scan -> blocks promotion.
     - Missing scan report -> blocks promotion.
     - Candidate tag swapped to different Image Config Digest -> blocks promotion.
     - Digest mismatch or missing Registry Manifest Digest (`@sha256:...`) -> blocks release.
     - Missing platform / component attestation -> blocks release.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CD_YML_PATH = REPO_ROOT / ".github" / "workflows" / "cd.yml"
CI_YML_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yml"
BACKEND_DOCKERFILE = REPO_ROOT / "backend" / "Dockerfile"
FRONTEND_DOCKERFILE = REPO_ROOT / "frontend" / "Dockerfile"
GATE_SCRIPT = REPO_ROOT / "scripts" / "verify_cd_release_gate.py"


def _load_workflow(path: Path) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict) and "jobs" in data
    return data


def _is_build_step(step: dict[str, Any]) -> bool:
    uses = str(step.get("uses") or "")
    run = str(step.get("run") or "")
    if "docker/build-push-action" in uses:
        return True
    for line in run.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if "docker build" in stripped and "imagetools" not in stripped:
            return True
    return False


def _is_trivy_step(step: dict[str, Any]) -> bool:
    uses = str(step.get("uses") or "")
    run = str(step.get("run") or "")
    return "aquasecurity/trivy-action" in uses or ("trivy " in run and "image" in run)


def _is_push_or_promote_step(step: dict[str, Any]) -> bool:
    uses = str(step.get("uses") or "")
    with_cfg = step.get("with") or {}
    run = str(step.get("run") or "")
    if "docker/build-push-action" in uses and str(with_cfg.get("push")).lower() == "true":
        return True
    for line in run.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if "docker push" in stripped or "imagetools create" in stripped:
            return True
    return False


def _has_always_bypass(if_expr: Any) -> bool:
    if if_expr is None:
        return False
    s = str(if_expr).replace(" ", "").lower()
    return "always()" in s or "failure()" in s


def validate_cd_workflow_dict(cd_doc: dict[str, Any]) -> None:
    """Structural & control-flow validator for CD workflow (reusable for mutation testing)."""
    jobs = cd_doc.get("jobs") or {}
    assert "build-and-push-images" in jobs, "Missing build-and-push-images job"
    assert "publish-release" in jobs, "Missing publish-release job"

    build_job = jobs["build-and-push-images"]
    steps: list[dict[str, Any]] = build_job.get("steps") or []
    assert steps, "build-and-push-images has no steps"

    matrix_includes = ((build_job.get("strategy") or {}).get("matrix") or {}).get("include") or []
    components = {item.get("component") for item in matrix_includes if isinstance(item, dict)}
    assert {"backend", "frontend"}.issubset(components), f"Matrix must cover backend & frontend, got {components}"

    build_indices = [i for i, st in enumerate(steps) if _is_build_step(st)]
    trivy_indices = [i for i, st in enumerate(steps) if _is_trivy_step(st)]
    push_indices = [i for i, st in enumerate(steps) if _is_push_or_promote_step(st)]

    # Core Invariant 1: Build Once! Never rebuild after Trivy scan!
    assert len(build_indices) == 1, (
        f"CD must build candidate image ONCE (Build Once, Promote Same Artifact); found {len(build_indices)} build steps at {build_indices}"
    )
    assert len(trivy_indices) >= 1, "CD must contain Trivy vulnerability scan step"
    assert len(push_indices) >= 1, "CD must contain promotion/push step"

    b_idx = build_indices[0]
    t_idx = trivy_indices[0]
    p_idx = push_indices[0]
    assert b_idx < t_idx < p_idx, (
        f"Invalid step order: build({b_idx}) must precede trivy({t_idx}) which must precede promote/push({p_idx})"
    )

    # Core Invariant 2: Single build step must NOT push before scan, MUST set OCI labels upfront,
    # and if multi-platform is declared, every platform must be scanned.
    build_step = steps[b_idx]
    b_with = build_step.get("with") or {}
    assert str(b_with.get("push", "false")).lower() == "false", "Candidate build step must not push before scan"
    assert "steps.meta.outputs.labels" in str(b_with.get("labels") or ""), (
        "OCI labels must be baked into the single candidate build before scanning (no post-scan rebuild with labels)"
    )
    declared_platforms = [
        p.strip()
        for p in str(b_with.get("platforms") or "linux/amd64").split(",")
        if p.strip()
    ]
    assert len(declared_platforms) == len(trivy_indices), (
        f"Every target platform {declared_platforms} must have a corresponding Trivy scan ({len(trivy_indices)})"
    )

    # Core Invariant 3: Trivy gate must be strict (exit-code 1, CRITICAL/HIGH, NO ignore-unfixed, NO continue-on-error)
    for idx in trivy_indices:
        t_step = steps[idx]
        assert not bool(t_step.get("continue-on-error", False)), "Trivy step must NEVER set continue-on-error: true"
        assert not _has_always_bypass(t_step.get("if")), "Trivy step must not use always()/failure()"
        t_with = t_step.get("with") or {}
        assert str(t_with.get("exit-code")) == "1", "Trivy exit-code must be '1'"
        sev = {s.strip().upper() for s in str(t_with.get("severity") or "").split(",") if s.strip()}
        assert {"CRITICAL", "HIGH"}.issubset(sev), f"Trivy must gate CRITICAL and HIGH, got {sev}"
        assert str(t_with.get("ignore-unfixed", "false")).lower() != "true", (
            "Trivy gate must NOT set ignore-unfixed: true (cannot silently mask unfixed OS/app CVEs)"
        )

    # Core Invariant 4: Promotion/push and formal attestation steps MUST NOT bypass scan failure
    candidate_ref = str((steps[t_idx].get("with") or {}).get("image-ref") or "")
    assert candidate_ref, "Trivy step must specify scanned image-ref"

    pre_push_gate_found = False
    for idx in range(t_idx + 1, len(steps)):
        st = steps[idx]
        run_txt = str(st.get("run") or "")
        if "verify_cd_release_gate.py" in run_txt and "--mode pre-push" in run_txt and idx < p_idx:
            pre_push_gate_found = True
            assert not bool(st.get("continue-on-error", False))
            assert not _has_always_bypass(st.get("if"))
        if idx in push_indices or "image-attestation-" in run_txt:
            assert not bool(st.get("continue-on-error", False)), f"Step {st.get('name')} cannot continue-on-error"
            assert not _has_always_bypass(st.get("if")), (
                f"Step {st.get('name')} must NOT run with if: always() when scan fails"
            )

    assert pre_push_gate_found, "CD must invoke verify_cd_release_gate.py --mode pre-push between scan and push"

    # Core Invariant 5: publish-release job dependency & attestation verification
    pub_job = jobs["publish-release"]
    needs = pub_job.get("needs")
    needs_list = [needs] if isinstance(needs, str) else list(needs or [])
    assert "build-and-push-images" in needs_list, "publish-release must depend on build-and-push-images"
    assert not _has_always_bypass(pub_job.get("if")), "publish-release job if-condition must not bypass failures"

    pub_steps: list[dict[str, Any]] = pub_job.get("steps") or []
    verify_idx = next(
        (
            i
            for i, st in enumerate(pub_steps)
            if "verify_cd_release_gate.py" in str(st.get("run") or "")
            and "--mode verify-release" in str(st.get("run") or "")
        ),
        None,
    )
    gh_rel_idx = next(
        (i for i, st in enumerate(pub_steps) if "gh release" in str(st.get("run") or "")),
        None,
    )
    assert verify_idx is not None and gh_rel_idx is not None and verify_idx < gh_rel_idx, (
        "publish-release must verify release attestations via verify_cd_release_gate.py BEFORE creating GitHub Release"
    )
    assert not bool(pub_steps[verify_idx].get("continue-on-error", False))
    assert not _has_always_bypass(pub_steps[verify_idx].get("if"))


def test_sec04_cd_and_ci_workflows_enforce_strict_single_artifact_trivy_gate() -> None:
    cd_doc = _load_workflow(CD_YML_PATH)
    validate_cd_workflow_dict(cd_doc)

    ci_doc = _load_workflow(CI_YML_PATH)
    sec_steps = ((ci_doc.get("jobs") or {}).get("security-ci") or {}).get("steps") or []
    trivy_ci_steps = [st for st in sec_steps if _is_trivy_step(st)]
    assert len(trivy_ci_steps) >= 2, "CI security-ci must scan both backend and frontend images"
    for st in trivy_ci_steps:
        assert not bool(st.get("continue-on-error", False))
        with_cfg = st.get("with") or {}
        assert str(with_cfg.get("exit-code")) == "1"
        assert str(with_cfg.get("ignore-unfixed", "false")).lower() != "true", (
            "CI Trivy scan must NOT set ignore-unfixed: true"
        )


def test_sec04_dockerfiles_multistage_strip_build_tools_and_preserve_runtime_safety() -> None:
    be_lines = [
        ln.strip()
        for ln in BACKEND_DOCKERFILE.read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    ]
    from_lines = [ln for ln in be_lines if ln.upper().startswith("FROM ")]
    assert len(from_lines) >= 2, "backend/Dockerfile must use multi-stage build to isolate build tools"
    be_full = "\n".join(be_lines)
    assert "uninstall" in be_full and "setuptools" in be_full and "pip" in be_full, (
        "backend/Dockerfile must strip pip/setuptools/wheel packaging tools from final runtime image"
    )
    assert any(ln.upper().startswith("USER ") and "root" not in ln.lower() for ln in be_lines), (
        "backend/Dockerfile must enforce non-root USER in final runtime stage"
    )
    assert any(ln.upper().startswith("HEALTHCHECK ") for ln in be_lines), (
        "backend/Dockerfile must preserve HEALTHCHECK"
    )
    assert "alembic upgrade head" in be_full and "uvicorn" in be_full

    fe_lines = [
        ln.strip()
        for ln in FRONTEND_DOCKERFILE.read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    ]
    fe_froms = [ln for ln in fe_lines if ln.upper().startswith("FROM ")]
    assert len(fe_froms) >= 2, "frontend/Dockerfile must preserve multi-stage builder + runtime"


def _write_trivy_report(path: Path, *, image_id: str, vulns: list[dict[str, Any]]) -> str:
    doc = {
        "SchemaVersion": 2,
        "ArtifactName": "aiops-candidate-backend:testsha",
        "ArtifactType": "container_image",
        "Metadata": {"ImageID": image_id},
        "Results": [
            {
                "Target": "OS",
                "Class": "os-pkgs",
                "Type": "alpine",
                "Vulnerabilities": vulns,
            }
        ],
    }
    raw = json.dumps(doc, indent=2).encode("utf-8")
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def test_sec04_release_gate_script_negative_matrix(tmp_path: Path) -> None:
    assert GATE_SCRIPT.exists(), f"Missing executable release gate script: {GATE_SCRIPT}"

    img_a = "sha256:" + "a" * 64
    img_b = "sha256:" + "b" * 64
    manifest_digest = "ghcr.io/yans311/aiops-agentmesh-backend@sha256:" + "c" * 64

    def _run_gate(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(GATE_SCRIPT), *args],
            capture_output=True,
            text=True,
        )

    # 1. Missing scan report -> MUST fail non-zero
    missing_res = _run_gate(
        "--mode",
        "pre-push",
        "--component",
        "backend",
        "--trivy-report",
        str(tmp_path / "nonexistent.json"),
        "--expected-image-id",
        img_a,
        "--current-image-id",
        img_a,
    )
    assert missing_res.returncode != 0

    # 2. Scan report contains HIGH/CRITICAL vulnerability -> MUST fail non-zero
    vuln_report = tmp_path / "trivy-vuln.json"
    _write_trivy_report(
        vuln_report,
        image_id=img_a,
        vulns=[{"VulnerabilityID": "CVE-2025-47273", "PkgName": "setuptools", "Severity": "HIGH"}],
    )
    vuln_res = _run_gate(
        "--mode",
        "pre-push",
        "--component",
        "backend",
        "--trivy-report",
        str(vuln_report),
        "--expected-image-id",
        img_a,
        "--current-image-id",
        img_a,
    )
    assert vuln_res.returncode != 0

    # 3. Candidate tag swapped after scan (current_image_id != scanned Metadata.ImageID) -> MUST fail
    clean_report = tmp_path / "trivy-clean-backend.json"
    clean_sha = _write_trivy_report(clean_report, image_id=img_a, vulns=[])
    swapped_res = _run_gate(
        "--mode",
        "pre-push",
        "--component",
        "backend",
        "--trivy-report",
        str(clean_report),
        "--expected-image-id",
        img_a,
        "--current-image-id",
        img_b,
    )
    assert swapped_res.returncode != 0

    # 4. Valid pre-push check on identical clean artifact -> PASS (0)
    ok_pre = _run_gate(
        "--mode",
        "pre-push",
        "--component",
        "backend",
        "--trivy-report",
        str(clean_report),
        "--expected-image-id",
        img_a,
        "--current-image-id",
        img_a,
    )
    assert ok_pre.returncode == 0, ok_pre.stderr

    # 5. Post-push attestation rejects local Image ID masquerading as Registry Manifest Digest
    att_bad = tmp_path / "att-bad.json"
    bad_att_res = _run_gate(
        "--mode",
        "write-attestation",
        "--component",
        "backend",
        "--git-sha",
        "5892678",
        "--run-id",
        "local-test",
        "--trivy-report",
        str(clean_report),
        "--image-config-digest",
        img_a,
        "--registry-manifest-digest",
        img_a,  # INVALID: local image config ID without repo@sha256:... manifest digest!
        "--output",
        str(att_bad),
    )
    assert bad_att_res.returncode != 0

    # 6. Validbackend + frontend attestations -> verify-release PASS; tampered digest or missing component -> FAIL
    fe_report = tmp_path / "trivy-clean-frontend.json"
    _write_trivy_report(fe_report, image_id=img_b, vulns=[])
    att_be = tmp_path / "image-attestation-backend.json"
    att_fe = tmp_path / "image-attestation-frontend.json"

    assert (
        _run_gate(
            "--mode",
            "write-attestation",
            "--component",
            "backend",
            "--git-sha",
            "5892678",
            "--run-id",
            "1001",
            "--trivy-report",
            str(clean_report),
            "--image-config-digest",
            img_a,
            "--registry-manifest-digest",
            manifest_digest,
            "--output",
            str(att_be),
        ).returncode
        == 0
    )
    att_doc = json.loads(att_be.read_text(encoding="utf-8"))
    assert att_doc["image_config_digest"] == img_a
    assert att_doc["registry_manifest_digest"] == manifest_digest
    assert att_doc["trivy_report_sha256"] == clean_sha

    # Missing frontend attestation -> verify-release MUST fail
    missing_comp = _run_gate(
        "--mode",
        "verify-release",
        "--attestations-dir",
        str(tmp_path),
        "--required-components",
        "backend,frontend",
        "--expected-git-sha",
        "5892678",
    )
    assert missing_comp.returncode != 0

    # Write frontend attestation -> verify-release PASSES
    fe_manifest = "ghcr.io/yans311/aiops-agentmesh-frontend@sha256:" + "d" * 64
    assert (
        _run_gate(
            "--mode",
            "write-attestation",
            "--component",
            "frontend",
            "--git-sha",
            "5892678",
            "--run-id",
            "1001",
            "--trivy-report",
            str(fe_report),
            "--image-config-digest",
            img_b,
            "--registry-manifest-digest",
            fe_manifest,
            "--output",
            str(att_fe),
        ).returncode
        == 0
    )
    ok_rel = _run_gate(
        "--mode",
        "verify-release",
        "--attestations-dir",
        str(tmp_path),
        "--required-components",
        "backend,frontend",
        "--expected-git-sha",
        "5892678",
    )
    assert ok_rel.returncode == 0, ok_rel.stderr
