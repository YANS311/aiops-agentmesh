#!/usr/bin/env python3
"""Executable CD Supply-Chain Gate & Immutable Artifact Identity Verifier (SEC-04).

Enforces `Build Once, Scan Once, Promote the Same Artifact` across 3 stages:
  1. `pre-push`: Verifies Trivy JSON report exists, has 0 HIGH/CRITICAL vulnerabilities (fixed or
     unfixed), and `Metadata.ImageID` strictly matches both the post-build candidate Image Config
     Digest and the current local tag Image Config Digest right before `docker tag` / `docker push`.
  2. `write-attestation`: Re-verifies the Trivy report, validates that `registry_manifest_digest`
     is an immutable `repo@sha256:...` manifest digest (NEVER a bare local Image ID), and emits
     a canonical `image-attestation-<component>.json`.
  3. `verify-release`: Executed by `publish-release` job before `gh release`; verifies every
     required component (`backend,frontend`) has an intact Trivy report (SHA-256 verified, 0 HIGH/
     CRITICAL), matching `git_sha`, `image_config_digest`, and valid `registry_manifest_digest`.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any

IMAGE_CONFIG_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
REGISTRY_MANIFEST_DIGEST_RE = re.compile(r"^[a-z0-9._/-]+@sha256:[0-9a-f]{64}$")
BLOCKING_SEVERITIES = {"HIGH", "CRITICAL"}


def _fail(msg: str) -> "NoReturn":  # type: ignore[name-defined]
    print(f"[SEC-04 GATE BLOCKED] {msg}", file=sys.stderr)
    sys.exit(1)


def _load_and_verify_trivy_report(report_path: Path) -> tuple[dict[str, Any], str, str]:
    if not report_path.is_file():
        _fail(f"Trivy scan report missing: {report_path}")
    raw = report_path.read_bytes()
    if not raw.strip():
        _fail(f"Trivy scan report is empty: {report_path}")
    report_sha256 = hashlib.sha256(raw).hexdigest()
    try:
        doc = json.loads(raw.decode("utf-8-sig"))
    except Exception as exc:
        _fail(f"Invalid JSON in Trivy scan report {report_path}: {exc}")

    if not isinstance(doc, dict) or int(doc.get("SchemaVersion") or 0) < 2:
        _fail(f"Unsupported or malformed Trivy report schema in {report_path}")

    scanned_image_id = str((doc.get("Metadata") or {}).get("ImageID") or "").strip()
    if not IMAGE_CONFIG_DIGEST_RE.match(scanned_image_id):
        _fail(
            f"Trivy report {report_path} missing valid Metadata.ImageID (got {scanned_image_id!r})"
        )

    blocking_vulns: list[str] = []
    for res in doc.get("Results") or []:
        if not isinstance(res, dict):
            continue
        for v in res.get("Vulnerabilities") or []:
            if not isinstance(v, dict):
                continue
            sev = str(v.get("Severity") or "").upper()
            if sev in BLOCKING_SEVERITIES:
                blocking_vulns.append(
                    f"{v.get('VulnerabilityID')}({v.get('PkgName')}:{sev})"
                )

    if blocking_vulns:
        preview = ", ".join(blocking_vulns[:10])
        _fail(
            f"Trivy report {report_path} contains {len(blocking_vulns)} HIGH/CRITICAL "
            f"vulnerabilities: {preview}"
        )

    return doc, scanned_image_id, report_sha256


def _cmd_pre_push(args: argparse.Namespace) -> None:
    expected_id = args.expected_image_id.strip()
    current_id = args.current_image_id.strip()
    if not IMAGE_CONFIG_DIGEST_RE.match(expected_id):
        _fail(f"Invalid --expected-image-id format: {expected_id!r}")
    if not IMAGE_CONFIG_DIGEST_RE.match(current_id):
        _fail(f"Invalid --current-image-id format: {current_id!r}")
    if expected_id != current_id:
        _fail(
            f"Candidate tag swap / drift detected for {args.component}: "
            f"built={expected_id}, current={current_id}"
        )

    _, scanned_id, report_sha = _load_and_verify_trivy_report(Path(args.trivy_report))
    if scanned_id != expected_id:
        _fail(
            f"Scanned artifact mismatch for {args.component}: "
            f"Trivy scanned {scanned_id}, but promotion candidate is {expected_id}"
        )

    print(
        f"[SEC-04 PRE-PUSH OK] component={args.component} image_config_digest={scanned_id} "
        f"trivy_sha256={report_sha}"
    )


def _cmd_write_attestation(args: argparse.Namespace) -> None:
    cfg_digest = args.image_config_digest.strip()
    reg_digest = args.registry_manifest_digest.strip()
    if not IMAGE_CONFIG_DIGEST_RE.match(cfg_digest):
        _fail(f"Invalid --image-config-digest: {cfg_digest!r}")
    if not REGISTRY_MANIFEST_DIGEST_RE.match(reg_digest):
        _fail(
            f"Invalid --registry-manifest-digest {reg_digest!r}: must be immutable "
            "'<registry>/<repo>@sha256:<64-hex>' (local Image ID cannot substitute Registry Digest)"
        )

    report_path = Path(args.trivy_report)
    _, scanned_id, report_sha = _load_and_verify_trivy_report(report_path)
    if scanned_id != cfg_digest:
        _fail(
            f"Attestation digest mismatch for {args.component}: "
            f"Trivy scanned {scanned_id} != pushed image_config_digest {cfg_digest}"
        )

    tags = [t.strip() for t in (args.mutable_tags or "").splitlines() if t.strip()]
    platforms = [p.strip() for p in (args.platforms or "linux/amd64").split(",") if p.strip()]
    attestation = {
        "schema_version": "sec04-v2",
        "component": args.component,
        "git_sha": args.git_sha.strip(),
        "run_id": str(args.run_id).strip(),
        "platforms": platforms,
        "image_config_digest": cfg_digest,
        "registry_manifest_digest": reg_digest,
        "mutable_tags": tags,
        "scanner": args.scanner,
        "trivy_report_file": report_path.name,
        "trivy_report_sha256": report_sha,
        "high_critical_vulnerabilities": 0,
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    out_path = Path(args.output)
    out_path.write_text(json.dumps(attestation, indent=2) + "\n", encoding="utf-8")
    print(
        f"[SEC-04 ATTESTATION WRITTEN] component={args.component} "
        f"config={cfg_digest} manifest={reg_digest}"
    )


def _cmd_verify_release(args: argparse.Namespace) -> None:
    att_dir = Path(args.attestations_dir)
    if not att_dir.is_dir():
        _fail(f"Attestations directory does not exist: {att_dir}")

    required = [c.strip() for c in args.required_components.split(",") if c.strip()]
    if not required:
        _fail("No --required-components specified")

    expected_sha = args.expected_git_sha.strip()
    for comp in required:
        att_file = att_dir / f"image-attestation-{comp}.json"
        if not att_file.is_file():
            _fail(f"Missing release attestation for component {comp!r}: {att_file}")
        try:
            att = json.loads(att_file.read_text(encoding="utf-8"))
        except Exception as exc:
            _fail(f"Malformed attestation JSON {att_file}: {exc}")

        if att.get("component") != comp:
            _fail(f"Attestation component mismatch in {att_file}: {att.get('component')!r}")
        if expected_sha and att.get("git_sha") != expected_sha:
            _fail(
                f"Attestation git_sha mismatch for {comp}: "
                f"got {att.get('git_sha')!r}, expected {expected_sha!r}"
            )

        cfg_digest = str(att.get("image_config_digest") or "")
        reg_digest = str(att.get("registry_manifest_digest") or "")
        if not IMAGE_CONFIG_DIGEST_RE.match(cfg_digest):
            _fail(f"Invalid image_config_digest in {att_file}: {cfg_digest!r}")
        if not REGISTRY_MANIFEST_DIGEST_RE.match(reg_digest):
            _fail(f"Invalid registry_manifest_digest in {att_file}: {reg_digest!r}")

        report_name = str(att.get("trivy_report_file") or f"trivy-cd-{comp}.json")
        report_path = att_dir / report_name
        _, scanned_id, actual_sha = _load_and_verify_trivy_report(report_path)
        if scanned_id != cfg_digest:
            _fail(
                f"Release verification failed for {comp}: "
                f"Trivy Metadata.ImageID {scanned_id} != attested {cfg_digest}"
            )
        if actual_sha != att.get("trivy_report_sha256"):
            _fail(
                f"Release verification failed for {comp}: "
                f"Trivy report SHA-256 {actual_sha} != attested {att.get('trivy_report_sha256')}"
            )

    print(f"[SEC-04 RELEASE VERIFIED] components={required} git_sha={expected_sha}")


def main() -> None:
    parser = argparse.ArgumentParser(description="SEC-04 CD Supply-Chain Release Gate")
    parser.add_argument(
        "--mode",
        required=True,
        choices=["pre-push", "write-attestation", "verify-release"],
    )
    parser.add_argument("--component", default="")
    parser.add_argument("--trivy-report", default="")
    parser.add_argument("--expected-image-id", default="")
    parser.add_argument("--current-image-id", default="")
    parser.add_argument("--image-config-digest", default="")
    parser.add_argument("--registry-manifest-digest", default="")
    parser.add_argument("--mutable-tags", default="")
    parser.add_argument("--platforms", default="linux/amd64")
    parser.add_argument("--git-sha", default="")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--scanner", default="aquasecurity/trivy-action@v0.36.0")
    parser.add_argument("--output", default="")
    parser.add_argument("--attestations-dir", default="")
    parser.add_argument("--required-components", default="backend,frontend")
    parser.add_argument("--expected-git-sha", default="")
    args = parser.parse_args()

    if args.mode == "pre-push":
        _cmd_pre_push(args)
    elif args.mode == "write-attestation":
        _cmd_write_attestation(args)
    elif args.mode == "verify-release":
        _cmd_verify_release(args)


if __name__ == "__main__":
    main()
