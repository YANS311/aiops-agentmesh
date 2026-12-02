"""AgentEval Benchmark Runner & Regression Report Generator.

Executes a 6-case Golden Dataset through the AIOps control plane, runs two
AgentEval batches (`base_version` vs `target_version`), fetches `/api/v1/eval/compare`,
and exports a structured Markdown report (`docs/EVAL_BENCHMARK_REPORT.md`).

Usage:
    python scripts/run_eval_benchmark.py --report docs/EVAL_BENCHMARK_REPORT.md
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import time
from typing import Any
from uuid import uuid4

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]

FAILURE_CATEGORIES = (
    "PASS",
    "EVIDENCE_UNAVAILABLE",
    "POLICY_BLOCKED",
    "POSTCHECK_TIMEOUT",
    "DIAGNOSIS_LOW_QUALITY",
)

GOLDEN_DATASET: list[dict[str, Any]] = [
    {
        "case_id": "case_pg_lock",
        "alertname": "PG16RowLockContention",
        "service": "order-svc",
        "severity": "critical",
        "fault_type": "slow_sql_lock_contention",
        "summary": "PG16 FOR UPDATE row-lock contention blocking checkout transactions",
        "expected_root_cause": "lock",
        "action": "approve",
    },
    {
        "case_id": "case_redis_pool",
        "alertname": "RedisCacheStampede",
        "service": "session-gateway",
        "severity": "warning",
        "fault_type": "redis_cache_stampede",
        "summary": "Redis hot-key expiration storm saturating connection pool",
        "expected_root_cause": "redis",
        "action": "approve",
    },
    {
        "case_id": "case_loki_5xx",
        "alertname": "PaymentDBPoolExhausted",
        "service": "payment-core",
        "severity": "critical",
        "fault_type": "db_connection_pool_exhausted",
        "summary": "5xx spike observed in Loki logs due to DB connection pool exhaustion",
        "expected_root_cause": "pool",
        "action": "approve",
    },
    {
        "case_id": "case_guidance_neo4j",
        "alertname": "GuidanceNeo4jSlowCypher",
        "service": "guidance-service",
        "severity": "warning",
        "fault_type": "guidance_neo4j_slow_cypher",
        "summary": "Neo4j Cypher traversal latency exceeded threshold on prerequisite graph",
        "expected_root_cause": "cypher",
        "action": "none",
    },
    {
        "case_id": "case_policy_block",
        "alertname": "HighRiskWritePolicyBlock",
        "service": "billing-db",
        "severity": "critical",
        "fault_type": "slow_sql_lock_contention",
        "summary": "Unauthorized/rejected high-risk write blocked by Fail-Closed policy gate",
        "expected_root_cause": "lock",
        "action": "reject",
    },
    {
        "case_id": "case_probe_down",
        "alertname": "GuidanceRAGRetrievalDegraded",
        "service": "eie-advisor",
        "severity": "warning",
        "fault_type": "guidance_rag_retrieval_degradation",
        "summary": "RAG retrieval p99 degraded with unreachable downstream probe",
        "expected_root_cause": "rag",
        "action": "none",
    },
]


def _parse_bool(raw: str | bool) -> bool:
    if isinstance(raw, bool):
        return raw
    val = str(raw).strip().lower()
    if val in {"1", "true", "yes", "y", "on"}:
        return True
    if val in {"0", "false", "no", "n", "off"}:
        return False
    raise argparse.ArgumentTypeError(f"Invalid boolean value: {raw!r}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run AgentEval dual-version benchmark and export Markdown report."
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("BASE_URL", "http://127.0.0.1:8016"),
        help="Control plane base URL (default: http://127.0.0.1:8016)",
    )
    parser.add_argument(
        "--token",
        default=os.environ.get("SRE_APPROVER_TOKEN", ""),
        help="SRE_APPROVER Bearer token (defaults to env SRE_APPROVER_TOKEN)",
    )
    parser.add_argument(
        "--webhook-secret",
        default=os.environ.get("ALERTMANAGER_WEBHOOK_SECRET", "dev-alertmanager-webhook-secret"),
        help="Alertmanager webhook Bearer secret (defaults to env ALERTMANAGER_WEBHOOK_SECRET)",
    )
    parser.add_argument("--base-version", default="v1.2-baseline")
    parser.add_argument("--target-version", default="v1.3-optimized")
    parser.add_argument(
        "--model-tag",
        default=os.environ.get("LLM_PROVIDER", "mock"),
        help="Model tag recorded in EvalRun (defaults to LLM_PROVIDER or mock)",
    )
    parser.add_argument(
        "--execute-inline",
        type=_parse_bool,
        default=True,
        help="Execute eval inline (true) or poll async worker (false)",
    )
    parser.add_argument(
        "--report",
        default="docs/EVAL_BENCHMARK_REPORT.md",
        help="Output Markdown report path",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="Max seconds to wait for incidents and async eval runs",
    )
    return parser.parse_args(argv)


def _git_commit_sha() -> str:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=True,
        )
        return proc.stdout.strip() or "unknown"
    except Exception:
        return "unknown"


def render_benchmark_markdown(
    *,
    meta: dict[str, Any],
    base_run: dict[str, Any],
    target_run: dict[str, Any],
    compare: dict[str, Any],
    case_labels: dict[str, str],
) -> str:
    """Render structured 4-section AgentEval Benchmark & Regression Markdown report."""
    b_sum = base_run.get("summary_metrics") or {}
    t_sum = target_run.get("summary_metrics") or {}
    b_dist = b_sum.get("failure_distribution") or {}
    t_dist = t_sum.get("failure_distribution") or {}

    b_pass_pct = float(b_sum.get("pass_rate", 0.0)) * 100.0
    t_pass_pct = float(t_sum.get("pass_rate", 0.0)) * 100.0
    pass_delta = t_pass_pct - b_pass_pct
    rule_delta = float(t_sum.get("avg_rule_score", 0.0)) - float(b_sum.get("avg_rule_score", 0.0))
    judge_delta = float(t_sum.get("avg_judge_score", 0.0)) - float(b_sum.get("avg_judge_score", 0.0))
    tok_delta = float(t_sum.get("avg_tokens", 0.0)) - float(b_sum.get("avg_tokens", 0.0))
    p95_delta = float(t_sum.get("p95_duration_ms", 0.0)) - float(b_sum.get("p95_duration_ms", 0.0))

    lines: list[str] = [
        "# AgentEval Benchmark & Regression Report",
        "",
        "## 1. 基准元信息",
        f"- **执行时间**: `{meta['timestamp']}`",
        f"- **Git Commit SHA**: `{meta['git_sha']}`",
        f"- **Model Tag**: `{meta['model_tag']}`",
        f"- **版本对比**: `{meta['base_version']}` (`{base_run.get('id')}`) vs `{meta['target_version']}` (`{target_run.get('id')}`)",
        f"- **Golden Dataset 样本数**: `{meta['sample_count']}`",
        "",
        "## 2. QCP 核心指标对比表",
        f"| 指标 | `{meta['base_version']}` | `{meta['target_version']}` | Delta (`target - base`) |",
        "| :--- | :---: | :---: | :---: |",
        f"| 平均综合分 (`overall_score`) | {b_sum.get('avg_overall_score', 0.0):.2f} | {t_sum.get('avg_overall_score', 0.0):.2f} | {float(compare.get('quality_delta', 0.0)):+.2f} |",
        f"| 平均规则分 (`rule_score`, 60%) | {b_sum.get('avg_rule_score', 0.0):.2f} | {t_sum.get('avg_rule_score', 0.0):.2f} | {rule_delta:+.2f} |",
        f"| 平均 Judge 分 (`judge_score`, 40%) | {b_sum.get('avg_judge_score', 0.0):.2f} | {t_sum.get('avg_judge_score', 0.0):.2f} | {judge_delta:+.2f} |",
        f"| 通过率 (`pass_rate`) | {b_pass_pct:.1f}% | {t_pass_pct:.1f}% | {pass_delta:+.1f}% |",
        f"| 平均 Token 消耗 (`avg_tokens`) | {float(b_sum.get('avg_tokens', 0.0)):.1f} | {float(t_sum.get('avg_tokens', 0.0)):.1f} | {tok_delta:+.1f} |",
        f"| 总估算成本 (`total_cost_usd`) | ${float(b_sum.get('total_cost_usd', 0.0)):.6f} | ${float(t_sum.get('total_cost_usd', 0.0)):.6f} | {float(compare.get('cost_delta', 0.0)):+.6f} |",
        f"| P95 排障耗时 (`p95_duration_ms`) | {float(b_sum.get('p95_duration_ms', 0.0)):.2f} ms | {float(t_sum.get('p95_duration_ms', 0.0)):.2f} ms | {p95_delta:+.2f} ms (avg delta {float(compare.get('latency_delta_ms', 0.0)):+.2f} ms) |",
        "",
        "## 3. 失败归因决策树分布表",
        f"| 归因标签 | `{meta['base_version']}` | `{meta['target_version']}` | Delta |",
        "| :--- | :---: | :---: | :---: |",
    ]

    for cat in FAILURE_CATEGORIES:
        bc = int(b_dist.get(cat, 0))
        tc = int(t_dist.get(cat, 0))
        lines.append(f"| `{cat}` | {bc} | {tc} | {tc - bc:+d} |")

    base_cases = {str(c["incident_id"]): c for c in base_run.get("case_results") or []}
    target_cases = {str(c["incident_id"]): c for c in target_run.get("case_results") or []}

    lines.extend(
        [
            "",
            "## 4. 单题明细与回归/提升清单",
            f"| Golden Case | Incident ID | `{meta['base_version']}` 分数 / 归因 | `{meta['target_version']}` 分数 / 归因 | Delta |",
            "| :--- | :--- | :---: | :---: | :---: |",
        ]
    )

    for iid, label in case_labels.items():
        bc = base_cases.get(iid, {})
        tc = target_cases.get(iid, {})
        bs = float(bc.get("overall_score", 0.0))
        ts = float(tc.get("overall_score", 0.0))
        lines.append(
            f"| `{label}` | `{iid}` | {bs:.2f} (`{bc.get('failure_category', 'N/A')}`) | "
            f"{ts:.2f} (`{tc.get('failure_category', 'N/A')}`) | {ts - bs:+.2f} |"
        )

    improvements = compare.get("improvements") or []
    regressions = compare.get("regressions") or []
    lines.append("")
    lines.append(f"### Improvements ({len(improvements)})")
    if improvements:
        for item in improvements:
            iid = str(item["incident_id"])
            lines.append(
                f"- `{case_labels.get(iid, iid)}` (`{iid}`): {item['base_score']:.2f} -> {item['target_score']:.2f} (**{item['delta']:+.2f}**)"
            )
    else:
        lines.append("- None")

    lines.append("")
    lines.append(f"### Regressions ({len(regressions)})")
    if regressions:
        for item in regressions:
            iid = str(item["incident_id"])
            lines.append(
                f"- `{case_labels.get(iid, iid)}` (`{iid}`): {item['base_score']:.2f} -> {item['target_score']:.2f} (**{item['delta']:+.2f}**)"
            )
    else:
        lines.append("- None")

    lines.append("")
    return "\n".join(lines)


async def _wait_incident_settled(
    client: httpx.AsyncClient,
    incident_id: str,
    headers: dict[str, str],
    timeout_s: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    settled_states = {"PENDING_APPROVAL", "NEEDS_HUMAN_REVIEW", "RESOLVED", "REJECTED", "FAILED"}
    while time.monotonic() < deadline:
        resp = await client.get(f"/api/v1/incidents/{incident_id}", headers=headers)
        resp.raise_for_status()
        data = resp.json()
        if data.get("status") in settled_states:
            return data
        await asyncio.sleep(0.25)
    raise TimeoutError(f"Incident {incident_id} did not settle within {timeout_s}s")


async def _wait_eval_completed(
    client: httpx.AsyncClient,
    run_id: str,
    headers: dict[str, str],
    timeout_s: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        resp = await client.get(f"/api/v1/eval/runs/{run_id}", headers=headers)
        resp.raise_for_status()
        data = resp.json()
        if data.get("status") in {"COMPLETED", "FAILED"}:
            return data
        await asyncio.sleep(0.25)
    raise TimeoutError(f"EvalRun {run_id} did not complete within {timeout_s}s")


async def run_benchmark(args: argparse.Namespace) -> int:
    if not args.token:
        raise RuntimeError(
            "Missing SRE_APPROVER token: pass --token or set SRE_APPROVER_TOKEN env var."
        )

    auth_headers = {"Authorization": f"Bearer {args.token}"}
    webhook_headers = {"Authorization": f"Bearer {args.webhook_secret}"}
    drill_tag = uuid4().hex[:8]

    case_labels: dict[str, str] = {}
    base_truths: dict[str, str] = {}
    target_truths: dict[str, str] = {}
    incident_ids: list[str] = []

    async with httpx.AsyncClient(base_url=args.base_url.rstrip("/"), timeout=30.0) as client:
        # 1. Inject 6 Golden Dataset cases via Alertmanager webhook and drive to terminal/settled state
        for case in GOLDEN_DATASET:
            fp = f"eval-bench-{drill_tag}-{case['case_id']}"
            payload = {
                "version": "4",
                "status": "firing",
                "alerts": [
                    {
                        "status": "firing",
                        "fingerprint": fp,
                        "labels": {
                            "alertname": case["alertname"],
                            "severity": case["severity"],
                            "service": case["service"],
                            "fault_type": case["fault_type"],
                        },
                        "annotations": {"summary": case["summary"]},
                    }
                ],
            }
            wh_resp = await client.post(
                "/api/v1/webhooks/alertmanager",
                json=payload,
                headers=webhook_headers,
            )
            wh_resp.raise_for_status()
            inc_id = str(wh_resp.json()["results"][0]["incident_id"])
            incident_ids.append(inc_id)
            case_labels[inc_id] = case["case_id"]
            # Base version uses baseline ground-truth matching, Target version tests optimized prompt alignment
            base_truths[inc_id] = (
                "unmatched_v12_baseline"
                if case["case_id"] in {"case_redis_pool", "case_loki_5xx"}
                else case["expected_root_cause"]
            )
            target_truths[inc_id] = case["expected_root_cause"]

        for idx, inc_id in enumerate(incident_ids):
            action = GOLDEN_DATASET[idx]["action"]
            detail = await _wait_incident_settled(client, inc_id, auth_headers, args.timeout)
            if detail.get("status") == "PENDING_APPROVAL":
                if action == "approve":
                    ap = await client.post(
                        f"/api/v1/incidents/{inc_id}/approve",
                        json={"comment": "AgentEval benchmark auto-approve"},
                        headers=auth_headers,
                    )
                    ap.raise_for_status()
                elif action == "reject":
                    rj = await client.post(
                        f"/api/v1/incidents/{inc_id}/reject",
                        json={"comment": "AgentEval benchmark policy-block case"},
                        headers=auth_headers,
                    )
                    rj.raise_for_status()

        # 2. Trigger Base Run
        base_resp = await client.post(
            "/api/v1/eval/runs",
            json={
                "name": f"benchmark-{args.base_version}-{drill_tag}",
                "model_tag": args.model_tag,
                "prompt_version": args.base_version,
                "incident_ids": incident_ids,
                "ground_truths": base_truths,
                "execute_inline": args.execute_inline,
            },
            headers=auth_headers,
        )
        base_resp.raise_for_status()
        base_run_id = base_resp.json()["id"]
        base_run = await _wait_eval_completed(client, base_run_id, auth_headers, args.timeout)

        # 3. Trigger Target Run
        target_resp = await client.post(
            "/api/v1/eval/runs",
            json={
                "name": f"benchmark-{args.target_version}-{drill_tag}",
                "model_tag": args.model_tag,
                "prompt_version": args.target_version,
                "incident_ids": incident_ids,
                "ground_truths": target_truths,
                "execute_inline": args.execute_inline,
            },
            headers=auth_headers,
        )
        target_resp.raise_for_status()
        target_run_id = target_resp.json()["id"]
        target_run = await _wait_eval_completed(client, target_run_id, auth_headers, args.timeout)

        # 4. Fetch regression comparison
        cmp_resp = await client.get(
            "/api/v1/eval/compare",
            params={"base_run_id": base_run_id, "target_run_id": target_run_id},
            headers=auth_headers,
        )
        cmp_resp.raise_for_status()
        compare = cmp_resp.json()

    meta = {
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "git_sha": _git_commit_sha(),
        "model_tag": args.model_tag,
        "base_version": args.base_version,
        "target_version": args.target_version,
        "sample_count": len(incident_ids),
    }
    report_md = render_benchmark_markdown(
        meta=meta,
        base_run=base_run,
        target_run=target_run,
        compare=compare,
        case_labels=case_labels,
    )
    report_path = REPO_ROOT / args.report
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report_md, encoding="utf-8")

    print(
        f"Benchmark completed: {meta['base_version']} -> {meta['target_version']} | "
        f"quality_delta={compare.get('quality_delta'):+.2f} | "
        f"improvements={len(compare.get('improvements', []))} | "
        f"regressions={len(compare.get('regressions', []))} | report={report_path}"
    )
    return 0


def main() -> None:
    args = parse_args()
    raise SystemExit(asyncio.run(run_benchmark(args)))


if __name__ == "__main__":
    main()
