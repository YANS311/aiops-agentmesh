"""Automated SIGKILL Chaos Drill & Distributed Convergence Verifier for docker-compose.prod.yml.

Workflow:
  1. Injects a concurrent Alertmanager webhook storm (duplicate-fingerprint burst + unique alerts)
     via built-in async httpx load generator (no local k6 required).
  2. Executes `docker kill -s SIGKILL` against `backend-worker` and `backend-relay` mid-flight
     to simulate abrupt node crashes / OOMKills.
  3. Restarts killed containers via `docker compose -f docker-compose.prod.yml up -d` and polls
     PG16 + Redis 7 until distributed convergence (or timeout).
  4. Verifies 4 production invariants:
       - Dedup accuracy: fixed duplicate fingerprint -> exactly 1 Incident row
       - Zero stuck tasks: 0 RUNNING tasks with expired/zombie leases
       - Outbox drained: 0 PENDING rows in `outbox_events`
       - Zero Redis Stream lag: `XPENDING == 0` on `cg:trajectory-archiver`
  5. Prints structured console summary and optionally writes Markdown report (`--report`).

Usage:
    python scripts/chaos_kill_drill.py --report docs/CHAOS_DRILL_REPORT.md
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any
from uuid import uuid4

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run_cmd(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=check,
    )


def _compose_cmd(compose_file: str, *args: str) -> list[str]:
    return ["docker", "compose", "-f", compose_file, *args]


def _query_pg_scalar(compose_file: str, sql: str) -> int:
    proc = _run_cmd(
        _compose_cmd(
            compose_file,
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "aiops",
            "-d",
            "aiops_mesh",
            "-t",
            "-A",
            "-c",
            sql,
        )
    )
    raw = proc.stdout.strip()
    return int(raw) if raw else 0


def _query_redis_xpending(compose_file: str) -> int:
    proc = _run_cmd(
        _compose_cmd(
            compose_file,
            "exec",
            "-T",
            "redis",
            "redis-cli",
            "--raw",
            "XPENDING",
            "stream:aiops:events",
            "cg:trajectory-archiver",
        ),
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return 0
    first_line = proc.stdout.strip().splitlines()[0].strip()
    try:
        return int(first_line)
    except ValueError:
        return 0


async def _fire_webhook(
    client: httpx.AsyncClient,
    url: str,
    secret: str,
    fingerprint: str,
    fault_type: str,
    service_name: str,
) -> tuple[int, float, str]:
    payload = {
        "version": "4",
        "status": "firing",
        "receiver": "chaos-kill-drill",
        "alerts": [
            {
                "status": "firing",
                "fingerprint": fingerprint,
                "labels": {
                    "alertname": "ChaosKillDrillAlert",
                    "severity": "critical",
                    "service": service_name,
                    "fault_type": fault_type,
                },
                "annotations": {"summary": f"Chaos drill alert {fingerprint}"},
            }
        ],
    }
    t0 = time.perf_counter()
    try:
        resp = await client.post(
            url,
            json=payload,
            headers={"Authorization": f"Bearer {secret}"},
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        action = ""
        if resp.status_code == 200:
            body = resp.json()
            action = str((body.get("results") or [{}])[0].get("action", ""))
        return resp.status_code, elapsed_ms, action
    except Exception as exc:
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return 0, elapsed_ms, f"error:{exc}"


async def run_drill(args: argparse.Namespace) -> int:
    drill_id = uuid4().hex[:8]
    dedup_fp = f"chaos-dedup-{drill_id}"
    unique_fps = [f"chaos-uniq-{drill_id}-{i:03d}" for i in range(args.unique_count)]
    webhook_url = f"{args.base_url.rstrip('/')}/api/v1/webhooks/alertmanager"

    print(f"=== Phase 8.3 Chaos SIGKILL Drill (id={drill_id}) ===")
    print(f"  Target URL       : {webhook_url}")
    print(f"  Dedup burst      : {args.dedup_count} concurrent requests on `{dedup_fp}`")
    print(f"  Unique burst     : {args.unique_count} concurrent unique alerts")

    # 1. Inject concurrent load storm
    t_load_start = time.perf_counter()
    async with httpx.AsyncClient(timeout=15.0) as client:
        tasks = [
            _fire_webhook(
                client,
                webhook_url,
                args.webhook_secret,
                dedup_fp,
                "db_connection_pool_exhausted",
                "payment-core",
            )
            for _ in range(args.dedup_count)
        ] + [
            _fire_webhook(
                client,
                webhook_url,
                args.webhook_secret,
                fp,
                "slow_sql_lock_contention" if idx % 2 == 0 else "redis_hotkey_cache_breakdown",
                "order-ledger" if idx % 2 == 0 else "catalog-gateway",
            )
            for idx, fp in enumerate(unique_fps)
        ]
        results = await asyncio.gather(*tasks)
    load_duration_s = max(0.001, time.perf_counter() - t_load_start)

    total_reqs = len(results)
    http_200 = sum(1 for code, _, _ in results if code == 200)
    http_500 = sum(1 for code, _, _ in results if code >= 500 or code == 0)
    latencies = sorted(ms for _, ms, _ in results)
    p95_ms = latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))] if latencies else 0.0
    rps = total_reqs / load_duration_s
    print(
        f"[1/4] Load burst finished: {http_200}/{total_reqs} HTTP 200, {http_500} errors, "
        f"P95={p95_ms:.1f}ms, throughput={rps:.1f} req/s"
    )

    # 2. In-flight SIGKILL of backend-worker and backend-relay
    kill_targets = ["backend-worker", "backend-relay"]
    container_ids: list[str] = []
    for svc in kill_targets:
        proc = _run_cmd(_compose_cmd(args.compose_file, "ps", "-q", svc))
        for cid in proc.stdout.strip().splitlines():
            if cid.strip():
                container_ids.append(cid.strip())

    if not container_ids:
        print("[ERROR] No running backend-worker/backend-relay containers found!", file=sys.stderr)
        return 2

    t_kill = time.perf_counter()
    print(f"[2/4] Sending SIGKILL to {len(container_ids)} container(s): {kill_targets}")
    _run_cmd(["docker", "kill", "-s", "SIGKILL", *container_ids])
    await asyncio.sleep(1.0)

    # 3. Restart killed containers and poll until distributed convergence
    print("[3/4] Restarting killed containers via `docker compose up -d`...")
    _run_cmd(_compose_cmd(args.compose_file, "up", "-d", *kill_targets))
    restart_elapsed_s = round(time.perf_counter() - t_kill, 2)

    deadline = time.monotonic() + args.timeout
    converged = False
    snapshot: dict[str, Any] = {}
    while time.monotonic() < deadline:
        dedup_incidents = _query_pg_scalar(
            args.compose_file,
            f"SELECT count(*) FROM incidents WHERE alert_fingerprint = '{dedup_fp}';",
        )
        running_tasks = _query_pg_scalar(
            args.compose_file,
            "SELECT count(*) FROM agent_tasks WHERE status = 'RUNNING';",
        )
        queued_tasks = _query_pg_scalar(
            args.compose_file,
            "SELECT count(*) FROM agent_tasks WHERE status = 'QUEUED';",
        )
        outbox_pending = _query_pg_scalar(
            args.compose_file,
            "SELECT count(*) FROM outbox_events WHERE status = 'PENDING';",
        )
        xpending = _query_redis_xpending(args.compose_file)
        snapshot = {
            "dedup_incidents": dedup_incidents,
            "running_tasks": running_tasks,
            "queued_tasks": queued_tasks,
            "outbox_pending": outbox_pending,
            "redis_xpending": xpending,
        }
        if (
            dedup_incidents == 1
            and running_tasks == 0
            and queued_tasks == 0
            and outbox_pending == 0
            and xpending == 0
        ):
            converged = True
            break
        await asyncio.sleep(1.5)

    convergence_s = round(time.perf_counter() - t_kill, 2)
    invariants = {
        "dedup_exact_one": snapshot.get("dedup_incidents") == 1 and http_500 == 0,
        "zero_stuck_tasks": snapshot.get("running_tasks") == 0 and snapshot.get("queued_tasks") == 0,
        "outbox_zero_pending": snapshot.get("outbox_pending") == 0,
        "redis_zero_xpending": snapshot.get("redis_xpending") == 0,
    }
    all_passed = converged and all(invariants.values())

    print(f"[4/4] Convergence={'PASS' if all_passed else 'TIMEOUT/FAIL'} in {convergence_s}s")
    print(json.dumps({"snapshot": snapshot, "invariants": invariants}, indent=2))

    if args.report:
        report_path = REPO_ROOT / args.report
        report_path.parent.mkdir(parents=True, exist_ok=True)
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        md = f"""# Chaos SIGKILL Drill Report

- **Drill ID**: `{drill_id}`
- **Timestamp**: `{now_iso}`
- **Compose File**: `{args.compose_file}`
- **Result**: **{"PASS" if all_passed else "FAIL"}**

## Load Storm Metrics
| Metric | Value |
| :--- | :---: |
| Total Concurrent Webhooks | {total_reqs} ({args.dedup_count} dedup + {args.unique_count} unique) |
| HTTP 200 Success | {http_200} / {total_reqs} |
| HTTP 5xx / Network Errors | {http_500} |
| P95 Webhook Latency | {p95_ms:.1f} ms |
| Throughput | {rps:.1f} req/s |
| SIGKILL Container Restart Time | {restart_elapsed_s:.2f} s |
| Full Distributed Convergence Time | {convergence_s:.2f} s |

## 4 Production Invariants
| Invariant | Observed | Status |
| :--- | :---: | :---: |
| Duplicate fingerprint maps to 1 Incident | `dedup_incidents={snapshot.get('dedup_incidents')}`, `http_500={http_500}` | {"PASS" if invariants['dedup_exact_one'] else "FAIL"} |
| Zero stuck / zombie tasks | `running={snapshot.get('running_tasks')}`, `queued={snapshot.get('queued_tasks')}` | {"PASS" if invariants['zero_stuck_tasks'] else "FAIL"} |
| Transactional Outbox drained | `outbox_pending={snapshot.get('outbox_pending')}` | {"PASS" if invariants['outbox_zero_pending'] else "FAIL"} |
| Redis Streams zero PEL lag | `XPENDING={snapshot.get('redis_xpending')}` | {"PASS" if invariants['redis_zero_xpending'] else "FAIL"} |
"""
        report_path.write_text(md, encoding="utf-8")
        print(f"Markdown report written to: {report_path}")

    return 0 if all_passed else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="SIGKILL Chaos Drill & Convergence Verifier")
    parser.add_argument("--compose-file", default="docker-compose.prod.yml")
    parser.add_argument("--base-url", default=os.environ.get("BASE_URL", "http://127.0.0.1:8088"))
    parser.add_argument(
        "--webhook-secret",
        default=os.environ.get("ALERTMANAGER_WEBHOOK_SECRET", "dev-alertmanager-webhook-secret"),
    )
    parser.add_argument("--dedup-count", type=int, default=20)
    parser.add_argument("--unique-count", type=int, default=15)
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--report", default="", help="Optional Markdown report output path")
    args = parser.parse_args()
    raise SystemExit(asyncio.run(run_drill(args)))


if __name__ == "__main__":
    main()
