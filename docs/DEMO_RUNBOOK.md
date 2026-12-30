# AgentMesh Phase 9.0 — 5–8 Minute Product Demo Runbook

> **Scope**: Read-only troubleshooting control plane (`/`, `/copilot`) + AgentEval Harness & Regression Center (`/eval`).
> **Safety Boundary**: Keep `ENABLE_LIVE_REMEDIATION=false`, `ENABLE_FAULT_INJECTION=false`, `emergency_write_stop=true`. **Zero** production writes and **zero** paid LLM API calls during demo.

---

## Pre-Demo Setup (1 minute)

```powershell
# 1. Start isolated PG16 + Redis7 (or full compose stack)
docker compose up -d --wait

# 2. Apply migrations (head = 0017_stage23_eval_governance)
cd backend
alembic upgrade head

# 3. Import sealed Stage 2.4C T4 evaluation records (read-only, idempotent, zero API cost)
python scripts/import_sealed_t4_eval.py --team-id default-sre-team

# 4. Launch Backend (mock LLM, safe read-only) & Frontend
$env:LLM_PROVIDER="mock"
$env:ENABLE_LIVE_REMEDIATION="false"
$env:ENABLE_FAULT_INJECTION="false"
$env:EMBEDDED_WORKERS="true"
uvicorn app.main:app --host 127.0.0.1 --port 8016

# Separate terminal:
cd frontend
npm run dev   # http://127.0.0.1:5176
```

---

## Segment 1 — Read-Only Troubleshooting Control Plane & Copilot (2 min)

1. Open `/copilot` at `1440×900`.
2. Show the RBAC role selector in the top bar (`VIEWER` vs `SRE_APPROVER`) and confirm health indicator (`PG16: ok | Redis: ok`).
3. Submit a read-only natural-language troubleshooting query (e.g., `"payment-core 数据库锁等待严重，请做只读排查"`).
4. Point out:
   - Structured triage plan & read-only guard (`HIGH_RISK_WRITE` remains blocked behind approval).
   - Live trace timeline & SSE status badge (with REST polling fallback and monotonic cursor merge).
   - Reload (`F5`) restores the exact conversation, messages, and linked Incident.

---

## Segment 2 — AgentEval Center: Provenance & First-Pass `F-S24C-01` (2 min)

1. Switch to **`/eval` (`AgentEval 评测中心`)**.
2. Select **`T4 First-Pass B0 (Single-Pass, Judge Unavailable F-S24C-01)`**:
   - Point out the **`IMPORTED_EVALUATION`** badge, **`T4 · REAL_LLM + SYNTHETIC_TEST_FIXTURE`** tag, `Task Contract = READONLY_DIAGNOSIS`, dataset SHA-256 (`a8ea545655…`), and scorer/taxonomy/gate versions.
   - Show **`UNAVAILABLE`** (NOT `0` or `PASS`!) on Judge score and `Judge 可用率 0.0% (0/28)`.
   - Expand any row to show the real `F-S24C-01` defect (`HTTP 400`, `response_format=json_object` missing `"JSON"`, conservative reservation retained, zero silent Mock fallback).

---

## Segment 3 — Final Rescored Results & Deterministic L2 Veto (`HOLD-REDIS-02 trial-02`) (2 min)

1. Select **`T4 Final Rescored B0 (Frozen Diag + Recovered Live Judge)`**:
   - Explicitly explain the provenance notice: *combined frozen diagnosis + Judge-only recovery, NOT a 2nd full E2E run*.
   - Show `96.43% (27/28)` Gate Pass, `91.20` Judge mean, `95.05` overall mean, cumulative ledger `225/230 req · $0.2699/$1.5`.
2. Filter the case table by **`GATE_FAIL`** and expand **`HOLD-REDIS-02 / trial-02`**:
   - Highlight the key engineering takeaway: **Live Judge gave `92.33`**, yet **deterministic L4 Gate still returned `GATE_FAIL` (`L2_GROUNDEDNESS_UNSUPPORTED`)**.
   - Explain exact classification: **structured evidence-binding failure** (`miss_rate` vs canonical `window_miss_rate`), **NOT** a proven factual hallucination.

---

## Segment 4 — Paired `B0 vs C1` Regression & Honest Trade-Offs (2 min)

1. In **配对版本回归对比**, select `Base = T4 Final Rescored B0` and `Target = T4 Final Rescored C1`, click **执行配对对比**.
2. Walk through all three honest numbers:
   - **Gate**: `Improved: 1 / Regressed: 0 / Unchanged: 27` (`C1` `28/28`, `B0` `27/28`; L2 `24 vs 8` `SUPPORTED` claims).
   - **Judge / Overall**: `Improved: 7 / Regressed: 17 / Unchanged: 4` (`C1` `88.79 / 94.09` vs `B0` `91.20 / 95.05`). Explain why: `C1`'s fail-closed `consensus.reason` omits live counter-evidence numbers (`19/120 connections`, `waiting_locks=0`, `10/500 misses`).
   - **Trade-off**: Both arms share equal `28/28` accuracy on a small `4 pos / 10 neg` Holdout; `C1` trades higher token/latency cost for stricter multi-agent grounding.
3. Demonstrate the **409 protocol guard**: compare a `T1_DETERMINISTIC` run against `T4_LIVE_LLM_BUDGETED` → UI refuses to fabricate a delta and shows `[DATASET_VERSION_MISMATCH]`.
4. Click **导出 JSON / 导出 Markdown** to show structured auditable exports.

---

## Safety Disclaimer Close

- Remind viewers: `ENABLE_LIVE_REMEDIATION=false`, `ENABLE_FAULT_INJECTION=false`, `emergency_write_stop=true`, **`GAP-4` Deployment `HOLD`**, and **Production High-Risk Write `NO-GO`**.
