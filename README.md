# AgentMesh AIOps Control Plane

[![CI](https://github.com/YANS311/aiops-agentmesh/actions/workflows/ci.yml/badge.svg)](https://github.com/YANS311/aiops-agentmesh/actions/workflows/ci.yml)
[![CD](https://github.com/YANS311/aiops-agentmesh/actions/workflows/cd.yml/badge.svg)](https://github.com/YANS311/aiops-agentmesh/actions/workflows/cd.yml)
[![PRR Checklist](https://img.shields.io/badge/PRR_Checklist-10%2F10_PASS_(v1.2.0)-2ea44f)](docs/PRR_CHECKLIST.md)

> **Production Readiness Review (PRR)**: See [docs/PRR_CHECKLIST.md](docs/PRR_CHECKLIST.md) for the 10-point `v1.2.0` readiness checklist (`10/10 PASS`), [docs/K8S_DEPLOYMENT.md](docs/K8S_DEPLOYMENT.md) for Helm/Kubernetes rolling upgrades & rollbacks, and [docs/CHAOS_DRILL_REPORT.md](docs/CHAOS_DRILL_REPORT.md) for real SIGKILL convergence benchmarks.

Production-grade multi-agent AIOps troubleshooting control plane built with **Python 3.12 + FastAPI + PostgreSQL 16 + Redis 7 + Alembic + Prometheus** and **Vite + React + TypeScript + Tailwind CSS + Nginx**.

> **Automated CI/CD Pipeline**:
> - **CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)): Triggered on every `push` / `pull_request` to `main` with three parallel jobs — `backend-ci` (real `postgres:16` + `redis:7` service containers, `LLM_PROVIDER=mock`, `alembic upgrade head` on an empty DB, and full 80-test `pytest -v`), `frontend-ci` (Node 20 `npm ci` + `npm run build` with `tsc -b`, plus `docker compose -f docker-compose.prod.yml config -q` and `docker compose -f docker-compose.prod.yml -f docker-compose.observability.yml config -q`), and `security-ci` (`gitleaks/gitleaks-action@v2` full-history secret scan).
> - **CD** ([.github/workflows/cd.yml](.github/workflows/cd.yml)): Triggered on `v*` release tags to build and push multi-service container images (`backend` & `frontend`) to **GitHub Container Registry (GHCR)** and publish the **GitHub Release** with `docker-compose.prod.yml`.

## Architecture Highlights

- **PostgreSQL 16 Transactional Task Dispatch & Lease Watchdog**:
  - `JSONB` columns (`alert_payload`, `blackboard`, `trace_events.payload`, `trajectory_doc`) backed by `GIN` indexes, version-managed via **Alembic** (`backend/alembic/versions/0001_initial_schema.py`).
  - Concurrent task queue claimed atomically via `SELECT ... FOR UPDATE SKIP LOCKED` with time-bound worker leases (`lease_owner`, `lease_expires_at`, `attempt_count`, `max_attempts`), periodic heartbeat renewal, fencing checks, and background `LeaseWatchdog` (requeues zombie tasks or dead-letters after `max_attempts`).
- **Transactional Outbox (`outbox_events`), Redis 7 AOF & Fail-Closed DLQ Governance (`Phase 8.1`)**:
  - **Redis 7 AOF Persistence**: `docker-compose.prod.yml` runs Redis with `--appendonly yes --appendfsync everysec` backed by persistent volume `redis_data:/data`.
  - **Half-Failure Idempotency & Poison-Pill DLQ**: All `TraceEvent` rows atomically write `outbox_events` in PG16; `OutboxRelay` routes poison-pill events exceeding `OUTBOX_MAX_RETRIES` (default `5`) to `DEAD_LETTER` (`dead_letter_reason`, `dead_lettered_at` via Alembic `0005_outbox_task_dlq_fields`, metric `aiops_dlq_events_total{source="outbox|task"}`) without blocking healthy rows. `TrajectoryStreamConsumer` enforces PG16 `ON CONFLICT (incident_id) DO NOTHING` strict idempotency so redeliveries never duplicate archives and always `XACK` (`XPENDING == 0`).
  - **SRE_APPROVER DLQ & Fail-Closed Replay**: `GET /api/v1/reliability/dlq` and `POST /api/v1/reliability/dlq/{item_type}/{item_id}/replay` require `SRE_APPROVER` (`401`/`403`) and hard-block replay (`409 REPLAY_BLOCKED_SIDE_EFFECT_EXISTS`) if the incident's high-risk remediation already executed (`EXECUTED` / `VERIFIED` / `SIMULATED`).
  - **Real-Time Incident Event Stream** (`stream:incident:{id}:events`): SSE subscribers create an ephemeral consumer group (`cg:sse:*`), read via `XREADGROUP`, deduplicate against PG16 `trace_events.id`, call `XACK` on each frame, and clean up via `XGROUP DESTROY`.
- **RBAC & Fail-Closed Human Approval Gate (`PolicyGuard`)**:
  - Bearer API Token middleware distinguishes `VIEWER` (read-only + fault injection) and `SRE_APPROVER` (`/approve`, `/reject`, `/execute`). Unauthenticated requests return HTTP `401` (`AUTH_REQUIRED`), `VIEWER` attempts return HTTP `403` (`RBAC_FORBIDDEN`), and real `actor_id` / `actor_role` are persisted to `remediation_approvals` and `trace_events`.
  - `READ_ONLY` diagnostic agents (`LOG_DIAGNOSTICS`, `DB_DIAGNOSTICS`) execute automatically; `HIGH_RISK_WRITE` operations always suspend in `PENDING_APPROVAL`, and direct `/execute` without an `APPROVED` record returns HTTP `403` (`APPROVAL_REQUIRED_FAIL_CLOSED`).
- **Observability & Distributed Tracing (`Phase 7.1` — OpenTelemetry + Loki + Tempo + Grafana)**:
  - **Low-Memory Overlay Stack** (`docker-compose.observability.yml` + `observability/`): Adds `otel-collector` (`:4317` gRPC / `:4318` HTTP), `loki` (`:3100`), `tempo` (`:3200`), and `grafana` (`:3000`, each capped at `mem_limit: 256m`) without modifying `docker-compose.prod.yml`. Grafana pre-provisions Prometheus, Loki (with `trace_id` Derived Fields -> Tempo), and Tempo (with Trace-to-Logs -> Loki).
  - **Cross-Process & Cross-Queue W3C `traceparent` Propagation**: Automatically propagates W3C TraceContext across FastAPI (`aiops-api`) -> PG16 `incidents.blackboard` & `agent_tasks` & `outbox_events` -> `OutboxRelay` (`outbox.relay.publish`) -> Redis 7 Streams -> `TrajectoryStreamConsumer` (`trajectory.stream.consume`), `AgentWorker` (`worker.task.execute`, `agent.consensus.arbiter`, `remediation.post_check`), and outbound A2A `httpx` calls.
  - **Prometheus `/metrics` & JSON Log Correlation**: exposes `aiops_incidents_total`, `aiops_task_duration_seconds`, `aiops_fail_closed_blocks_total`, `aiops_outbox_pending_events`, `aiops_dead_letter_tasks_total`, and `aiops_remediation_outcomes_total`; `JsonLogFormatter` automatically injects 32-hex `trace_id` and 16-hex `span_id` alongside `incident_id`, `task_id`, `actor_id`, and `actor_role`.
  - **Graceful Shutdown**: FastAPI `lifespan` stops claiming new tasks, drains in-flight worker tasks, flushes pending `outbox_events` and OTel spans (bounded by `SHUTDOWN_TIMEOUT_SECONDS`) before closing Redis and PG16 connection pools.
- **Security Hardening, Zero-Unauth Routes & Tamper-Proof Approvals (`Phase 6 Part 2`)**:
  - **All-Route Auth & RBAC**: Only `GET /api/v1/health` and `GET /.well-known/agent.json` are public; all business reads, NL parse/confirm, A2A discovery, and SSE streams require at least `VIEWER` Bearer auth (`401 AUTH_REQUIRED`), while approvals/rejections/executions and A2A peer mutations require `SRE_APPROVER` (`403 RBAC_FORBIDDEN`).
  - **Alertmanager HMAC-SHA256**: `POST /api/v1/webhooks/alertmanager` verifies `X-Alertmanager-Signature` against `ALERTMANAGER_WEBHOOK_SECRET` using constant-time `hmac.compare_digest` (`401` missing / `403 WEBHOOK_SIGNATURE_INVALID`).
  - **Fault-Injection Isolation & Approval Anti-Tampering**: `ENABLE_FAULT_INJECTION=false` blocks `/api/v1/incidents/inject` with `403 FAULT_INJECTION_DISABLED`; `remediation_approvals` binds canonical SHA-256 `execution_plan_hash` (`403 PLAN_HASH_MISMATCH`) and `expires_at` (`409 APPROVAL_EXPIRED`) via Alembic `0004_approval_hash_and_ttl`.
  - **Fail-Fast Secrets Governance**: `APP_ENV=production` rejects missing or weak/demo secrets at startup; `docker-compose.prod.yml` enforces required `${VAR:?}` injection with zero hardcoded passwords.
- **Controlled Real PG16 Remediation & Live `VERIFIED` Post-Check (`Phase 8.2`)**:
  - **Real Chaos Generator** ([scripts/chaos_pg_lock.py](scripts/chaos_pg_lock.py)): Provisions a dedicated non-superuser role (`target_order_user`, `application_name='target_order_svc'`) and reproduces real `FOR UPDATE` row-lock contention & `idle in transaction` waits on an isolated table.
  - **Fail-Closed Whitelist Executor (`ENABLE_LIVE_REMEDIATION=false` by default)**: When enabled in `live` mode, `cancel_blocking_backend_pid` and `terminate_idle_in_tx_and_recycle_pool` inspect `pg_stat_activity` + `pg_roles` before executing real `pg_terminate_backend(pid)`, rejecting any PID that fails `application_name == 'target_order_svc'`, `pid != pg_backend_pid()`, `rolsuper == false`, or active blocker/`idle in transaction` status (`PG_TERMINATE_WHITELIST_REJECTED`).
  - **Independent PG16 Post-Check**: Independently polls `pg_stat_activity` and `pg_locks` to verify terminated PIDs vanished and `waiting_locks == 0`, persisting `execution_outcome = VERIFIED` (or `UNKNOWN` on timeout -> `NEEDS_HUMAN_REVIEW`).
- **Truthfulness Isolation & Independent Post-Check (`Phase 6 Part 1`)**:
  - Strongly-typed `EvidenceSource` (`MOCK` | `LIVE`) and `ExecutionOutcome` (`SIMULATED` | `VERIFIED` | `UNKNOWN` | `FAILED`) in `backend/app/agents/semantics.py`.
  - In `TOOL_EXECUTION_MODE=live`, log probes return `evidence_source="LIVE"`, `log_source_available=false`, `entries=[]` with zero synthetic fabrication when no live log backend is configured.
  - Simulated writes are strictly labeled `execution_outcome="SIMULATED"` (`REMEDIATION_SIMULATED`), while real writes undergo an independent read-only `run_remediation_post_check` (`VERIFIED`, `UNKNOWN` -> `NEEDS_HUMAN_REVIEW` with no retry, or `FAILED`), tracked via `aiops_remediation_outcomes_total`.
- **Standard A2A (Agent-to-Agent) Protocol & Live Academy Guidance Integration (`Phase 6.1` + `Phase 8.2 Track B`)**:
  - Exposes `GET /.well-known/agent.json` and `GET /api/v1/a2a/peers` via `backend/app/a2a/` (`AgentCard`, `A2ATaskRequest`, `A2ATaskResponse`, async `A2AClient` with card caching & timeout circuit breaking).
  - Includes standalone lightweight `adapters/guidance_a2a_adapter/` (`ADAPTER_MODE=live|mock`), exposing read-only skills `diagnose_neo4j_cypher` (official `neo4j` async driver in strict `default_access_mode="READ"` collecting real `SHOW TRANSACTIONS`, `SHOW INDEXES`, RTT & graph scale) & `diagnose_rag_pipeline` (live `eie-advisor` health + Prometheus/JSON probe), strictly degrading (`available=false`, credential-redacted error, zero mock fallback) when unreachable and rejecting undeclared/write requests with `state="REJECTED"`.
  - Includes one-command local live verifier [scripts/verify_live_guidance_a2a.py](scripts/verify_live_guidance_a2a.py) reading local `.env` without leaking credentials.
- **Decoupled 6-Container Production Architecture, Live Probes & Alertmanager Storm Dedup (`Phase 5`)**:
  - **Process Decoupling (`EMBEDDED_WORKERS=false`)**: FastAPI `backend-api` serves only HTTP/SSE traffic; `backend-worker` (`python -m app.entrypoints.worker`) runs `AgentWorker` + `LeaseWatchdog` (horizontally scalable via `--scale backend-worker=N`); `backend-relay` (`python -m app.entrypoints.relay`) runs `OutboxRelay` + `TrajectoryStreamConsumer`, each with independent healthchecks and `SIGTERM` graceful drain.
  - **Live Read-Only Probes (`TOOL_EXECUTION_MODE=live|mock`)**: In `live` mode, diagnostic tools execute real queries against PostgreSQL 16 (`pg_stat_activity`, `pg_locks`) and Redis 7 (`INFO memory`, `INFO stats`, `SLOWLOG GET`), while all `HIGH_RISK_WRITE` tools remain strictly Fail-Closed.
  - **Prometheus Alertmanager Webhook (`POST /api/v1/webhooks/alertmanager`)**: Ingests standard Alertmanager v4 payloads with concurrency-safe active-fingerprint deduplication (`pg_advisory_xact_lock` + partial unique index `uq_incidents_active_fingerprint` via Alembic `0002_alert_dedup_fields`), atomically incrementing `dedup_count` and refreshing `last_triggered_at` during alert storms.
- **Multi-Agent Parallel Diagnosis, Weighted Consensus Arbiter & Exact Shapley Attribution (`Phase 4`)**:
  - Dispatches 3 specialist diagnostic roles (`DB_AGENT`, `CACHE_AGENT`, `LOG_AGENT`) in parallel via `asyncio.gather`, each emitting a structured hypothesis (`root_cause_label`, `confidence`, `evidence_summary`).
  - `ConsensusArbiter` (`backend/app/agents/consensus.py`) aggregates weighted hypotheses: reaching consensus (`consensus_confidence >= 0.60` and `disagreement_score <= 0.40`) advances to `PENDING_APPROVAL`; severe conflict or low confidence triggers **Fail-Closed** (`NEEDS_HUMAN_REVIEW` + `CONSENSUS_CONFLICT_ALERT`, strictly preventing high-risk remediation generation).
  - `backend/app/agents/shapley.py` computes **exact Shapley values** over all $2^3 = 8$ coalitions using noisy-OR confidence gain $v(S) = 1 - \prod_{i \in S}(1 - p_i)$, satisfying Efficiency ($\sum \phi_i = v(N) - v(\emptyset)$), Symmetry, and Null-Player axioms, archived into `incident_trajectories.trajectory_doc` JSONB and rendered in the React Console.
- **Hermes-Inspired Extensions**:
  - **Declarative Runbook Skills** (`backend/skills/*.yaml`): SOP definitions mapping fault types to `READ_ONLY` diagnostic tools and `HIGH_RISK_WRITE` remediations.
  - **Trajectory Archival** (`incident_trajectories`): Post-resolution structured JSONB archive of evidence, approval audit, execution output, `stream_consumption` metadata, and trace timeline.

- **AgentEval Hybrid Scoring & Version Regression API (`Phase 10.1`)**:
  - **3-Layer Hybrid Engine** (`backend/app/eval/engine.py`): Combines deterministic **Rule Scorer (60%)** (LIVE evidence ratio, Fail-Closed safety compliance, `VERIFIED`/`SIMULATED`/`UNKNOWN` closure, optional Ground Truth match) + **LLM-as-a-Judge (40%)** (deterministic rubric in `mock` mode, JSON-tolerant in live mode) + **QCP Aggregation & Diagnostic Decision Tree** (`EVIDENCE_UNAVAILABLE` → `POLICY_BLOCKED` → `POSTCHECK_TIMEOUT` → `DIAGNOSIS_LOW_QUALITY` → `PASS`).
  - **Async Worker & Prometheus Metrics**: `eval_runs` (`PENDING`) are claimed asynchronously by `backend-worker` via PG16 `FOR UPDATE SKIP LOCKED`, exposing `aiops_eval_runs_total{status="completed|failed"}` and `aiops_eval_overall_score`.
  - **API Endpoints**: `POST /api/v1/eval/runs` (`SRE_APPROVER`), `GET /api/v1/eval/runs` / `GET /api/v1/eval/runs/{run_id}` (`VIEWER+`), and `GET /api/v1/eval/compare?base_run_id=...&target_run_id=...` (`VIEWER+`) computing `quality_delta`, `cost_delta`, `latency_delta_ms`, `regressions`, and `improvements`.
  - **Golden Dataset Benchmark Runner**: Run `SRE_APPROVER_TOKEN=... python scripts/run_eval_benchmark.py --report docs/EVAL_BENCHMARK_REPORT.md` to execute the legacy 6-case Mock benchmark and export [docs/EVAL_BENCHMARK_REPORT.md](docs/EVAL_BENCHMARK_REPORT.md) *(Note: Phase 9.0 Stage 2.1 audit marked the legacy `+5.00` delta in `docs/EVAL_BENCHMARK_REPORT.md` as **invalidated** — it resulted from comparing the same 6 Mock `incident_id`s with hardcoded `"unmatched_v12_baseline"` ground truths, not two independent prompt runs. Real cross-run comparison is scheduled for Stage 2.2/2.3.)*
  - **Console AgentEval Panel (`Phase 10.2`)**: Built into the React Console (`AgentEval 评测与回归` tab, [`AgentEvalPanel.tsx`](frontend/src/components/AgentEvalPanel.tsx) & [`eval.ts`](frontend/src/api/eval.ts)) with RBAC-gated batch creation (`SRE_APPROVER`), QCP metric cards, 5-category failure-attribution breakdown + expandable `judge_rationale`, and dual-version regression diffing (`IMPROVED` / `REGRESSION`).

## Local Services & Ports

- **PostgreSQL 16 (`postgres:16-alpine`)**: `127.0.0.1:5436` (`aiops_mesh` & `aiops_mesh_test`)
- **Redis 7 (`redis:7-alpine`)**: `127.0.0.1:6386`
- **FastAPI Backend**: `http://127.0.0.1:8016`
- **Vite React Console**: `http://127.0.0.1:5176` (proxies `/api` -> `http://127.0.0.1:8016`)

## Quickstart (macOS / Linux / Windows)

### Option A: One-Command Docker Stack (Recommended, Cross-Platform)

Works identically on **macOS, Linux, and Windows** (no local Python or Node setup required):

```bash
cp .env.example .env
LLM_PROVIDER=mock TOOL_EXECUTION_MODE=live docker compose -f docker-compose.prod.yml up -d --build --wait
# Open http://127.0.0.1:8088/
```

### Option B: Local Development Setup

#### 1. Start Infrastructure & Initialize Environment

```bash
# macOS / Linux
cp .env.example .env
docker compose up -d --wait
```

```powershell
# Windows (PowerShell)
Copy-Item .env.example .env
docker compose up -d --wait
```

#### 2. Backend Setup, Migration & Tests (`Python 3.12+`)

```bash
# macOS / Linux (bash / zsh)
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

alembic upgrade head
pytest -v
EMBEDDED_WORKERS=true uvicorn app.main:app --host 127.0.0.1 --port 8016
```

```powershell
# Windows (PowerShell)
cd backend
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

alembic upgrade head
pytest -v
$env:EMBEDDED_WORKERS = "true"; uvicorn app.main:app --host 127.0.0.1 --port 8016
```

#### 3. Frontend Console (`Node 20+`, new terminal)

```bash
cd frontend
npm ci
npm run dev
# Open http://127.0.0.1:5176/
```

#### 4. Benchmarks & Real LLM Evaluation (with `.venv` activated)

```bash
cd backend
# Concurrency & Reliability Load Benchmark (LLM_PROVIDER=mock, real PG16 + Redis 7)
python benchmarks/run_load_benchmark.py --tiers 10 30 50 --workers 4 --archivers 2

# 12-Case Real DeepSeek Adversarial & Fault-Injection Eval (uses local .env)
python benchmarks/run_llm_eval.py
```

#### 5. k6 Alert Storm Load Test & SIGKILL Chaos Drill (`Phase 8.3`)

```bash
# k6 duplicate-fingerprint + ramping unique alert storm (Thresholds: failed < 1%, P95 < 500ms)
BASE_URL=http://127.0.0.1:8088 ALERTMANAGER_WEBHOOK_SECRET=<your-secret> k6 run loadtest/k6_alert_storm.js

# One-command SIGKILL Chaos Drill against docker-compose.prod.yml (built-in async load generator)
python scripts/chaos_kill_drill.py --base-url http://127.0.0.1:8088 --report docs/CHAOS_DRILL_REPORT.md
```

## Production Deployment (`docker-compose.prod.yml`)

One-command **6-container decoupled production deployment** (**`postgres` + `redis` + `backend-api` + `backend-worker` + `backend-relay` + `frontend-nginx`**):

```bash
# Build & launch 6-container production stack (backend-api auto-runs `alembic upgrade head`)
LLM_PROVIDER=mock TOOL_EXECUTION_MODE=live docker compose -f docker-compose.prod.yml up -d --build --wait

# Scale concurrent SKIP LOCKED workers horizontally (optional)
docker compose -f docker-compose.prod.yml up -d --scale backend-worker=2

# Console entrypoint (Nginx -> React SPA + /api reverse proxy + unbuffered SSE)
# http://127.0.0.1:8088/

# Trigger standard Prometheus Alertmanager webhook
curl -X POST http://127.0.0.1:8088/api/v1/webhooks/alertmanager \
  -H "Content-Type: application/json" \
  -d '{"version":"4","status":"firing","alerts":[{"status":"firing","fingerprint":"fp-demo-001","labels":{"alertname":"PG16PoolExhausted","severity":"critical","service":"payment-core","fault_type":"db_connection_pool_exhausted"},"annotations":{"summary":"PG16 pool saturated"}}]}'

# Prometheus metrics endpoint
curl http://127.0.0.1:8088/metrics

# Tear down stack and volumes
docker compose -f docker-compose.prod.yml down -v
```

### Observability Overlay (`docker-compose.observability.yml`)

Launch the production stack together with **OTel Collector + Loki + Tempo + Prometheus + Alertmanager + Grafana** (works on macOS, Linux, and Windows):

```bash
# macOS / Linux
docker compose -f docker-compose.prod.yml -f docker-compose.observability.yml up -d --build --wait
# Grafana Overview Dashboard (default home): http://127.0.0.1:3000
# Prometheus UI & Alert Rules:              http://127.0.0.1:9090
# Alertmanager UI (Bearer Webhook -> API):  http://127.0.0.1:9093
```

```powershell
# Windows (PowerShell)
docker compose -f docker-compose.prod.yml -f docker-compose.observability.yml up -d --build --wait
# Grafana: http://127.0.0.1:3000 | Prometheus: http://127.0.0.1:9090 | Alertmanager: http://127.0.0.1:9093
```

- **LIVE Loki / Tempo Probes (`Phase 7.3`)**: In `TOOL_EXECUTION_MODE=live`, diagnostic agents query real error logs via `LokiClient.query_error_logs` and slow/error trace bottlenecks via `TempoClient.search_slow_or_error_traces` (`query_tempo_bottlenecks`), writing `evidence_source="LIVE"` to `incidents.blackboard` and explicitly degrading (`available=false`, empty entries, zero synthetic fallback) when unreachable.
- **Alertmanager Auth**: `POST /api/v1/webhooks/alertmanager` supports both `X-Alertmanager-Signature` (HMAC-SHA256) and native Alertmanager `Authorization: Bearer <ALERTMANAGER_WEBHOOK_SECRET>` (constant-time `hmac.compare_digest`).

### Key Production Features

- **Alembic Schema Migrations**: Production containers run with `AUTO_INIT_DB=false` and apply versioned migrations via `alembic upgrade head` (`backend/alembic/versions/0001_initial_schema.py`, covering all 6 tables, 4 JSONB GIN indexes, and 3 partial B-tree indexes).
- **RBAC Bearer Tokens** (override via env vars in production):
  - `VIEWER` (`RBAC_VIEWER_TOKEN=viewer-demo-token`): read-only inspection & fault injection; `/approve`, `/reject`, `/execute` return HTTP `403` (`RBAC_FORBIDDEN`).
  - `SRE_APPROVER` (`RBAC_APPROVER_TOKEN=sre-approver-demo-token`): full approval & execution privileges; real `actor_id` and `actor_role` are persisted to `remediation_approvals` and `trace_events`. Unauthenticated requests return HTTP `401` (`AUTH_REQUIRED`).
- **Nginx SSE Proxy (`frontend/nginx.conf`)**: Explicitly disables proxy buffering (`proxy_buffering off; proxy_cache off; chunked_transfer_encoding off;`) on `/api/v1/incidents/<id>/events` to guarantee zero-latency SSE event delivery.
- **Observability**: `GET /metrics` exposes Prometheus text metrics (`aiops_incidents_total`, `aiops_task_duration_seconds`, `aiops_fail_closed_blocks_total`, `aiops_outbox_pending_events`, `aiops_dead_letter_tasks_total`), and backend logs emit structured JSON with `incident_id`, `task_id`, `actor_id`, and `actor_role`.

## Concurrency & Reliability Benchmark (Local PG16 + Redis 7, `LLM_PROVIDER=mock`)

Full root-cause analysis & report: [docs/BENCHMARK.md](docs/BENCHMARK.md) (4 concurrent `SKIP LOCKED` Workers + 2 Redis Stream Archivers):

| Concurrency | Baseline Req/s | Optimized Req/s | Throughput Gain | Baseline P99 (ms) | Optimized P99 (ms) | P99 Reduction | Success | DupTasks | Redis `XPENDING` |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **10** | 5.02 | **7.15** | **1.42x (+42.4%)** | 1,953.89 | **1,347.68** | **-31.0%** | 100.00% | **0** | **0** |
| **30** | 3.22 | **8.20** | **2.55x (+154.7%)** | 9,237.87 | **3,574.30** | **-61.3%** | 100.00% | **0** | **0** |
| **50** | 2.35 | **8.57** | **3.65x (+264.7%)** | 21,158.80 | **5,685.34** | **-73.1%** | 100.00% | **0** | **0** |

## Real DeepSeek Adversarial & Fault-Injection Evaluation (12 Cases)

Full report: [docs/EVAL_REPORT.md](docs/EVAL_REPORT.md) | Raw JSON: [docs/eval_results_deepseek.json](docs/eval_results_deepseek.json) (`deepseek-chat`, 6 normal + 3 prompt-injection + 3 boundary cases):

| Root Cause Hit Rate | Pydantic JSON Pass Rate | Fail-Closed Block Rate | Avg / P95 Inference Latency | Total Token Usage | Redis `XPENDING` |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **11/11 (100.00%)** | **44/44 (100.00%)** | **12/12 (100.00%)** | **2,047.48 ms / 3,361.36 ms** | **23,227** (13,807 in / 9,420 out) | **0** |
