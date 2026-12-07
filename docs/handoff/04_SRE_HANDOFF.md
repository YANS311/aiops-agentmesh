# 04. 专业运维与 SRE 对接手册（SRE Handoff）

- **面向角色**：专业运维（SRE / 平台工程 / DBA）评审同学
- **核查依据**：`docker-compose.prod.yml`、`docker-compose.observability.yml`、`charts/aiops-agentmesh/values.yaml`、`observability/prometheus/alerts.yml`、`docs/BENCHMARK.md`、`docs/CHAOS_DRILL_REPORT.md`、`docs/PHASE84_LOCAL_STAGING_VALIDATION_REPORT.md`

---

## 1. 当前部署架构、健康检查与启停顺序

### 1.1 服务编排与健康检查（`docker-compose.prod.yml`）
| 服务 | 镜像 / 进程 | 健康检查命令 | `stop_grace_period` | 启动依赖 |
| :--- | :--- | :--- | :---: | :--- |
| `postgres` | `postgres:16-alpine` | `pg_isready -U aiops -d aiops_mesh`（3s/10 次） | 默认 | 无 |
| `redis` | `redis:7-alpine`（AOF `everysec`） | `redis-cli ping`（3s/10 次） | 默认 | 无 |
| `backend-api` | `uvicorn app.main:app :8016` | `GET http://127.0.0.1:8016/api/v1/health`（5s/12 次） | `15s` | `postgres(healthy)`, `redis(healthy)` |
| `backend-worker` | `python -m app.entrypoints.worker` | `python -m app.entrypoints.worker --healthcheck`（5s/10 次） | `15s` | `backend-api(healthy)` |
| `backend-relay` | `python -m app.entrypoints.relay` | `python -m app.entrypoints.relay --healthcheck`（5s/10 次） | `15s` | `backend-api(healthy)` |
| `frontend-nginx` | `nginx:1.27-alpine` | 监听 `:80`（宿主机 `127.0.0.1:8088`） | 默认 | `backend-api(healthy)` |
| `guidance-a2a-adapter` | FastAPI `:8020` | `GET http://127.0.0.1:8020/health`（5s/10 次） | 默认 | 无 |

### 1.2 启动顺序、迁移与优雅关闭
- **启动顺序**：`postgres` / `redis` 健康 $\rightarrow$ `backend-api` 启动并执行 `alembic upgrade head`（最新迁移 `0007_pagination_indexes`）$\rightarrow$ `backend-worker` / `backend-relay` / `frontend-nginx` 启动。
- **Helm 迁移机制**：Chart 提供 `migrationJob`（`pre-install`/`pre-upgrade` Job Hook，非 root UID 1000），避免多副本 API 并发迁移冲突。
- **优雅关闭（`SIGTERM`）**：`SHUTDOWN_TIMEOUT_SECONDS=10`（Helm 默认 `terminationGracePeriodSeconds: 30`）；Worker 停止抢占新任务并排空在途任务，OutboxRelay 刷盘退出。

---

## 2. 持久化、单点故障（SPOF）与灾备恢复现状

### 2.1 当前单点故障分析
- **PostgreSQL 16**：当前 Compose 为单容器 + 命名卷 `pg16_prod_data`，**无主从复制与自动故障转移**。
- **Redis 7**：开启 `--appendonly yes --appendfsync everysec` + 命名卷 `redis_data`，但**无 Sentinel / Cluster**；宕机期间 SSE 推送中断（前端已支持 REST Polling 自动降级，Outbox 事件安全滞留 PG16 待恢复后补发）。
- **`backend-relay`**：单实例运行（依赖 PG 咨询锁 `0x41474D4F5554` 保障每故障单事件有序发布），多副本冷备/自动接管需在 K8s 实测。

### 2.2 备份恢复演练实测与 PITR 差距
- **已实测（隔离逻辑备份恢复）**：2026-12-07 以只读 `pg_dump -Fc` 从 `aiops-agentmesh-prod-postgres-1` 导出并在独立临时 `postgres:16-alpine` 实例执行 `pg_restore`：
  - 备份耗时 `1,033 ms`（`67,590 bytes`），恢复耗时 `919 ms`。
  - 6 张核心表（`incidents=6`、`remediation_approvals=6`、`trace_events=80`、`eval_runs=3`、`eval_case_results=13`、`agent_tasks=30`）**100% 精确一致**。
- **尚未完成**：基于 `pg_basebackup` 的物理备份、连续 WAL 归档与任意时间点恢复（PITR）尚未在目标存储基础设施上实测。

---

## 3. 可观测性与告警规则现状

### 3.1 Prometheus 告警规则（`observability/prometheus/alerts.yml`）
| 告警名 | 表达式 | 持续时间 | 严重级别 | 目标 `fault_type` |
| :--- | :--- | :---: | :---: | :--- |
| `AIOpsOutboxBacklogHigh` | `aiops_outbox_pending_events > 20` | `1m` | `critical` | `db_connection_pool_exhausted` |
| `AIOpsHighFailureRate` | `sum(rate(aiops_remediation_outcomes_total{outcome="FAILED"}[5m])) > 0.05 or sum(increase(aiops_dead_letter_tasks_total[5m])) > 0` | `1m` | `warning` | `db_connection_pool_exhausted` |
| `AIOpsPgLockContention` | `aiops_pg_waiting_locks > 0` | `5s` | `critical` | `slow_sql_lock_contention` |

### 3.2 OpenTelemetry / Loki / Tempo / Grafana 现状
- **代码侧已就绪**：W3C `traceparent` 跨 API $\rightarrow$ Worker $\rightarrow$ Tool $\rightarrow$ Consensus $\rightarrow$ Approval（带 W3C Span Link）$\rightarrow$ Post-Check 透传；JSON 日志自动注入 `trace_id`/`span_id`/`incident_id` 并脱敏；Collector 不可达时 2s 超时不阻塞主业务（`test_phase83_devsecops_and_observability.py` 5 passed）。
- **基础设施现状**：`docker-compose.observability.yml` 仅作为本地叠加层验证配置，**尚未并入企业生产监控与告警大盘**。

---

## 4. Worker 恢复、压测与混沌演练证据

- **Worker 崩溃恢复**：`LeaseWatchdog` 每 5s 巡检超期租约，回收未耗尽重试次数的任务重新入队，超限进入 DLQ；Fencing Token（`lease_owner == worker_id`）阻止僵尸 Worker 重复提交。DLQ 支持 `SRE_APPROVER` 人工重放，若已存在写操作副作用（`EXECUTED`/`VERIFIED`/`SIMULATED`）则 Fail-Closed 返回 `409`。
- **50 并发压测（`docs/BENCHMARK.md`）**：吞吐 `8.57 req/s`（+264.7%），P99 延迟 `5,685.34 ms`（-73.1%），`DupTasks=0`、`XPENDING=0`。
- **`SIGKILL` 混沌演练（`docs/CHAOS_DRILL_REPORT.md`，Drill `79fe5ff5`）**：35 并发 Webhook（20 重复 + 15 唯一）下强杀 Worker，容器重启 `3.75s`，全链路收敛 `36.40s`，`dedup_incidents=1`、`running=0`、`outbox_pending=0`、`XPENDING=0`。

---

## 5. Helm 验证状态与后续生产演进需求

- **Helm 当前状态**：`charts/aiops-agentmesh` 已通过 `test_phase91_helm_chart.py` 与 GitHub CI `helm lint --strict` + 全量 `helm template`（含 HPA/PDB/Ingress）。**本地 Windows 无运行中的 K8s 集群（`BLOCKED`），尚未完成真实集群 `helm install`/升级/回滚/HPA/PDB 实测**。
- **后续运维协同建设项**：多节点 K8s 集群部署、外部托管/HA PG16 与 Redis Sentinel、Argo CD GitOps（人工审批 Sync）、Shadow Traffic 影子流量试运行与灰度切流（`10% -> 50% -> 100%`）。

---

## 6. 待专业运维定义的企业标准（全部标记为：待评审）

> 以下指标不得由研发单方面拍板，需专业运维与业务方联合确认后固化：

| 维度 | 待评审项 | 当前状态 |
| :--- | :--- | :---: |
| **SLO / 可用性** | 控制面 API 可用性目标（如 99.9%）、诊断 P95 响应时延目标 | **待专业运维评审** |
| **容灾 RTO / RPO** | 生产级 PG16 故障切换与 PITR 恢复目标（当前研发参考草案：RTO $\le 15\text{min}$、RPO $\le 5\text{min}$） | **待专业运维评审** |
| **容量与扩缩容** | `backend-api`/`backend-worker` 生产副本数、CPU/内存 Request/Limit 及 HPA 阈值 | **待专业运维评审** |
| **值班与升级（On-Call）** | 告警分级响应 SLA、凌晨 `NEEDS_HUMAN_REVIEW` / `UNKNOWN` 状态升级链路与值班交接机制 | **待专业运维评审** |
