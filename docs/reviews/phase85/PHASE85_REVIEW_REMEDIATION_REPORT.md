# AIOps-AgentMesh Phase 8.5 — 跨专业评审整改与隔离预发准入报告

- **日期**：2026-12-07
- **评审输入来源**：网安工程师、网络工程师、SRE/DBA 工程师及 PM 联合评审意见
- **核心原则**：暂停非必要新功能开发，优先修复安全、可靠性和部署真实缺陷；默认保持隔离预发只读模式，严禁开放真实企业生产写操作。

---

## 1. 跨专业评审问题追踪与根因修复矩阵

| 问题编号 | 提出方 | 原始问题与源码定位 | 根因分析与影响范围 | 修复方案（修改文件） | RED → GREEN 验证结果 |
| :---: | :--- | :--- | :--- | :--- | :---: |
| **SEC-01** | 网安 | `orchestrator.py` 审批计划仅锁 `tool_name`/`target_resource`，未锁定具体数据库名、`PID + backend_start` 与目标数量；`tools.py` 执行时可能自动选取新会话 | 审批对象与实际操作对象可能不一致，存在 PID 复用或目标扩大风险 | `backend/app/agents/tools.py` 新增 `approved_targets` + `approved_target_count` 严格校验：核验 `current_database()`、`pid`、`backend_start` 与目标数量，任何偏移均 Fail-Closed 抛 `PolicyViolationError` 要求重新审批（禁止自动替代）；明确剩余 TOCTOU 风险（检查与 `pg_terminate_backend` 之间仍存在微秒级竞态，不可宣称原子安全） | `test_sec01_target_binding_blocks_db_mismatch_pid_reuse_and_expansion` **RED → GREEN** |
| **SEC-02** | 网安 | 高危会话终止后、结果写回前 Worker 崩溃，接手 Worker 或 `LeaseWatchdog` 会将其重新入队导致重复执行不可逆写操作 | `LeaseWatchdog.reclaim_expired_leases()` 对 `EXECUTOR` 未区分“已持久化执行意图”，`attempt_count < max_attempts` 时直接重排 | `backend/app/agents/orchestrator.py` + `reliability.py`：引入 `approval.status == "EXECUTING_INTENT"` 执行意图态；`LeaseWatchdog` 与接手 Worker 遇 `EXECUTING_INTENT` 严禁自动重试，直接将任务置 `FAILED`、故障单升级 `NEEDS_HUMAN_REVIEW` 并写入 `EXECUTION_OUTCOME_UNKNOWN_HUMAN_REQUIRED` 审计；明确声明 Fencing Token 不等于外部副作用 exactly-once | `test_sec02_crash_before_writeback_never_reexecutes_and_escalates_human_review` **RED → GREEN** |
| **SEC-03** | 网安 / PM | 停写开关仅依赖静态环境变量 `ENABLE_LIVE_REMEDIATION`，需重启容器且未统一覆盖 API `/execute`、Worker 与重放入口 | 紧急情况下无法跨多副本即时停写，且 API 直接执行入口可能绕过 | 新增 `backend/app/agents/write_gate.py`（PG16 `safety_write_controls` 表多副本可见，表不可达时 **Fail-Closed 视为停写生效**）；统一拦截 API `/execute`、Worker `_execute_approved_remediation`；新增 `GET/POST /api/v1/safety/write-stop`（`SRE_APPROVER` 权限 + 审计日志）；明确区分禁止新操作与不可撤销在途不可逆操作 | `test_sec03_emergency_write_stop_blocks_api_and_worker_fail_closed` **RED → GREEN** |
| **SEC-04** | 网安 | `.github/workflows/cd.yml` 推送正式 Release 镜像前未执行 Trivy 扫描，且未将扫描报告与不可变镜像 `digest` 绑定 | 存在未经扫描镜像直接发布至 GHCR 的供应链缺口 | `.github/workflows/cd.yml` 改为“先本地构建候选镜像 (`load: true, push: false`) → `aquasecurity/trivy-action@v0.36.0` 阻断门禁 (`exit-code: 1`) → 通过后推送 GHCR 并输出含 `image_digest`/`run_id`/`scanner` 的 `image-attestation-*.json` 上传 90 天 Artifact” | `test_sec04_cd_workflow_runs_trivy_before_push_and_records_digest` **RED → GREEN** |
| **NET-01** | 网络 | Compose Nginx 已拦 `/metrics` 并关 SSE 缓冲，但 `charts/aiops-agentmesh/templates/ingress.yaml` 仍将 `/metrics` 暴露到对外 Ingress | 启用 Helm Ingress 时 `/metrics` 绕过 Nginx 直接对外暴露 | 移除 `ingress.yaml` 中 `- path: /metrics`，Prometheus 仅通过内部 ClusterIP Service `:8016/metrics` 抓取；在 `ingress.yaml` 默认添加 `proxy-buffering: "off"` 与 `proxy-read-timeout: "3600"` SSE 注解 | `test_net01_helm_ingress_does_not_expose_metrics_publicly` **RED → GREEN** |
| **SRE-01** | SRE/DBA | `migration-job.yaml` 为 `pre-install` Hook 却引用普通 `ConfigMap`，空 Namespace 首次安装会因 `ConfigMap` 尚未创建而卡死 | 空环境首次 `helm install` 失败 | `charts/aiops-agentmesh/templates/migration-job.yaml` 移除 `configMapRef`，改为内联 `.Values.config` 环境变量并仅引用预创建的 `existingSecret`（或非生产内联 `DATABASE_URL`）；同步声明 Helm rollback 不会自动回滚已执行的数据库 Schema 迁移 | `test_sre01_helm_migration_job_and_api_probes` + `test_phase91_helm_chart.py` **RED → GREEN** |
| **SRE-02** | SRE/DBA | `/api/v1/health` 强绑定 Redis 且被 liveness/readiness 共用，Redis 故障会导致 API Pod 被摘流甚至重启 | Redis 故障时即使 PG16 正常也无法查故障单、审批和审计记录 | `backend/app/api/routes.py` 拆分 `/api/v1/health/live`（零外部依赖，恒返 200）、`/api/v1/health/ready`（仅 PG16 强依赖，Redis 异常时返回 200 + `redis="degraded"` + `degraded_features`）；`deployment-backend-api.yaml` 分别指向 `/health/live` 与 `/health/ready` | `test_sre02_redis_outage_keeps_live_ready_and_readonly_queries_200` **RED → GREEN** |
| **SRE-03** | SRE/DBA | 此前 `919 ms` 仅是本地 `pg_restore` 导入耗时，缺少恢复后针对 PG16 权威状态的任务对账机制 | 数据库切换/恢复后盲目重放全部任务可能导致重复高危写 | 新增 `backend/app/agents/reconciliation.py` 与 `POST /api/v1/reliability/reconcile`（`SRE_APPROVER`）：PG16 为权威源，陈旧 `RUNNING` 只读任务安全重入队，含 `EXECUTING_INTENT` 的写任务**严禁自动重放**，升级 `NEEDS_HUMAN_REVIEW` 并记录 `POST_RESTORE_UNKNOWN_WRITE_HUMAN_REQUIRED` | `test_sre03_post_restore_reconciliation_escalates_unknown_writes_only` **RED → GREEN** |

---

## 2. 自动化回归与故障注入验证证据

- **Phase 8.5 专项 RED → GREEN 闭环**：`backend/tests/test_phase85_review_remediation.py`（8 项）修复前 **8 failed in 4.68s** → 修复后 **8 passed**（与 `test_phase91_helm_chart.py` 合计 `11 passed in 5.12s`）。
- **全量后端回归（真实 PG16 + Redis 7，`LLM_PROVIDER=mock`）**：**123 passed in 80.57s（0 failed, 0 skipped）**。
- **指标口径澄清（SRE-03）**：Phase 8.4 记录的 `919 ms` 仅为本地小数据量 `pg_restore` 逻辑导入耗时，**不代表企业生产 RTO**；生产 RTO 必须计入故障发现、实例拉起、恢复导入、任务对账（`/reliability/reconcile`）与业务验证全过程，RPO 需结合物理备份与连续 WAL 归档按恢复后的故障单/审批/任务对账结果度量。

---

## 3. 尚需跨专业协作方确认的事项

1. **网安工程师**：提供企业正式 OIDC IdP 配置（角色与撤权规范）、模型外发允许字段红线、需双人复核的高危写操作清单，并在预发环境双 API 副本上验收真实企业账号登录/撤权及实际发布镜像 digest 扫描报告。
2. **网络工程师**：确认预发/生产内网域名、TLS 证书、企业 WAF 对 SSE 长连接的放行与缓冲策略，以及 K8s `NetworkPolicy` 出口白名单（A2A / IdP / 模型网关可达，其余出站拒绝）。
3. **SRE / DBA 与业务方**：选定一个试点服务、告警峰值与可接受中断窗口；提供预发 K8s Namespace 执行真实空环境首次 `helm install` / 升级 / 回滚、真实 Redis 停服降级观测及主从切换后的任务对账演练，并正式定义企业 SLO/RTO/RPO。

---

## 4. 回滚方案

- **代码回滚**：本次新增的 `safety_write_controls` 表为幂等自建独立表，无破坏性 Alembic 迁移；回滚直接 `git revert <phase85-commit-sha>` 重建镜像即可，不触碰持久化数据卷。
- **运行时应急停写**：`POST /api/v1/safety/write-stop`（`{"enabled": true}`）可跨所有副本立即阻断全部新发起的高危写操作（API + Worker），无需重启容器。

---

## 5. 三项独立准入结论

| 评审维度 | 结论 | 核心依据 |
| :--- | :---: | :--- |
| **1. 隔离环境研发验证** | **PASS** | 网安/网络/SRE 提出的 8 项核心缺陷全部完成 RED → GREEN 闭环与全量自动化回归，验证了目标绑定、`EXECUTING_INTENT` 防重执行、全入口停写、CD 扫描门禁、Ingress 隐藏 `/metrics`、Helm 首次安装依赖修复、Redis 降级与恢复后任务对账。 |
| **2. 企业预发只读诊断准入** | **CONDITIONAL GO** | 应用层只读诊断、Redis 降级可读、Ingress 安全与 OIDC 适配已就绪；需待业务方指定试点服务、SRE 提供预发 Namespace、网络确认内网入口/出口策略并完成现场只读联调后正式接入。 |
| **3. 真实生产写操作准入** | **NO-GO（默认禁止）** | 严格遵循三方共识：必须先在预发跑通只读链路，并在真实预发集群完成“审批目标锁定、Worker 崩溃接管防重执行、全入口紧急停写”三项现场演练及网安/网络/SRE/业务方四方正式签收后，方可重新评估放开条件。 |
