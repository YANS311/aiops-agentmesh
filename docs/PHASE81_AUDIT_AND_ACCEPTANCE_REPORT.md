# AIOps-AgentMesh Phase 8.1 — 真实基线审计、安全加固与端到端验收报告

- **审计日期**：2026-12-07
- **基线 Commit**：`7150895`（`main` 分支）
- **环境范围**：本地隔离测试环境（PG16 `127.0.0.1:5436/aiops_mesh_test` + Redis 7 `127.0.0.1:6386/1`）及本地 Docker 生产编排（`docker-compose.prod.yml`，保留 `pg16_prod_data` / `redis_data` 持久化卷）

---

## 1. 当前项目真实基线审计报告

基于代码逐行审查、CI/CD 配置核查与本次实测结果（不轻信历史报告）：

| 能力域 | 状态标记 | 真实代码与实测依据 |
| :--- | :---: | :--- |
| 异步任务调度（PG16 `SKIP LOCKED` + 心跳租约 + Fencing Token） | `LIVE_VERIFIED` | `orchestrator.py` / `repositories.py` 实现，91 项 `pytest` 含并发抢占、Watchdog 回收与 Fencing 验证通过 |
| 零丢事件总线（Transactional Outbox + Redis Streams + DLQ） | `LIVE_VERIFIED` | `reliability.py` / `routes.py` 实现，Redis AOF 开启，半失败幂等与毒丸 DLQ Fail-Closed 重放通过 |
| RBAC 静态 Bearer 鉴权（`VIEWER` / `SRE_APPROVER`） | `TESTED` | `rbac.py` 已升级 `hmac.compare_digest` 常量时间比较；但静态 Token 尚未替换为企业 OIDC/JWT |
| 审批门禁（TTL + `execution_plan_hash` + PolicyGuard） | `LIVE_VERIFIED` | 本阶段修复了 Worker 异步执行路径漏检 `execution_plan_hash` 与 TTL 的 TOCTOU 缺陷并验证通过 |
| LIVE 诊断探针真实性（PG16 / Redis 7 / Loki / Tempo） | `LIVE_VERIFIED` | 本阶段彻底移除 PG/Redis `mock_fallback` 假数据回退，统一输出 `RunningMode` / `ExecutionStatus` / `VerificationResult` 三维语义 |
| LIVE 高危自愈（白名单 `pg_terminate_backend` + 独立 Post-Check） | `LIVE_VERIFIED` | 4 重白名单防线 + 参数类型校验 + 独立 Post-Check（修复了 `NO_MATCHING_TARGET` 与锁未解除假阳性 `VERIFIED`） |
| Alertmanager Webhook 认证、去重与限流 | `TESTED` | 支持原生 Bearer、原生 Basic Auth 与 HMAC-SHA256，支持 PG 咨询锁指纹去重与滑动窗口限流（429） |
| A2A Peer 注册/发现与 SSRF 防护 | `TESTED` | 本阶段新增 `A2A_ALLOWED_HOSTS` / `A2A_ALLOWED_PORTS` 白名单、元数据 IP 阻断与禁用重定向 |
| `/metrics` 暴露面收敛与 PG 锁指标 | `LIVE_VERIFIED` | `frontend/nginx.conf` 已阻断公网 `/metrics`（返回 403）；后端新增 `aiops_pg_waiting_locks` 与可选 `METRICS_AUTH_TOKEN` |
| 控制台多路由与 PG16 服务端分页 | `LIVE_VERIFIED` | React Router 4 路由 + 5 个 PG16 复合索引（Alembic `0007`），83+ 回归与真实浏览器 E2E 通过 |
| AgentEval 混合评测与回归对比 | `TESTED` | Rule (60%) + LLM-as-a-Judge (40%) + QCP + 决策树；当前 `EVAL_BENCHMARK_REPORT.md` 仅 6 条 Mock 样本 |
| K8s Helm Chart 与 GitHub Actions CI/CD | `PARTIAL` | `charts/aiops-agentmesh` 过 `helm lint` / `helm template`；CI 含 `Gitleaks`，但缺 `Trivy` / `pip-audit` 与真实 K8s 集群实测 |
| 企业级 OIDC/Keycloak、K8s HA（CNPG/Sentinel）、PITR 容灾 | `NOT_IMPLEMENTED` / `BLOCKED` | 需网安与专业运维侧提供身份源、高可用集群及外部 Secret 基础设施 |

---

## 2. LIVE 工具真实性审计清单

本阶段在 `backend/app/agents/semantics.py` 中明确拆分三正交维度：`RunningMode`（`MOCK` / `LIVE`）、`ExecutionStatus`（`EXECUTED` / `SIMULATED` / `NO_MATCHING_TARGET` / `FAILED` / `EVIDENCE_UNAVAILABLE`）、`VerificationResult`（`VERIFIED` / `FAILED` / `UNKNOWN` / `NOT_APPLICABLE`），保留 `EvidenceSource` / `ExecutionOutcome` 向后兼容。

| 工具名 | 权限级别 | LIVE 实现路径 | 异常/依赖缺失行为（修复后） | MOCK/LIVE 隔离 |
| :--- | :--- | :--- | :--- | :---: |
| `inspect_pg_stat_activity` | `READ_ONLY` | 真实查询 `pg_stat_activity` | 返回 `EVIDENCE_UNAVAILABLE`/`FAILED` + 空指标（已移除 `mock_fallback`） | 严格隔离 |
| `inspect_pg_locks` | `READ_ONLY` | 真实查询 `pg_locks` + `pg_blocking_pids` | 返回 `EVIDENCE_UNAVAILABLE`/`FAILED` + 空指标（已移除 `mock_fallback`） | 严格隔离 |
| `inspect_redis_hotkeys` | `READ_ONLY` | 真实查询 Redis `INFO` + `SLOWLOG` | 返回 `EVIDENCE_UNAVAILABLE`/`FAILED` + 空指标（已移除 `mock_fallback`） | 严格隔离 |
| `query_service_error_logs` / `query_slow_sql_logs` / `query_gateway_latency_logs` | `READ_ONLY` | 真实 `LokiClient` LogQL 查询 | `log_source_available=False` + 空 `entries`（零伪造日志） | 严格隔离 |
| `query_tempo_bottlenecks` | `READ_ONLY` | 真实 `TempoClient` 慢/错 Trace 搜索 | `trace_source_available=False` + 空 `bottleneck_spans`（零伪造 Span） | 严格隔离 |
| `delegate_a2a_diagnosis` | `READ_ONLY` | `A2AClient` 发现与委托（禁用重定向 + SSRF 白名单） | 返回 `DEGRADED`/`UNREACHABLE`/`FAILED` | 严格隔离 |
| `cancel_blocking_backend_pid` / `terminate_idle_in_tx_and_recycle_pool` | `HIGH_RISK_WRITE` | `ENABLE_LIVE_REMEDIATION=true` 时 4 重白名单 + 真实 `pg_terminate_backend` | 缺审批/越界 PID/非白名单/超管全部 Fail-Closed 抛异常；`NO_MATCHING_TARGET` 判 `UNKNOWN` | 严格隔离 |
| `enable_singleflight_and_prewarm_hotkey` / `create_neo4j_index_and_throttle_cypher` / `tune_rag_retrieval_and_enable_degrade` | `HIGH_RISK_WRITE` | 当前无真实执行器，显式标为 `SIMULATED` | 永不伪造 `VERIFIED`，审计明确标注 `simulated=True` | 严格隔离 |

---

## 3. 安全风险及修复记录

| 编号 | 风险点 | 审计发现（修复前） | 修复方案 | 修改文件 |
| :---: | :--- | :--- | :--- | :--- |
| **D1** | LIVE 探针静默伪造数据 | `db_session`/`redis_client` 为空时返回 `mock_fallback` 硬编码假 PID 与连接数 | 移除 `mock_fallback`，异常/缺失统一返回 `EVIDENCE_UNAVAILABLE`/`FAILED` + 空指标 | `backend/app/agents/tools.py`, `semantics.py` |
| **D2** | Post-Check 假阳性 `VERIFIED` | `NO_MATCHING_TARGET` 或锁仍未解除（`waiting_locks > 0`）时仍返回 `VERIFIED` | `NO_MATCHING_TARGET` / 探针不可用返 `UNKNOWN`；`waiting_locks > 0` 返 `FAILED` | `backend/app/agents/tools.py` |
| **D3** | Worker 异步执行 TOCTOU 绕过 | `_execute_approved_remediation` 未重校验 `execution_plan_hash`、`tool_name` 一致性与 `expires_at` | 在 Worker 执行前强制重检 TTL、工具名与 SHA256 计划哈希；失败置 `max_attempts = attempt_count` 禁重试 | `backend/app/agents/orchestrator.py` |
| **D4** | A2A 注册/发现 SSRF 风险 | `_validate_peer_base_url` 放行任意 `http/https` 地址，实测向 `169.254.169.254` 发出真实外连 | 引入 `A2A_ALLOWED_HOSTS` + `A2A_ALLOWED_PORTS` 白名单、强制阻断云元数据/链路本地/内嵌凭证、`follow_redirects=False` | `backend/app/api/routes.py`, `a2a/client.py`, `config.py` |
| **D5** | `/metrics` 公网暴露 | `frontend/nginx.conf` 直接将 `/metrics` 反代至 `backend-api:8016/metrics` | Nginx 层对 `/metrics` 返回 `403`；后端新增可选 `METRICS_AUTH_TOKEN` 与 `aiops_pg_waiting_locks` | `frontend/nginx.conf`, `main.py`, `metrics.py` |
| **D6** | Token 比较与 Webhook 认证/限流 | `rbac.py` 使用 `==`；Webhook 未支持 Alertmanager 原生 Basic Auth 且缺少速率限制 | `rbac.py` 改用 `hmac.compare_digest`；Webhook 支持原生 Basic Auth + Bearer + HMAC 与滑动窗口限流（429） | `backend/app/auth/rbac.py`, `api/routes.py` |
| **D7** | 高危执行参数校验不足 | `target_pids` 传入非法字符串/负数时抛未捕获 `ValueError` | 强制校验所有 PID 为正整数（非 `bool`/`str`/`<=0`），非法即 Fail-Closed 抛 `PolicyViolationError` | `backend/app/agents/tools.py` |

---

## 4. 测试用例设计矩阵（`backend/tests/test_phase81_audit_and_security.py`）

| Case ID | 关联需求 | 测试目标 | 前置条件 | 输入数据 | 执行步骤 | 预期结果 | 独立断言依据 | 实际结果 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| `TC-LIVE-01` | LIVE 真实性 | 依赖缺失时不回退 Mock 假数据 | `db_session=None`, `redis_client=None` | `{"service_name": "order-svc"}` | 调用 3 个 LIVE 探针 | `execution_status=EVIDENCE_UNAVAILABLE`, `probe_available=False`, 空指标 | 返回字典字段直接断言 | **PASS**（RED→GREEN） |
| `TC-LIVE-02` | Post-Check 独立性 | 拒绝 `NO_MATCHING_TARGET`/探针不可用/锁未解除返回 `VERIFIED` | `slow_sql_lock_contention` 故障单 | `NO_MATCHING_TARGET` / 空会话 / `waiting_locks=2` | 调用 `run_remediation_post_check` | 分别返回 `UNKNOWN` / `UNKNOWN` / `FAILED` | `outcome` 与 `verification_result` 断言 | **PASS**（RED→GREEN） |
| `TC-SEC-01` | 计划哈希防篡改 | 审批后篡改 `action_plan` 时 Worker 拒绝执行且不重试 | 审批通过、EXECUTOR 任务入队 | 修改 DB 中 `target_resource` | 运行 `worker.run_until_quiescent()` | Incident=`FAILED`、`execution_result=None`、`max_attempts==attempt_count` | PG16 `incidents`/`remediation_approvals`/`trace_events` 断言 | **PASS**（RED→GREEN） |
| `TC-SEC-02` | TOCTOU TTL 防护 | 审批后队列等待超期时 Worker 拒绝执行 | 审批通过、EXECUTOR 任务入队 | 将 `expires_at` 置为 `-60s` | 运行 `worker.run_until_quiescent()` | Incident=`EXPIRED`、Approval=`EXPIRED`、`APPROVAL_EXPIRED` 审计 | PG16 状态与 Trace 断言 | **PASS**（RED→GREEN） |
| `TC-SEC-03` | A2A SSRF 防护 | 拦截云元数据/DB/Redis/外部未授权主机，放行授权内网 Peer | 默认 `A2A_ALLOWED_HOSTS=guidance-a2a-adapter` | 8 类恶意 URL + 1 个合法内网 URL | 分别调用 `/a2a/peers/discover` 与 `/a2a/peers` | 8 类恶意 URL 全部 `400/403`；合法内网 Peer 返回 `200` | HTTP 状态码与 `MockTransport` 未触发外连断言 | **PASS**（RED→GREEN） |
| `TC-SEC-04` | Webhook 原生认证与限流 | 支持 Alertmanager 原生 Basic Auth，超限返 429 | `webhook_rate_limit_per_minute=2` | 错误 Basic / 合法 Basic × 3 次 | 调用 `/api/v1/webhooks/alertmanager` | 错误 Basic `403`；前 2 次 `200`；第 3 次 `429` | HTTP 状态码断言 | **PASS**（RED→GREEN） |
| `TC-SEC-05` | `/metrics` 暴露面与锁指标 | Nginx 禁止公网反代 `/metrics`，后端支持 Token 与锁指标 | `metrics_auth_token` 配置 | 读取 `nginx.conf` + 请求 `/metrics` | 无 Token 与带 Token 请求 | `nginx.conf` 不含 `/metrics` 反代；无 Token `401`；带 Token `200` 且含 `aiops_pg_waiting_locks` | 文件内容与 Prometheus 文本断言 | **PASS**（RED→GREEN） |
| `TC-SEC-06` | 工具参数安全校验 | 非法 PID（负数/0/字符串）触发 Fail-Closed | `enable_live_remediation=True` | `[-1]`, `[0]`, `["not-an-int"]`, `[1, -99]` | 调用 `_live_pg_terminate_whitelisted_backends` | 全部抛出 `PolicyViolationError` | 异常类型断言 | **PASS**（RED→GREEN） |

---

## 5. 自动化测试及缺陷复现证据（RED → GREEN → REGRESSION）

1. **RED 阶段（修复前复现）**：
   - 运行 `pytest tests/test_phase81_audit_and_security.py -v`：**8 failed in 4.75s**。
   - 关键复现证据：
     - `TC-LIVE-01`：`pg_stat_activity illegally fell back to mock_fallback`（返回伪造 `total_connections: 200, suspect_pids: [31042, 31088, 31109]`）。
     - `TC-LIVE-02`：`AssertionError: assert 'VERIFIED' == 'UNKNOWN'`（`NO_MATCHING_TARGET` 被误标为 `VERIFIED`）。
     - `TC-SEC-01` / `TC-SEC-02`：日志显示 `Completed agent task role=EXECUTOR status=COMPLETED`（篡改计划和过期审批均被 Worker 执行）。
     - `TC-SEC-03`：日志显示 `HTTP Request: GET http://169.254.169.254/latest/meta-data/.well-known/agent.json`（真实发生 SSRF 外连）。
     - `TC-SEC-05`：`frontend/nginx.conf` 明确存在 `proxy_pass http://backend-api:8016/metrics`。
2. **GREEN 阶段（修复后验证）**：
   - 运行 `pytest tests/test_phase81_audit_and_security.py -v`：**8 passed in 4.59s**。
3. **REGRESSION 阶段（全量回归）**：
   - 运行 `pytest -v`（真实 PG16 + Redis 7，`LLM_PROVIDER=mock`）：**91 passed in 62.14s（0 failed, 0 skipped）**。

---

## 6. 真实故障端到端闭环验收（PostgreSQL 16 行锁阻塞）

在隔离测试环境（`127.0.0.1:5436/aiops_mesh_test`，非超管角色 `target_order_user`，`application_name='target_order_svc'`）执行真实行锁注入与闭环验证：

| 链路节点 | 状态 | 实测证据 |
| :--- | :---: | :--- |
| 1. 真实 PG16 行锁故障注入 | `LIVE_VERIFIED` | `BLOCKER_PID=13599` 持有 `FOR UPDATE` 行锁，`WAITER_PID=13600` 真实阻塞 |
| 2. Prometheus 指标变化（`/metrics`） | `LIVE_VERIFIED` | `aiops_pg_waiting_locks` 由 `0.0` 升至 **`1.0`**；规则 `AIOpsPgLockContention` 已写入 `alerts.yml` |
| 3. Alertmanager 独立进程推送 | `BLOCKED` | 本次仅运行核心隔离环境，未启动 `docker-compose.observability.yml` 中的 Prometheus/Alertmanager 独立容器 |
| 4. Webhook 接入与认证 | `LIVE_VERIFIED` | `POST /api/v1/webhooks/alertmanager`（Bearer 鉴权）返回 `200`，创建故障单 `3cff68f5-6fe1-4ab5-a34b-fea619e320ef` |
| 5. 任务调度与真实 LIVE 证据采集 | `LIVE_VERIFIED` | `pg16-live:pg_locks` 实测采集 `waiting_locks=1, blocking_pids=[13599]`（`blocker_pid_in_ev=True`） |
| 6. 真实 LLM 诊断推理 | `PARTIAL` | 本地验收使用 `LLM_PROVIDER=mock`（未消耗外部付费 DeepSeek API；此前 Phase 2 离线评测已验证 `deepseek-chat`） |
| 7. 未审批高危写拦截 | `LIVE_VERIFIED` | `POST /api/v1/incidents/{id}/execute` 返回 **`403 Forbidden`**（`Direct /execute blocked Fail-Closed`） |
| 8. 计划篡改/过期拦截 | `LIVE_VERIFIED` | `TC-SEC-01` / `TC-SEC-02` 在真实 PG16 中验证 Worker 异步路径 Fail-Closed 拦截 |
| 9. 人工审批与白名单受控自愈 | `LIVE_VERIFIED` | `SRE_APPROVER` 审批 `200`，真实执行 `pg_terminate_backend(13599)`（仅命中 `target_order_svc`） |
| 10. 独立 Post-Check 与数据库恢复 | `LIVE_VERIFIED` | `OUTCOME=VERIFIED`，`WAITER_COMMITTED=True`，`aiops_pg_waiting_locks` 回落至 **`0.0`** |
| 11. 审计记录与 Trace 追溯 | `LIVE_VERIFIED` | 完整写入 **14 条** `TraceEvent` 审计轨迹 |

---

## 7. 尚需网安、网络架构与专业运维人员协作的事项

1. **网络安全团队（InfoSec）**：
   - 将静态 Bearer Token 替换为企业统一 **OIDC / Keycloak JWT** 与细粒度 RBAC 角色映射。
   - 对接企业密钥管理（K8s Secrets / Vault），并在 CI 中补齐 **`Trivy`**（镜像 CVE 扫描）与 **`pip-audit`**（依赖漏洞门禁）。
   - 评审 `A2A_ALLOWED_HOSTS` / `A2A_ALLOWED_PORTS` 生产白名单与审计日志不可篡改归档策略。
2. **网络架构与平台运维（SRE / Ops）**：
   - 搭建生产级 **Kubernetes HA** 数据层（CloudNativePG/RDS 主从 + Redis Sentinel/Cluster）并执行 **PG16 PITR** 备份恢复演练固化 RTO/RPO。
   - 在目标集群部署 **Argo CD GitOps**（人工审批 Sync）与 **Prometheus/Alertmanager/Loki/Tempo/Grafana** 完整可观测栈，完成端到端真实告警链路联调。
   - 规划并执行生产前 **Shadow Traffic 影子流量试运行** 与灰度切流预案。

---

## 8. 回滚方案

- **代码回滚**：本次加固不涉及数据库 Schema 破坏性变更（零新增 Alembic 迁移），若需回滚直接执行 `git revert <phase81-commit-sha>` 并重新构建镜像即可，完全保留现有 `pg16_prod_data` 与 `redis_data` 数据卷。
- **配置回滚**：A2A 白名单与 Webhook 限流均通过环境变量控制（`A2A_ALLOWED_HOSTS`、`A2A_ALLOWED_PORTS`、`WEBHOOK_RATE_LIMIT_PER_MINUTE=0`、`METRICS_AUTH_TOKEN=""`），支持无代码变更快速降级。

---

## 9. 最终 GO / NO-GO 结论

| 评审维度 | 结论 | 核心依据 |
| :--- | :---: | :--- |
| **预生产 / 隔离联调环境准入** | **CONDITIONAL GO** | 7 项代码级真实性与安全缺陷全部完成 RED→GREEN 闭环，91 项后端回归 0 失败，隔离 PG16 行锁注入→采集→拦截→审批→自愈→Post-Check 验证通过。 |
| **正式生产环境上线（Production Go-Live）** | **NO-GO** | 仍存在外部环境与跨团队阻断项：静态 Token 尚未切 OIDC、Prometheus/Alertmanager 叠加层与真实付费 LLM 全链路未联合演练、单实例 PG16/Redis 尚未切 K8s HA + PITR 容灾，需完成网安与专业运维联合评审后再放行。 |
