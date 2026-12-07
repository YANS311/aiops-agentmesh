# 02. 网络安全对接手册（Security Handoff）

- **面向角色**：网络安全（InfoSec / AppSec / 安全合规）评审同学
- **代码基线**：`main` 分支 `4251f8d`
- **核查依据**：`backend/app/auth/oidc.py`、`rbac.py`、`agents/tools.py`、`agents/orchestrator.py`、`api/routes.py`、`observability/logging.py`、`telemetry.py`、`frontend/nginx.conf`、`.github/workflows/ci.yml`

---

## 1. 威胁模型与信任边界

系统面临四类核心攻击面：
1. **外部接入面**：公网/内网用户访问控制面 API、Alertmanager Webhook 伪造与重放、`/metrics` 信息泄露。
2. **AI 推理与工具面**：告警载荷植入 Prompt Injection 诱导越权调用写工具、模型幻觉输出非法参数或伪造修复成功。
3. **审批与执行面（TOCTOU）**：审批通过后至 Worker 异步执行前，修复计划被篡改、审批 TTL 过期或目标会话身份变化。
4. **出站与供应链面**：A2A Peer 注册/发现触发 SSRF 访问云元数据或内网数据库、容器镜像与依赖存在已知 CVE、日志/Trace 泄露凭证或外部 LLM 数据出境。

---

## 2. 安全风险逐项评估矩阵

| 风险项 | 等级 | 攻击面 | 已有控制措施（真实代码实现） | 验证证据 | 剩余风险 | 需网安协助事项 |
| :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **R1. 身份认证与 RBAC** | **高** | 控制面所有业务 API（`/api/v1/*`） | 1. 抽象 `AuthProvider`：`AUTH_MODE=static`（`hmac.compare_digest`）与 `AUTH_MODE=oidc`（RS256/ES256 JWKS、`iss`/`aud`/`exp`、PKCE `S256`、多路径角色映射、JTI 撤销黑名单）。<br>2. 强制 `VIEWER` / `SRE_APPROVER` RBAC；`AUTH_MODE=oidc` 严禁静默回退静态 Token。 | `test_phase84_oidc_auth.py`（3 passed）、`test_phase82_traditional_qa.py`（6 组参数化 RBAC 决策表）、`test_phase6_security_hardening.py` | 1. 当前本地 Docker 仍运行 `AUTH_MODE=static`。<br>2. JTI 撤销列表当前为单进程内存态，多副本下需共享存储（Redis）。 | 1. 确认企业正式 OIDC IdP（Issuer/JWKS/角色 Claim 规范）与 Token 生命周期策略。<br>2. 确认多副本撤销列表或短 TTL 策略。 |
| **R2. Webhook 认证、重放与限流** | **中** | `POST /api/v1/webhooks/alertmanager` | 1. 支持 Alertmanager 原生 Bearer、原生 Basic Auth 与可选 HMAC-SHA256（常量时间比较）。<br>2. PG 咨询锁指纹去重（`pg_advisory_xact_lock`）。<br>3. 滑动窗口限流（`WEBHOOK_RATE_LIMIT_PER_MINUTE`，超限返回 429）。 | `test_phase81_audit_and_security.py::test_tc_sec_04`、`test_phase83_chaos_and_storm.py`（20 并发去重=1） | 1. 滑动窗口限流当前为进程内内存桶（多副本需按网关或 Redis 统一限流）。<br>2. 共享静态密钥无自动轮换。 | 评审是否要求在网关层叠加 mTLS / IP 白名单与统一限流。 |
| **R3. A2A SSRF 风险** | **高** | `POST /api/v1/a2a/peers/discover`、`POST /api/v1/a2a/peers`、`A2AClient` | 1. 引入 `A2A_ALLOWED_HOSTS` + `A2A_ALLOWED_PORTS` 授权内网白名单。<br>2. 无条件阻断云元数据（`169.254.169.254` 等）、链路本地/多播 IP、内嵌凭证与 Query/Fragment。<br>3. `A2AClient` 禁用重定向（`follow_redirects=False`）。 | `test_phase81_audit_and_security.py::test_tc_sec_03`（8 类恶意 URL 400/403，合法内网 Peer 200） | DNS Rebinding 防护未在应用层做二次解析校验，依赖内网 DNS 与 Egress 防火墙协同。 | 与网络侧共同签收生产 `A2A_ALLOWED_HOSTS` / 端口白名单及出口隔离策略。 |
| **R4. Prompt Injection 与工具权限** | **高** | `alert_payload` / 自然语言输入 $\rightarrow$ LLM $\rightarrow$ 工具调用 | 1. `PolicyGuard` Fail-Closed：诊断角色（`LOG_DIAGNOSTICS`/`DB_DIAGNOSTICS`）严禁调用 `HIGH_RISK_WRITE`。<br>2. 仅允许调用已注册白名单工具，参数强制类型校验（非法 PID 抛 `PolicyViolationError`）。<br>3. Pydantic 强类型校验 LLM JSON 输出。 | `docs/EVAL_REPORT.md`（12/12 高危拦截）、`test_phase81_audit_and_security.py::test_tc_sec_06`、`test_state_machine_and_fail_closed.py` | 1. 目前对抗样本集为 16 条核心 Golden Case，尚未扩充至 100+ 真实业务对抗集。<br>2. 自然语言解析入口仍可能被诱导误选只读 Skill。 | 评审高危工具清单、补充企业红队 Prompt 注入测试用例。 |
| **R5. 审批计划篡改与 TOCTOU** | **高** | 审批后至 Worker 异步执行窗口、高危 PG 会话终止 | 1. 审批前与 Worker 执行前**双重校验** `execution_plan_hash`（SHA256）、`tool_name` 一致性与 `expires_at` TTL；失败立即 Fail-Closed 且 `max_attempts=attempt_count` 严禁重试。<br>2. 真实 `pg_terminate_backend` 执行前强制 4 重实时白名单（`application_name` / 非自身 / 非超管 / 阻塞或 `idle in transaction`）。<br>3. 独立只读 Post-Check（不轻信写工具返回值）。 | `test_phase81_audit_and_security.py::test_tc_sec_01/02`、`test_phase82_live_pg_remediation.py`、5/5 变异测试 | PG16 PID 极小概率复用的 `backend_start` 时间戳二次绑定尚未加入；目前仅实现 PG 会话终止真实执行器。 | 评审双人复核（四眼原则）是否适用于 P0 级写操作。 |
| **R6. `/metrics` 与管理接口暴露** | **中** | `GET /metrics`、`POST /api/v1/incidents/inject` | 1. `frontend/nginx.conf` 已对 `/metrics` 直接返回 `403`。<br>2. 后端支持可选 `METRICS_AUTH_TOKEN`。<br>3. 生产 Compose 与 Helm 默认 `ENABLE_FAULT_INJECTION=false`（返回 403）。 | 实测 `127.0.0.1:8088/metrics -> 403`、`test_tc_sec_05` | K8s 内部 Service `/metrics` 默认依赖内网隔离，未默认强制开启 `METRICS_AUTH_TOKEN`。 | 确认内网抓取 Prometheus 是否需要统一开启 Bearer 认证。 |
| **R7. 密钥治理与供应链漏洞** | **高** | Git 历史、Python/Node 依赖、Docker 镜像 | 1. `.env`/`.local/` 严格 `.gitignore`，生产启动 `validate_production_secrets()` 拒收弱密钥。<br>2. CI 集成 **Gitleaks + `pip-audit` + `npm audit` + 双镜像 `Trivy`** 并留存 30 天 Artifact。<br>3. `pip-audit` 与 `npm audit` 实测 **0 漏洞**。 | GitHub CI `#47791130728`（Gitleaks/`pip-audit`/`npm audit` PASS；`security-scan-reports` 47.8 KB） | **后端 Docker 镜像 `Trivy` 门禁当前仍检出可修复 HIGH/CRITICAL 项（已阻断 CI，未关闭扫描）**；本地 Compose 仍用 `.env` 注入。 | 1. 联合下载 `trivy-backend.json` 评审剩余 CVE 处置（升级基础镜像或切换 `alpine`/distroless）。<br>2. 确认生产 Secret 注入方案（ExternalSecrets/Vault）。 |
| **R8. 审计日志、Trace 与敏感信息保护** | **中** | JSON 结构化日志、OTel Spans、`TraceEvent` 表 | 1. `logging.py` `redact_sensitive_text()` 自动脱敏 `Bearer`/`Basic`/URL 密码/`sk-...`/`password=`。<br>2. `telemetry.py` `sanitize_span_attributes()` 屏蔽敏感键与值。 | `test_phase83_devsecops_and_observability.py::test_json_log_and_span_attribute_redaction_with_trace_correlation` | `TraceEvent` 存储于 PG16 常规表，尚无防篡改 WORM/外部 SIEM 归档。 | 评审审计日志留存周期及对接企业 SIEM 规范。 |
| **R9. 外部 LLM 数据传输风险** | **高** | `LLM_PROVIDER!=mock` 时向 `LLM_BASE_URL`（如 DeepSeek）发送告警与诊断证据 | 当前隔离测试与本地演示默认 `LLM_PROVIDER=mock`（零外部数据传输）。 | `test_llm_provider.py` | 切换公网 LLM API 时，告警文本与数据库诊断片段可能含表名/SQL 片段，存在敏感信息出境或第三方留存风险。 | **强制评审项**：确认生产是否必须使用内网私有化模型（vLLM/Ollama/企业大模型网关）及外发前字段脱敏标准。 |

---

## 3. 现有安全测试与扫描证据清单

- **全量回归**：`115 passed in 76.66s`（真实 PG16 + Redis 7，`LLM_PROVIDER=mock`）
- **专项安全测试套件**：
  - `backend/tests/test_phase6_security_hardening.py`
  - `backend/tests/test_phase81_audit_and_security.py`（8 项 RED→GREEN 安全与真实性测试）
  - `backend/tests/test_phase82_traditional_qa.py`（RBAC 决策表 + 变异测试倒逼补强）
  - `backend/tests/test_phase83_devsecops_and_observability.py`（日志/Span 脱敏与非阻塞）
  - `backend/tests/test_phase84_oidc_auth.py`（RSA2048 JWKS / PKCE / 撤销）
- **云端 CI 扫描报告**：GitHub Actions `#47791130728` Artifact `security-scan-reports` 与 `gitleaks-results.sarif`。
