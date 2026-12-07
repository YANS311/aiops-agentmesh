# AIOps-AgentMesh Phase 8.3 — DevSecOps & Observability 交付报告

- **日期**：2026-12-07
- **基线 Commit**：`af4057a`（Phase 8.2 107 项测试基线）
- **核心目标**：补齐 GitHub Actions 供应链安全门禁（Gitleaks + `pip-audit` + `npm audit` + 双镜像 `Trivy` + Artifact 留存），完善 OpenTelemetry 全链路追踪、异步审批 Span Link、凭证脱敏与观测系统断连非阻塞验证。

---

## 1. 软件供应链安全审计与 CI 门禁升级

### 1.1 本地依赖真实扫描结果
| 扫描对象 | 工具 | 实测结果 | 发现 CVE / 处置 |
| :--- | :--- | :---: | :--- |
| 后端 Python 依赖（`.venv`） | `pip-audit --desc` | **PASS** | `No known vulnerabilities found`（仅跳过本地可编辑包 `aiops-agentmesh 0.1.0`） |
| 前端生产依赖（`frontend/`） | `npm audit --omit=dev --audit-level=moderate` | **PASS** | `found 0 vulnerabilities` |
| 前端全量依赖（含 devDependencies） | `npm audit --audit-level=moderate` | **PASS** | `found 0 vulnerabilities` |
| Git 全历史密钥扫描 | `gitleaks/gitleaks-action@v2` | **PASS** | 零密钥泄露（已在 `af4057a` 清除测试占位符误报） |
| 生产配置密钥门禁 | `Settings.validate_production_secrets()` | **PASS** | `APP_ENV=production` 启动时强制拒绝 `<12` 字符、含 `demo`/`changeme`/`dev-` 弱密钥或 VIEWER/APPROVER 同 Token |

### 1.2 GitHub Actions CI 安全门禁升级（`.github/workflows/ci.yml`）
在现有 `security-ci` Job 基础上补齐完整供应链门禁并留存 30 天扫描报告 Artifact（`security-scan-reports`）：
1. **Git 密钥泄露扫描**：`gitleaks/gitleaks-action@v2`（全历史 `fetch-depth: 0`）。
2. **Python 依赖扫描**：`pip-audit --skip-editable --format json --output ../pip-audit-report.json`（发现已知漏洞直接阻断 CI）。
3. **前端依赖扫描**：`npm audit --audit-level=high --json > ../npm-audit-report.json`（High 及以上直接阻断 CI）。
4. **Docker 双镜像扫描**：构建 `aiops-agentmesh-backend:ci` 与 `aiops-agentmesh-frontend:ci`，执行 `aquasecurity/trivy-action@0.28.0`（`severity: CRITICAL,HIGH`，`ignore-unfixed: true`，`exit-code: 1`，导出 `trivy-backend.json` 与 `trivy-frontend.json`）。
5. **Artifact 留存**：无论通过或失败（`if: always()`）均上传 4 份 JSON 扫描报告以供网安复核。

---

## 2. 全链路可观测性与敏感信息脱敏加固

1. **日志与 Span 敏感信息脱敏**（`backend/app/observability/logging.py`、`telemetry.py`）：
   - 新增 `redact_sensitive_text()`，自动对结构化 JSON 日志正文与异常堆栈中的 `Bearer <token>`、`Basic <base64>`、`://user:pass@`、`sk-...` 及 `password=/secret=/api_key=` 进行脱敏替换。
   - 新增 `sanitize_span_attributes()`，自动屏蔽含 `password`/`secret`/`token`/`api_key`/`authorization`/`cookie`/`credential` 的属性键并脱敏字符串值，严禁凭证写入 OTel Trace Attributes。
2. **细粒度工具 Span 与异步审批 Span Link**（`backend/app/agents/orchestrator.py`、`telemetry.py`）：
   - 在诊断工具调用外层新增 `agent.tool.invoke` 子 Span（记录 `tool.name`、`tool.permission`、`evidence.source`、`tool.probe_available`、`a2a.status`、`tool.execution_status`）。
   - 新增 `build_span_links_from_carrier()`，在 `incident.remediation.approve` 人工审批 Span 上挂载显式 **W3C Span Link**，兼顾长周期异步审批的业务关联。
3. **非阻塞遥测降级**（`telemetry.py`）：
   - 为 `OTLPSpanExporter` 设置短超时（`timeout=2`），确保 OTel Collector 不可达时主排障业务完全不受阻塞。

---

## 3. 五类观测场景与非阻塞验证结果（`test_phase83_devsecops_and_observability.py`）

| 验收场景 | 验证方式 | 实测结果 |
| :--- | :--- | :---: |
| 1. 真实排障任务跨服务追踪 | `api.incidents.inject` → `worker.task.execute` → `agent.tool.invoke` → `agent.consensus.arbiter` → `incident.remediation.approve`（含 1 条 W3C Span Link）→ `remediation.post_check` 同 `trace_id` 贯通 | **PASS** |
| 2. 外部服务超时定位 | 对 A2A Peer 注入 `httpx.ReadTimeout`，`agent.tool.invoke` Span 精准记录 `a2a.status=UNREACHABLE/FAILED` 并关联 `A2A_TASK_FAILED` | **PASS** |
| 3. Worker 异常退出及恢复观测 | 模拟 `worker-crashed` 租约过期 → `LeaseWatchdog.reclaim_expired_leases()` 回收 → `worker-healthy-b` 接管执行并延续同一 `trace_id` | **PASS** |
| 4. 工具调用失败日志与 Trace 关联 + 脱敏 | `JsonLogFormatter` 输出携带 `trace_id`/`span_id`/`incident_id`/`task_id`，同时验证 Bearer/URL 密码/`sk-` API Key 100% 脱敏 | **PASS** |
| 5. Post-Check 失败可追溯验证 | `_mock_post_check_mode="failed"` 触发 `remediation.post_check` Span + `POST_CHECK_FAILED` + `INCIDENT_FAILED`，零危险重试 | **PASS** |
| 6. Collector 断连非阻塞验证 | 注入抛出 `ConnectionError` 的故障 `SpanExporter`，完整排障流程 `< 5.0s` 正常收敛至 `PENDING_APPROVAL` | **PASS** |

---

## 4. 边界声明

- 本阶段未宣称已接入真实企业生产运维平台（Grafana/Loki/Tempo/Alertmanager 生产叠加层需在具备授权环境的测试/预发 K8s 集群中由专业运维团队完成并网联调）。
- 云端 GitHub Actions 将在本次推送后执行完整的 **Backend（112 项 `pytest`）+ Frontend/Helm + Security（Gitleaks + `pip-audit` + `npm audit` + 双镜像 `Trivy`）** 联合门禁并归档报告 Artifact。
