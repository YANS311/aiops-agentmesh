# AIOps-AgentMesh — Phase 9.0 Stage 1.0.2 Audit Remediation Batch 1 Report（A-06 + A-05）

- **日期**：2026-12-24
- **批次范围**：仅 **Batch 1（A-06 + A-05）**；未修改 Batch 2（`0015` 迁移、A-03、A-04）、Batch 3（A-01、A-02）、Batch 4 或 Stage 2
- **基线提交**：`e13ecc8374d009bddde812ba310f07ba6fdf52f9`（保留 `85168eb`、`2ec423d`、`bf44756`、`13bd24f`、`834caba`、`e13ecc8` 不可变）
- **状态**：**`BATCH 1 COMPLETE — AWAITING REVIEW`**（未推送、未创建/合并 PR；生产高危写操作维持 **NO-GO**）

---

## 1. 实际修改文件

| 文件 | 变更性质 | 对应项 | 核心内容 |
| --- | --- | --- | --- |
| `backend/app/copilot/redaction.py` | 新增 | **A-05** | 统一共享出口白名单投影模块：`TrustedRoutingAllowlist`、`load_trusted_routing_allowlist`、`is_copilot_incident`、`project_copilot_shared_payload`、`project_copilot_blackboard`、`project_copilot_trace_fields`、`project_copilot_outbox_payload`、`redact_copilot_dlq_error`（白名单类别投影）及供 Batch 2 `0015` 迁移复用的 `sanitize_legacy_copilot_shared_records` |
| `backend/app/api/schemas.py` | 修改 | **A-05** | `TraceEventOut` 与 `IncidentSummaryOut`（含 `IncidentDetailOut` 继承）改为 `PrivateAttr(_routing_context_applied)` + `@model_validator(mode="wrap")`：既确保无上下文直接校验保持 **Fail-Closed**，又防止 FastAPI `response_model` 二次校验抹除已对照注册表验证通过的合法路由；`IncidentDetailOut` 同步脱敏 Copilot 子任务 `error_message` 与 `input_payload` |
| `backend/app/copilot/service.py` | 修改 | **A-06** | 新增 `CopilotOwnershipIntegrityError`、`_verify_incident_team_ownership`、`_verify_message_conv_ownership` 及只读预检 `run_copilot_ownership_integrity_preflight`；全覆盖 5 条间接解引用路径 |
| `backend/app/agents/reliability.py` | 修改 | **A-05** | `OutboxRelay.relay_once()` 按批次加载父 `Incident`，对 Copilot 事件在发布至 Redis 7 Stream 前执行 `project_copilot_outbox_payload()`（保留 W3C `traceparent`/`tracestate`） |
| `backend/app/api/routes.py` | 修改 | **A-06, A-05** | 4 个 Copilot 路由捕获 `CopilotOwnershipIntegrityError` 并返回 HTTP `403 COPILOT_OWNERSHIP_INTEGRITY_VIOLATION`（零关联信息泄漏）；所有共享出口（列表、分页、详情、审批/拒绝/执行返回、嵌套 Copilot 工单、Trace REST/分页、SSE、DLQ 列表/详情）统一注入注册表上下文或执行 DLQ 错误白名单脱敏 |
| `backend/tests/test_phase90_stage102_audit_batch1.py` | 新增 | **A-06, A-05** | 4 项真实 PG16 + Redis 7 集成测试（零 SQLite、零 mocked DB） |

---

## 2. 修复验证矩阵

### 2.1 A-06 · 间接引用归属完整性（5 条路径 + 预检 + 保留直接 404）

| 路径 | 异常夹具 | 实际结果 | DB 不变性 / 备注 |
| --- | --- | --- | --- |
| `GET /copilot/conversations/{id}` & `POST .../sync` | `conv(team-alpha).active_incident_id → inc(team-beta)` | **`403 COPILOT_OWNERSHIP_INTEGRITY_VIOLATION`** | `status` / `version` / `active_incident_id` / `messages` 数零变更；响应零 `team-beta` / 哨兵 / 异团队 ID |
| `POST .../messages`（已完成重放） | `op.incident_id → inc(team-beta)`；`op.user_message_id → msg(conv-a2)` | **`403 COPILOT_OWNERSHIP_INTEGRITY_VIOLATION`** | 零泄漏；合法同团队/同会话重放保持 `200 OK` |
| `POST .../messages`（过期租约接管） | 派生键命中的 `Incident` 归属 `team-beta` | **`403 COPILOT_OWNERSHIP_INTEGRITY_VIOLATION`** | `op.status` 仍为 `IN_PROGRESS`、`fencing_token` 未递增 |
| `POST .../operations/{op_id}/reconcile`（快速路径与恢复路径） | `op.incident_id → inc(team-beta)`；`op.assistant_message_id → msg(conv-a2)` | **`403 COPILOT_OWNERSHIP_INTEGRITY_VIOLATION`** | `op.status` 仍为 `UNCERTAIN`、`fencing_token` 未递增、零重绑定 |
| `run_copilot_ownership_integrity_preflight(session)` | 4 类错配并存 / 干净库 | **`total_violations == 4`** / **`0`** | 纯只读 SQL 核查 |
| 直接入口 `GET /reliability/dlq/task/{beta_task_id}` | 跨团队任务 ID | **`404 "DLQ item not found"`** | 直接入口防枚举策略完整保留 |

### 2.2 A-05 · 全共享出口白名单投影（10 个出口 + 3 类保留契约）

所有哨兵（`SENTINEL_LEGACY_PEER`、`SENTINEL_LEGACY_SKILL`、`SENTINEL_LEGACY_NL_QUERY`、`SENTINEL_LEGACY_SUMMARY`、`SENTINEL_EXTRA_KEY`、`legacy_conv_uuid`）均验证**零出现**：

1. 直接 DTO 校验（无上下文）：`IncidentSummaryOut.model_validate(legacy_inc)` — **PASS**
2. `GET /api/v1/incidents` — **PASS**
3. `GET /api/v1/incidents/paged` — **PASS**
4. `GET /api/v1/incidents/{id}` — **PASS**
5. `GET /api/v1/copilot/conversations/{id}` & `POST .../sync`（嵌套 `incident`）— **PASS**（私有 `messages` 中 `SENTINEL_PRIVATE_CHAT_KEEP` 完整保留）
6. `GET /api/v1/incidents/{id}/traces` — **PASS**
7. `GET /api/v1/traces/paged` — **PASS**
8. `GET /api/v1/incidents/{id}/events`（真实 Redis 7 SSE 流）— **PASS**
9. `OutboxRelay.relay_once()` → 真实 Redis 7 Stream（`xrange` 直读）— **PASS**（W3C `traceparent` 完整保留）
10. `GET /api/v1/reliability/dlq` & `GET /api/v1/reliability/dlq/outbox/{id}` — **PASS**（Copilot DLQ 错误字段改用严格白名单类别投影）
- **合法已注册 Copilot 路由**（`http://trusted-peer.internal:8090` + `diagnose_neo4j_cypher`）在 `/incidents/{id}` 与 `/traces` 完整保留。
- **非 Copilot 手动工单**（`manual-alert-keep-001`、`MANUAL_PAYLOAD_KEEP`）原样保留。

---

## 3. RED → GREEN 与回归测试结果

证据目录：`.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/audit_batch1/`

| 阶段 | 命令 / 范围 | 实际结果 | 证据文件 |
| --- | --- | --- | --- |
| **RED 基线** | `pytest tests/test_phase90_stage102_audit_batch1.py -v`（真实 PG16 `5436` + Redis 7 `6386`） | **`4 failed in 4.81s`**（复现 A-06 `200` 跨团队泄漏与 A-05 DTO 泄漏） | `01_batch1_red.txt` |
| **修复中发现并收紧** | 1) Copilot DLQ 任意自由文本改用白名单类别投影；2) 修复 Pydantic v2 `response_model` 二次校验抹除合法注册路由问题；3) 兼容 `test_phase88_round5_b3_sse_ordering.py` stub 查询形状并消除 SSE 回填重复查询 | 全部修复完成 | 见第 1 节 |
| **GREEN 专项 + SSE 回归** | `pytest tests/test_phase88_round5_b3_sse_ordering.py tests/test_phase90_stage102_audit_batch1.py -v` | **`7 passed in 4.16s`** | `02_batch1_green.txt` |
| **后端全量回归** | `pytest -q --tb=short`（277 项） | **`276 passed, 1 failed in 256.59s`**（唯一失败为未修改文件 `test_phase89_p1_deadline_and_redaction.py::test_p1_1_slow_chunked_transport_fails_closed_within_200ms_deadline` 在 Windows 计时抖动下 `192.1ms` 触发 `read_timeout` 而非 `deadline` 文案；**单测重跑 `1 passed in 0.62s`**） | `03_full_pytest.txt` |
| **Phase 8 安全不变量** | `git diff e13ecc8 -- consensus.py write_gate.py policy_guard.py tools.py llm.py` | **EMPTY（0 改动）** | — |
| **Gitleaks `v8.21.2`** | `e13ecc8..HEAD`（见提交后扫描） | 见 `04_gitleaks.txt` | `04_gitleaks.txt` |

---

## 4. 剩余风险与后续批次边界（未在本轮修改）

1. **数据库历史记录原地净化（`0015_copilot_legacy_compat`）**：本轮 A-05 已在全部共享出口兜底投影，库内历史旧自由文本的原地可核实净化将按规划随 **Batch 2（`0015`）** 一并落地。
2. **A-03（旧无租约 `IN_PROGRESS` 与旧截断键对账歧义）与 A-04（同会话异键并发与 `turn_epoch`）**：留待 **Batch 2**。
3. **A-01（多标签页 `localStorage` 按条隔离 + 显式新建幂等）与 A-02（同会话切 Incident SSE 游标隔离）**：留待 **Batch 3**。
4. **全量前端/双标签页 Chromium/Helm/云端 CI 与二次独立审计**：留待 **Batch 4**。
5. **生产安全边界**：维持 `ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true`，生产高危写操作维持 **NO-GO**。
