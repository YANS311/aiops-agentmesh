# AIOps-AgentMesh — Phase 9.0 Stage 1.0.2 Final Acceptance Report

**P1 Remediation & Acceptance（6/6 P1 已完成独立修复、真实 PG16 + Redis 7 + 浏览器验收）**

- **报告日期**：2026-12-24
- **最终状态**：**`READY FOR INDEPENDENT REVIEW`**（待 Codex / 独立审计方复核；**未推送、未创建/合并 PR、生产高危写操作维持 NO-GO**）
- **修复分支**：`fix/phase90-stage102-p1-remediation`
- **固定审计基线**：`45bc05bb4f2a559ae420becf8f31ef7f93b4dfda`（PR #7 Head）
- **冻结 PR 状态**：
  - [PR #6](https://github.com/YANS311/aiops-agentmesh/pull/6)：`OPEN` / `MERGEABLE` / `headRefOid=ce046ecf71a94b87a0f004a0ec553a71cfbc72ea`（未修改）
  - [PR #7](https://github.com/YANS311/aiops-agentmesh/pull/7)：`OPEN` / `MERGEABLE` / `base=ce046ec` / `head=45bc05b`（未修改）
- **代码 Diff 规模（`45bc05b..13bd24f`）**：`18 files changed, 4206 insertions(+), 267 deletions(-)`（4 个独立 Batch 提交）
- **安全红线**：`ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true`

---

## 1. 提交链（Batch 1 → Batch 4）

| Batch | Commit | 覆盖项 | 摘要 |
| --- | --- | --- | --- |
| Batch 1 | `85168eb` | **P1-3, P1-5** | `fix(phase9.0-stage1.0.2): eliminate incident key truncation collisions and sanitize shared Copilot DTO/routing (P1-3, P1-5)` |
| Batch 2 | `2ec423d` | **P1-4** | `fix(phase9.0-stage1.0.2): unify Copilot incident commit with leased fencing token and reconcile recovery (P1-4)` |
| Batch 3 | `bf44756` | **P1-6** | `fix(phase9.0-stage1.0.2): enforce team-scoped DLQ isolation, 404 anti-enumeration, and fail-closed orphan detection (P1-6)` |
| Batch 4 | `13bd24f` | **P1-1, P1-2** | `fix(phase9.0-stage1.0.2): harden first-turn conversation idempotency and server-versioned SSE snapshot merge (P1-1, P1-2)` |

---

## 2. 六项 P1 根因、修复范围与关闭证据

### P1-1：新会话首轮消息幂等性（Batch 4 · `13bd24f`）
- **根因**：首轮使用 `__new__` 生成 `operation_id`，创建会话无服务端幂等键，切换为真实 UUID 后重试无法命中原键；`localStorage` 未做跨刷新/跨标签页的脱敏指纹持久化。
- **修复**：
  - Alembic `0014_copilot_conv_idem_ver` 为 `copilot_conversations` 增加 `creation_idempotency_key VARCHAR(128)`、`creation_request_hash VARCHAR(64)`、`version INTEGER NOT NULL DEFAULT 1` 及部分唯一索引 `uq_copilot_conversations_owner_team_create_key`（`(owner_actor_id, team_id, creation_idempotency_key) WHERE creation_idempotency_key IS NOT NULL`）。
  - `POST /api/v1/copilot/conversations` 接入 `resolve_idempotency_key()` 与 `ON CONFLICT DO NOTHING`（同键同标题返回原会话，同键不同标题返回 `409 IDEMPOTENCY_KEY_CONFLICT`，Header/Body 不一致返回 `400`）。
  - 前端 `frontend/src/copilot/idempotency.ts` 支持 `rebindScope(operationId, nextConvId, content)`（`__new__` → 真实 `conversation_id` 保持同一 `operation_id`）、扩展 `retainForRetry`（覆盖 `502`/`503`/`504`/`AbortError`/网络异常/`OPERATION_IN_PROGRESS`/`OPERATION_UNCERTAIN`）及哈希指纹级 `StorageLike` 持久化（`aiops_copilot_pending_ops_v1`，15 分钟 TTL，**零 Token、零原文 PII**）。
- **关闭证据**：
  - `test_phase90_stage102_conv_and_audit.py::test_p1_1_conversation_creation_idempotency_concurrent_and_conflict`（双 App 并发创建严格 1 会话、1 用户消息、1 Incident、1 AgentTask）。
  - `frontend/src/copilot.p1_hardening.test.ts`（`rebindScope`、刷新/关闭重开/多标签页共享 `operation_id` 且无 Token/PII）。
  - Live Compose E2E：`conv_count_for_create_key == 1`。

### P1-2：SSE 同会话旧快照覆盖新状态（Batch 4 · `13bd24f`）
- **根因**：同一 `(activeConvId, activeRole, requestGeneration)` 内并行 `/sync` 回包可能乱序覆盖新状态；`setTraces(hist)` 直接覆盖数组导致与实时 SSE 交错丢失 Trace；`LAST_CONV_STORAGE_KEY` 写入跨标签页共享 `localStorage`。
- **修复**：
  - 服务端在所有会话变更事务（`_append_turn`、`_commit_incident_and_turn_atomically`、过期租约接管、`reconcile_operation`、`sync_conversation_with_incident`）内递增 `copilot_conversations.version`，并在 `CopilotConversationDetailOut` 返回权威字段：`conversation_version`、`latest_message_id`、`latest_trace_id`（同事务 `MAX(id)`）。
  - 新增 `frontend/src/copilot/snapshotGuard.ts`：
    - `shouldAcceptConversationDetail(incoming, current)` 严格比较服务端权威向量 `(conversation_version, latest_message_id, active_incident_id link, incident.version, latest_trace_id)`，**完全不使用 `messages.length` 等非权威字段**。
    - `mergeTracesMonotonic(existing, incoming, expectedIncidentId)` 按 `id` 去重、过滤外来 `incident_id`、升序合并。
    - `SingleFlightSync` 合并高频 SSE 触发的 `/sync` 请求（最多 1 个在途 + 1 个尾随补拉）。
  - `LAST_CONV_STORAGE_KEY` 迁至标签页隔离的 `sessionStorage`。
- **关闭证据**：
  - `test_p1_2_server_authoritative_conversation_version_and_cursors`（真实 PG16 验证版本与游标严格单调递增且等于 `MAX(id)`）。
  - `frontend/src/copilot.p1_hardening.test.ts`（旧 `conversation_version` 即使 `messages.length` 更大仍被拒绝、乱序 `/sync` 防覆盖、`mergeTracesMonotonic` 交错零丢记录、`SingleFlightSync` 合并）。
  - Playwright 真实 Chromium 双标签页核验：Tab 1 写入 `sessionStorage.aiops_copilot_last_conversation_id = 'tab-a-conv-111'` 后，Tab 2 读取为 `null`。

### P1-3：工单幂等键碰撞（Batch 1 · `85168eb`）
- **根因**：`f"copilot:{conversation_id}:{effective_op_id}"[:128]` 截断尾部 45 字符导致碰撞；`Idempotency-Key` Header 与 Body 缺少统一校验与冲突检测。
- **修复**：
  - `derive_copilot_incident_idempotency_key()` 改为固定 79 字符的不透明哈希 `copilot:sha256:<64hex>`，彻底移除截断。
  - `resolve_idempotency_key()` 统一校验 `8–128` 位 `^[A-Za-z0-9._:@/-]{8,128}$`（非法返回 `422 INVALID_IDEMPOTENCY_KEY`，Header 与 Body 不一致返回 `400 IDEMPOTENCY_KEY_HEADER_MISMATCH`）。
- **关闭证据**：`test_phase90_stage102_keys_and_leakage.py`（前 120 位相同、仅后 8 位不同的 128 位键绑定不同 Incident，重放与冲突准确）、Live Compose E2E（`p1_3_distinct_128char_incidents=true`, `p1_3_mismatch_status=400`）。

### P1-4：工单提交与会话关联的事务一致性（Batch 2 · `2ec423d`）
- **根因**：旧实现横跨 3 次独立提交且在会话关联前就调用 `notify_worker()`；`IN_PROGRESS` 无租约与 Fencing Token；`UNCERTAIN` 无恢复入口。
- **修复**：
  - Alembic `0013_copilot_op_lease_fencing` 为 `copilot_message_operations` 增加 `fencing_token BIGINT NOT NULL DEFAULT 1`、`lease_owner VARCHAR(128)`、`lease_expires_at TIMESTAMPTZ` 及部分索引 `ix_copilot_msg_ops_in_progress_lease`。
  - `orchestrator.create_nl_incident_in_session()` 支持在调用方 PG16 事务内执行建单（零 commit、零提前唤醒）。
  - `copilot/service.py` 新增 `_OpLeaseHeartbeat`（基于 DB 时钟 `SELECT now()` 续期）、`_assert_fencing_held()`（拒绝任何过期旧持有者写入并抛出 `409 OPERATION_FENCED`）、单一原子 TX2 `_commit_incident_and_turn_atomically()`（固定锁序：`copilot_conversations → copilot_message_operations → pg_advisory_xact_lock → incidents`），将 `_publish_pending()` 与 `notify_worker()` 移至 TX2 提交后并做异常隔离。
  - 新增恢复端点 `POST /api/v1/copilot/conversations/{conversation_id}/operations/{operation_id}/reconcile`。
- **关闭证据**：`test_phase90_stage102_tx_consistency.py` 6/6（Alembic `0012 ↔ 0013`、全部 6 个故障注入点、双 Worker 租约竞争与 Fencing Token 拒写、LLM 长耗时续期防误接管、`UNCERTAIN` `reconcile` 恢复与 RBAC、Redis 不可用 PG16 一致性与恢复）。

```mermaid
sequenceDiagram
    participant C as Client
    participant API as Copilot Service
    participant HB as OpLeaseHeartbeat
    participant PG as PostgreSQL 16
    participant R as Redis 7 / OutboxRelay
    participant W as AgentWorker

    C->>API: POST /copilot/conversations/{id}/messages (operation_id)
    API->>PG: TX1: Claim / Takeover expired lease (fencing_token, lease_owner, lease_expires_at=now()+30s)
    PG-->>API: TX1 COMMIT
    par LLM 解析与只读校验（无DB写/无任务入队）
        API->>API: Guards + parse_nl_incident + Registry校验
    and 后台定期租约续期
        HB->>PG: UPDATE lease_expires_at WHERE id=? AND status='IN_PROGRESS' AND fencing_token=? AND lease_owner=?
    end
    API->>PG: TX2 单一原子事务 (conv -> op -> advisory_lock -> incidents)
    Note over PG: 校验 (fencing_token, lease_owner) -> Incident + Trace/Outbox + AgentTask(QUEUED) + Messages + Conv(version+1) + op(COMPLETED)
    PG-->>API: TX2 COMMIT（失败则整体回滚，零孤儿可执行任务）
    opt Post-TX2 Best-Effort 通知
        API->>R: _publish_pending() + outbox_relay.notify()
        API->>W: notify_worker()
    end
    API-->>C: 200 OK
```

### P1-5：共享记录私有标识与模型自由文本泄露（Batch 1 · `85168eb`）
- **根因**：共享 `Incident.idempotency_key` 暴露 `copilot:<conv_uuid>:<op_id>`；LLM 返回的 `target_a2a_peer` / `suggested_skill` 未经注册表校验即写入共享记录。
- **修复**：
  - 写入侧：不透明哈希键 `copilot:sha256:<64hex>` + `sanitize_a2a_routing()`（仅保留已启用登记的 A2A Peer URL 与 Agent Card 声明技能 / 本地 `SkillRegistry` 技能，其余置 `None` 并记 `FAIL_CLOSED_BLOCKS_TOTAL`）+ `confirm_nl_incident()` 纵深校验。
  - 读取侧：`IncidentSummaryOut`（`IncidentDetailOut` 继承）对所有 `copilot:*` 前缀键（兼容历史旧记录）统一脱敏为 `None`，不影响非 Copilot 工单。
- **关闭证据**：`test_phase90_stage102_keys_and_leakage.py`（合成私有 UUID 与未登记模型字段在共享 DB/API/Trace/Outbox 零泄露、历史旧记录脱敏、私聊仍可读）；Live Compose E2E（`p1_5_shared_dto_key_redacted=true`）。

### P1-6：DLQ 跨团队权限隔离（Batch 3 · `bf44756`）
- **根因**：`GET /reliability/dlq` 与 `POST /reliability/dlq/{type}/{id}/replay` 缺少团队归属过滤，存在跨团队查看/重放及 ID/状态枚举预言机，且缺少无 Incident 孤儿记录 Fail-Closed 处理。
- **修复**：
  - `DLQListResponse` 新增 `quarantined_orphan_count: int = 0`。
  - 新增纯函数 `_classify_dlq_ownership()` 校验 `actor.team_id`、parent `Incident`、`Incident.team_id`、Outbox↔Trace `incident_id` 一致性及嵌入 payload `team_id`。
  - `GET /reliability/dlq` 采用 **`LEFT OUTER JOIN`**，**绝不用 `INNER JOIN` 掩盖孤儿或异常记录**（异常记录计入 `quarantined_orphan_count` 与 `DLQ_ORPHAN_OR_BROKEN_OWNERSHIP` 指标，排除于 `items`/`total`）。
  - 新增 `GET /reliability/dlq/{item_type}/{item_id}` 详情接口；详情与重放对不存在、跨团队、异常、非 DLQ 统一返回 `404 {"detail": "DLQ item not found"}`（先鉴权后查状态，零变更对方数据）；完全保留 Phase 8 副作用与 `emergency_write_stop` 门禁。
- **关闭证据**：`test_phase90_stage102_dlq_isolation.py` 4/4（含双团队同角色、空 `team_id`、payload 冲突、Outbox↔Trace 错配、临时 PG16 拆 FK 真实孤儿行、Phase 8 门禁回归）。

---

## 3. RED → GREEN 证据与全量回归汇总

| 检查项 | RED | GREEN / 最终结果 | 本地证据文件（`.local/practice_evidence/.../stage102_remediation/`） |
| --- | --- | --- | --- |
| Batch 1（P1-3, P1-5） | `5 failed` (`11.19s`) | **`21 passed` (`43.03s`)** | `01_batch1_red.txt` / `01_batch1_green.txt` |
| Batch 2（P1-4） | `5 failed, 1 passed` (`11.12s`) | **`27 passed` (`55.50s`)** | `02_batch2_red.txt` / `02_batch2_green.txt` |
| Batch 3（P1-6） | `3 failed, 1 passed` (`8.09s`) | **`41 passed` (`53.31s`)** | `03_batch3_red.txt` / `03_batch3_green.txt` |
| Batch 4 后端（P1-1, P1-2, Audit） | `2 failed, 3 passed` (`11.29s`) | **`31 passed` (`68.05s`)** | `04_batch4_backend_red.txt` / `04_batch4_backend_green.txt` |
| Batch 4 前端（P1-1, P1-2） | `1 failed` (`ERR_MODULE_NOT_FOUND`) | **`35 passed, 0 failed` + `vite build` (`7.71s`)** | `04_batch4_frontend_red.txt` / `04_batch4_frontend_green.txt` |
| 后端全量 `pytest` | — | **`273 passed, 0 failed, 0 skipped` (`237.22s`)** | `05_full_pytest.txt` |
| Helm `lint --strict` | — | **`1 chart(s) linted, 0 chart(s) failed`** | `07_helm_lint.txt` |
| Live Compose E2E | — | **`STAGE102_LIVE_E2E_OK`**（`alembic=0014_copilot_conv_idem_ver`, `READY_HTTP=200`, `emergency_write_stop=true`） | `10_live_compose_e2e.json` |
| Phase 8 安全不变量 | — | **`45bc05b..HEAD` 核心安全文件 diff 为空**；`verify_integrity.py` **`26/26 matched`** | `09_phase8_invariants.txt` |
| Gitleaks `v8.21.2`（`main..HEAD`，10 commits） | — | **`GITLEAKS_EXIT=1`（2 条已知误报，见第 5 节）** | `08_gitleaks.txt` |
| 云端 CI | — | **NOT TRIGGERED（未推送）** | — |

---

## 4. 真实浏览器验收（`1440×900`，`http://127.0.0.1:8088/copilot`）

1. **已认证 `webview_browser` 子代理实测**（只读，未接触 Token）：
   - `Stage 1.0.2 Live E2E` 会话（`2b389181-b23b-49ae-9812-7768d86cd7af`）与关联 Incident（`3aa9123c-22e0-48f0-a033-aaac3568ae02`）完整呈现，`EXECUTOR: BLOCKED_APPROVAL`，`db_diagnostics: MOCK`，`log_diagnostics: MOCK`，`审批状态: PENDING`，SSE 徽标 `已同步`。
   - 快速 `A -> B -> A` 切换无跨会话串线，URL 稳定停留在 A，JS console error 数为 `0`，`>=400` 网络报错为 `0`。
   - 可见 UI 文本中 `copilot:sha256:` 与 `op-s102-live-` 出现次数均为 `0`。
   - 宿主已验证截图：`C:/Users/A/.gemini/antigravity/brain/37304f2c-cde7-4125-894e-193f95496738/browser_evidence/64b20af9-6bfb-43e9-bf82-6c1818d0e24f/final_step_117.png`。
2. **Playwright 真实 Chromium 多标签页隔离核验**：
   - Tab 1 设置 `sessionStorage.aiops_copilot_last_conversation_id = 'tab-a-conv-111'`、`aiops_active_role = 'SRE_APPROVER'`；`localStorage` 中无 `aiops_copilot_last_conversation_id`，无 `aiops_copilot_pending_ops_v1` 残留。
   - Tab 2（同源新标签页）读取 `sessionStorage.aiops_copilot_last_conversation_id === null`、`aiops_active_role === 'VIEWER'`，证实标签页间状态完全隔离。

---

## 5. 专项审计说明与剩余风险

### 5.1 Fencing Token 对外部副作用的保护边界（诚实声明）
- 数据库 `fencing_token` 与 `(fencing_token, lease_owner)` 校验**仅保证过期旧持有者无法向 PostgreSQL 16 提交任何数据库状态变更**（包括 `Incident`、`AgentTask`、`OutboxEvent`、`CopilotMessage`、`CopilotConversation` 及 `CopilotMessageOperation`）。
- **数据库 Fencing Token 不能撤销已经发出到外部系统的不可逆副作用**（例如正在飞行中的 LLM API 调用成本、或未来的外部写接口调用）。
- 本平台对高危写副作用的防线仍依赖 Phase 8 的 `EXECUTING_INTENT` 意图持久化、`UNKNOWN` 人工对账、`PolicyGuard` Fail-Closed、审批计划哈希及 `emergency_write_stop=true`。

### 5.2 并发 `reconcile_operation` 与安全重试
- `test_audit_concurrent_reconcile_operation_safe_and_idempotent` 证实两个并发 `POST .../reconcile` 在 PG16 行锁（`conv → op → advisory_lock`）下串行执行：一个返回 `linked_existing_incident`、另一个返回 `already_completed`，最终严格 1 Incident、1 user 消息、1 assistant 消息。

### 5.3 Phase 8 安全不变量
- `git diff 45bc05b..HEAD` 在 `consensus.py`、`write_gate.py`、`policy_guard.py`、`tools.py`、`llm.py` 上 **完全为空**。
- `git diff main..HEAD` 仅包含 Stage 1 既有的只读方法 `ToolRegistry.list_specs()`（+3 行）。
- Phase 8.9 封存证据 SHA-256 校验：`matched=26, mismatched=0, bad=[]`。

### 5.4 Gitleaks 2 条误报记录（未隐藏、未篡改历史）
- `13bd24f06007b43993c0a26d6c54199488c3e19d:frontend/src/copilot/idempotency.ts:generic-api-key:17` — 常量存储键名 `PENDING_OPS_STORAGE_KEY = 'aiops_copilot_pending_ops_v1'`（非凭证）。
- `85168eb3b2d066742d6283bc8d869c7b94a47c6b:backend/tests/test_phase90_stage102_keys_and_leakage.py:generic-api-key:165` — 单测合成头 `"Idempotency-Key": "op-header-123456"`（非凭证）。
- 建议后续独立 CI 加固时通过 `.gitleaks.toml` 对明确指纹建立受审 allowlist，当前如实登记 `GITLEAKS_EXIT=1`。

### 5.5 其他未关闭 / 延后边界
1. **云端 CI 未触发**：本分支尚未推送远端，且 `.github/workflows/ci.yml` 仅监听 `main`。
2. **`F-AI-01`**：根因标签同义异名归一化继续保留至 Stage 2 Agent Harness。
3. **企业多租户 OIDC IdP 联调**：真实企业多团队 Claim 联调待企业预发执行（当前跨团队已由真实 PG16 + 测试多团队 AuthProvider 覆盖）。
4. **生产高危写操作与真实故障注入**：维持 `ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true`，保持 **NO-GO**。

---

## 6. 最终判定

**`READY FOR INDEPENDENT REVIEW`** — 六项 P1（P1-1 至 P1-6）均具备可复现的 RED → GREEN、真实 PG16 / Redis 7、Live Compose 及浏览器验收证据；等待独立审计与后续合并授权。
