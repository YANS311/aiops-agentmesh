# AIOps-AgentMesh — Phase 9.0 Stage 1.0.2 Audit Remediation Batch 2 Report（A-03 + A-04）

- **日期**：2026-12-24
- **批次范围**：仅 **Batch 2（A-03 + A-04）**；未修改 Batch 3（A-01、A-02）、Batch 4 或 Stage 2
- **基线提交**：`207d6796e88df09d3a6a6807e1a21838dc0499d6`（保留 `85168eb`、`2ec423d`、`bf44756`、`13bd24f`、`834caba`、`e13ecc8`、`207d679` 及迁移 `0013`、`0014` 全部不可变）
- **状态**：**`BATCH 2 COMPLETE — AWAITING REVIEW`**（未推送、未创建/合并 PR；生产高危写操作维持 **NO-GO**）

---

## 1. 实际修改文件

| 文件 | 变更性质 | 对应项 | 核心内容 |
| --- | --- | --- | --- |
| `backend/alembic/versions/0015_copilot_legacy_compat.py` | 新增 | **A-03, A-04, A-05** | 前向迁移（`down_revision = "0014_copilot_conv_idem_ver"`，长度 26 ≤ `VARCHAR(32)`）：新增 `copilot_conversations.turn_epoch` 与 `copilot_message_operations.base_turn_epoch`；将 pre-0013 无租约 `IN_PROGRESS` 显式收敛为 `UNCERTAIN`（`LEGACY_UNLEASED_IN_PROGRESS`，**严禁转为可重试 `FAILED`**）；原地幂等净化历史 Copilot 共享表自由文本（`incidents`、`trace_events`、`outbox_events`，标注 `legacy_sanitized: true`，**保留私有 `copilot_messages`**） |
| `backend/app/db/models.py` | 修改 | **A-04** | `CopilotConversation` 新增 `turn_epoch`（默认 `1`）；`CopilotMessageOperation` 新增 `base_turn_epoch`（可空 `INTEGER`） |
| `backend/app/copilot/service.py` | 修改 | **A-03, A-04** | 新增 `_resolve_legacy_incident_for_operation`（非截断旧键唯一性核查 vs 截断/碰撞/已占用歧义 Fail-Closed）与 `_should_advance_active_incident`；TX1 新增会话级单活跃轮次准入（`409 CONVERSATION_TURN_IN_PROGRESS`）及无租约运行时兜底（`OPERATION_UNCERTAIN`）；TX2（`_append_turn` / `_commit_incident_and_turn_atomically`）在创建任何工单前执行 `base_turn_epoch` CAS（`409 STALE_CONVERSATION_STATE`）；`reconcile_operation` 与过期恢复遵守活跃工单推进规则且按确定性排序加双咨询锁；`handle_user_message` 保留 `CopilotOperationConflictError` 原语义不被覆盖为 `INTERNAL_ERROR` |
| `backend/app/api/routes.py` | 修改 | **A-04** | `CONVERSATION_TURN_IN_PROGRESS` 与 `OPERATION_IN_PROGRESS` 统一附带 `Retry-After: 1` 响应头 |
| `backend/tests/test_phase90_stage102_audit_batch2.py` | 新增 | **A-03, A-04** | 5 项真实 PG16 + Redis 7 + 可控慢 MockLLM 集成测试（含一次性 PG16 临时库 `0012 → head → 0014 → head` 演练） |

---

## 2. A-03 与 A-04 核心语义与验证矩阵

### 2.1 A-03 · 历史 `0012` 升级与旧截断键决策表

| 场景（在真实 `0012` 库播种后 `alembic upgrade head`） | 迁移后状态 | 重试行为 | `reconcile` 行为 | `safe_to_retry` | 工单/任务增量 |
| --- | --- | --- | --- | --- | --- |
| 旧 `COMPLETED`（已关联消息与工单） | `COMPLETED` | `200` 幂等重放 | `already_completed` | `False` | `0 / 0` |
| 旧无租约 `IN_PROGRESS` + 非截断旧键工单（`op.incident_id=NULL`） | **`UNCERTAIN` (`LEGACY_UNLEASED_IN_PROGRESS`)** | `409 OPERATION_UNCERTAIN` | `COMPLETED` / `linked_legacy_incident` | **`False`** | `0 / 0` |
| 旧 `UNCERTAIN` + 非截断旧键工单（`op.incident_id=NULL`） | `UNCERTAIN` | `409 OPERATION_UNCERTAIN` | `COMPLETED` / `linked_legacy_incident` | **`False`** | `0 / 0` |
| 旧无租约 `IN_PROGRESS` 且库中确无对应工单 | `UNCERTAIN` | `409 OPERATION_UNCERTAIN` | `FAILED` / `marked_failed_no_incident` | `True` | `0 / 0` |
| 两条超长 `operation_id` 发生 `[:128]` 截断碰撞（共享 1 张旧工单） | `UNCERTAIN` | `409 OPERATION_UNCERTAIN` | **`UNCERTAIN` / `manual_review_required`**（`LEGACY_KEY_AMBIGUOUS_MANUAL_REVIEW`） | **`False`**（Fail-Closed） | `0 / 0` |

- **历史共享字段原地净化**：`0015` 迁移实测清除 `incidents.alert_payload` 与 `trace_events` 中的 `LEGACY_0015_SCRUB_SENTINEL`，同时保留已注册 `a2a_peers` 路由与私有 `copilot_messages` 原文。
- **可逆性说明**：`downgrade()` 安全删除 `turn_epoch` 与 `base_turn_epoch`；`IN_PROGRESS → UNCERTAIN` 安全收敛与历史自由文本净化属于有意不可逆操作。

### 2.2 A-04 · 会话聚合状态机与 A-03 ↔ A-04 交互

| 场景 | 实际结果 | `turn_epoch` / `version` 语义 |
| --- | --- | --- |
| 同会话在途 `op1` 时并发提交异键 `op2`（TX1） | **`409 CONVERSATION_TURN_IN_PROGRESS`**（`Retry-After: 1`） | 严格单活跃轮次，零并发进入 LLM |
| 慢 `op_slow` 租约过期后 `op_fast` 先推进，迟到 `op_slow` 尝试 TX2（含 `_append_turn` 与 `_commit_incident_and_turn_atomically`） | **`409 STALE_CONVERSATION_STATE`**，标 `FAILED / STALE_CONVERSATION_STATE` | 严格先于建单拦截，`Incident` 总数严格为 `1`，`conv` 状态/`version`/`turn_epoch` 均不被旧操作覆盖 |
| `op_next` 在途期间并发调用被动 `POST .../sync` | `/sync` 正常更新 `conv.status` 与摘要消息；随后 `op_next` **`200 OK` 正常提交** | 被动 `/sync`：`version: 2 → 3`，**`turn_epoch` 保持 `2` 不变** |
| 会话已推进至 `inc_latest` 后对旧 `UNCERTAIN` 操作调用 `reconcile` | `COMPLETED` / `linked_historical_incident_preserved_active`（`safe_to_retry=False`） | `active_incident_id` 保持 `inc_latest`，`turn_epoch` 不回退不递增 |
| **A-03 ↔ A-04**：`0012` 升级后先推进至 `inc_new`，再对旧无租约操作执行 `reconcile` | `COMPLETED` / `linked_legacy_incident_preserved_active`（`safe_to_retry=False`） | 旧操作挂回 `inc_old`，`active_incident_id` 保持 `inc_new`，`turn_epoch` 保持 `2` |

---

## 3. RED → GREEN 与全量回归结果

证据目录：`.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/audit_batch2/`

| 阶段 | 范围 | 实际结果 | 证据文件 |
| --- | --- | --- | --- |
| **RED 基线** | `pytest tests/test_phase90_stage102_audit_batch2.py -v`（真实 PG16 + Redis 7） | **`5 failed in 12.53s`**（精准复现 `0015` 缺失、旧工单误判 `FAILED`、TX1 并发 `200` 放行、TX2 旧操作未抛错、`turn_epoch` 缺失） | `01_batch2_red.txt` |
| **GREEN 专项（含 Batch 1 回归）** | `pytest tests/test_phase90_stage102_audit_batch2.py tests/test_phase90_stage102_audit_batch1.py -v` | **`9 passed in 22.80s`** | `02_batch2_green.txt` |
| **后端全量回归** | `pytest -q --tb=short`（282 项） | **`282 passed in 277.64s (0:04:37)`**（0 failed, 0 skipped；含 Batch 1 `4/4`、Batch 2 `5/5` 与既有 `273/273`） | `03_full_pytest.txt` |
| **Phase 8 / `0013` / `0014` 不变量** | `git diff 207d679 -- consensus.py write_gate.py policy_guard.py tools.py llm.py 0013_*.py 0014_*.py` | **EMPTY（0 改动）** | — |
| **Gitleaks `v8.21.2`** | `207d679..HEAD` | 见 `04_gitleaks.txt` | `04_gitleaks.txt` |

### 3.1 Flaky Test 诚实记录（保留原断言，未删除未放宽）

- `tests/test_phase89_p1_deadline_and_redaction.py::test_p1_1_slow_chunked_transport_fails_closed_within_200ms_deadline`
  - **Batch 1 全量记录**：Windows 计时抖动下在 `192.1ms` 触发 `read_timeout`（而非 `deadline` 文案），单测重跑 `1 passed in 0.62s`。
  - **Batch 2 全量记录**：本次 `282` 项全量回归中一次通过（未修改 `llm.py` 或该测试的任何断言），继续保留为已知 Windows 200ms 边界计时 Flaky Test 观察项。

### 3.2 环境执行说明
- Batch 2 首次全量回归执行期间，前一轮 1 小时 Docker Desktop 保活任务到期导致 PG16/Redis7 连接中断（前 229 项全通，后续连接拒绝）；已重新拉起 2 小时 Docker Desktop 保活守护并重跑完成无中断的 **`282 passed in 277.64s`**。

---

## 4. 剩余风险与后续批次边界（未在本轮修改）

1. **A-01（多标签页 `localStorage` 按条隔离 + 身份作用域 + 显式新建幂等）与 A-02（同会话切 Incident SSE 游标隔离）**：留待 **Batch 3**。
2. **前端测试 / 真实双标签页 Chromium 验收 / Helm strict lint / 固定 HEAD 云端 CI 与二次独立审计**：留待 **Batch 4**。
3. **非阻断发现 `A-07` ~ `A-10`**：按规划维持独立跟踪，本轮未扩大重构范围。
4. **生产安全边界**：维持 `ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true`，生产高危写操作维持 **NO-GO**。
