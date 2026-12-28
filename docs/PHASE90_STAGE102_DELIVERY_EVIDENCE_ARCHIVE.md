# AIOps-AgentMesh — Phase 9.0 Stage 1.0.2 交付证据归档与缺陷关闭矩阵

- **归档批次**：Batch 4.1（`7b852c958341fccd83e36016ea0c50ce78d9c729`）→ **Batch 4.2 收尾**（`F-B41-01`..`F-B41-05` 工程精度修订，见 `git log -1`）
- **固定前置基线**：`7b852c958341fccd83e36016ea0c50ce78d9c729`（Batch 4.1 最终独立审计 `CONDITIONAL GO`，P0=0 / P1=0）
- **所在分支**：`fix/phase90-stage102-p1-remediation`（**仅本地，未推送远端**）
- **冻结上游引用**：`main` = `46a3d5c` · PR #6（`feat/phase9.0-interactive-copilot`）= `ce046ec` · Stacked PR #7（`fix/phase90-stage101-copilot-hardening`）= `45bc05b`
- **云端 CI 状态**：**`NOT TRIGGERED`**（`fix/phase90-stage102-p1-remediation` 尚未 push，未创建 PR，未合并）
- **生产安全边界**：`ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true`；真实生产高危写处置与企业常驻运行维持 **`NO-GO`**。

---

## 1. 完整提交账本（`45bc05b..7b852c9` + Batch 4.2）

| 批次 | Commit SHA（完整） | 短 SHA | 时间（+0800） | 交付内容 |
| --- | --- | --- | --- | --- |
| 首轮 P1-3/P1-5 | `85168eb3b2d066742d6283bc8d869c7b94a47c6b` | `85168eb` | 2026-12-24 09:35 | 消除工单幂等键截断碰撞与共享 DTO/路由脱敏 |
| 首轮 P1-4 | `2ec423d5ef51737fa560e58e3e92bd80288da5d0` | `2ec423d` | 2026-12-24 10:26 | `0013` 原子事务提交、租约续期、Fencing Token 与 reconcile |
| 首轮 P1-6 | `bf44756cc0b4a87e340bfa9865f981bb3bd54c86` | `bf44756` | 2026-12-24 10:32 | 团队级 DLQ 隔离、404 防枚举、孤儿记录 Fail-Closed |
| 首轮 P1-1/P1-2 | `13bd24f06007b43993c0a26d6c54199488c3e19d` | `13bd24f` | 2026-12-24 10:48 | `0014` 首轮 `creation_idempotency_key` 与服务端 `conversation.version` |
| 首轮报告 | `834cabae86331b2890081ab47cc6f41b214f8568` | `834caba` | 2026-12-24 10:55 | Stage 1.0.2 首轮验收报告 |
| Gitleaks 豁免 | `e13ecc8374d009bddde812ba310f07ba6fdf52f9` | `e13ecc8` | 2026-12-24 11:12 | 精确指纹锁定 `.gitleaksignore`（首轮 4 条误报） |
| **Batch 1** | `207d6796e88df09d3a6a6807e1a21838dc0499d6` | `207d679` | 2026-12-24 16:51 | `A-06` 间接归属校验 + `A-05` 统一共享出口白名单脱敏 |
| **Batch 2** | `c373dd5d3b5d794650e624c4a78805d6141eda41` | `c373dd5` | 2026-12-24 17:44 | `0015_copilot_legacy_compat`、`A-03` 历史兼容、`A-04` `turn_epoch` |
| **Batch 2.1A** | `5bd790f13cd23ae32b20737ca5cb1eb6c75346c4` | `5bd790f` | 2026-12-25 12:09 | `R-01`、`R-02`、`R-03`、`R-07` 与确定性咨询锁排序 |
| **Batch 2.1B** | `f26f86ccb54a5656cf928c46385a506b06032d4c` | `f26f86c` | 2026-12-25 12:19 | `R-04..R-08`、`D-02..D-04`、`0015` 降级 epoch 快照 |
| **Gitleaks Pin** | `9a725895356981d8a796bafcc6e725f46af96793` | `9a72589` | 2026-12-25 12:21 | 精确锁定 Batch 2.1A 单条合成测试哨兵指纹 |
| **Batch 2 Closure** | `594e12f97c4428f1fb9bf977336ec80ac3e52656` | `594e12f` | 2026-12-25 14:20 | `F-21A-02`、`F-21B-01`、`F-21B-03`、`F-21B-04`（M1 收口） |
| **Batch 3** | `aafbd12a37e67d76b7bcb3e0116f330c6398508d` | `aafbd12` | 2026-12-25 16:35 | `A-01` 多标签页幂等隔离/显式创建幂等 + `A-02` `ScopedTraceCache` |
| **Batch 3.1** | `6f746e85e8c45ac30977269b41401b8920741dd2` | `6f746e8` | 2026-12-25 16:56 | `F-B3-01` 单次读取错误响应体与结构化 `CopilotApiError` |
| **Batch 4.1** | `7b852c958341fccd83e36016ea0c50ce78d9c729` | `7b852c9` | 2026-12-28 11:01 | `F-CL-01` Zero-Write Dwell Runbook、`F-B3-05` 可移植 E2E Harness、证据归档 |
| **Batch 4.2** | *（本提交，见 `git log -1`）* | — | 2026-12-28 | `F-B41-01`..`F-B41-05` 最小工程精度收尾 |

> 注：历史提交均保持不可变，未执行 amend / rebase / force push。

---

## 2. 各批次 RED → GREEN 证据与固定 SHA 测试统计

| 批次 | 固定 SHA | RED 证据 | GREEN / 回归证据 | 独立审查结论 |
| --- | --- | --- | --- | --- |
| **Batch 1**（`A-06` + `A-05`） | `207d679` | `audit_batch1/01_batch1_red.txt`（`4 failed in 4.81s`，PG16 + Redis 7） | `audit_batch1/02_batch1_green.txt`（`7 passed`）；`03_full_pytest.txt`（`276 passed, 1 failed`；Windows 计时抖动用例重跑 `1 passed`）；`04_gitleaks.txt`（`EXIT=0`） | **`CONDITIONAL GO`** |
| **Batch 2**（`A-03` + `A-04`） | `c373dd5` | `audit_batch2/01_batch2_red.txt`（`5 failed in 12.53s`） | `audit_batch2/02_batch2_green.txt`（`9 passed in 22.80s`）；`03_full_pytest.txt`（`282 passed in 277.64s`）；`04_gitleaks.txt`（`EXIT=0`） | **`HOLD`**（触发 Batch 2.1A/2.1B） |
| **Batch 2.1A**（`R-01/02/03/07`） | `5bd790f` | `audit_batch2_1a/01_red.txt`（`4 failed in 7.93s`） | `audit_batch2_1a/02_green.txt`（`19 passed in 45.45s`） | **`CONDITIONAL GO`**（`F-21A-02` 暴露） |
| **Batch 2.1B**（`R-04..08`, `D-02..04`） | `f26f86c` | `audit_batch2_1b/01_red.txt`（`6 failed in 9.40s`） | `audit_batch2_1b/02_green.txt`（`19 passed in 43.58s`）；`03_full_pytest.txt`（`292 passed in 298.98s`）；`04_gitleaks.txt`（`FULL_EXIT=0`） | **`CONDITIONAL GO`**（`F-21A-02` 升为 P1） |
| **Gitleaks Pin** | `9a72589` | — | `.gitleaksignore` 单条合成测试哨兵精确指纹 | **`GO`** |
| **Batch 2 Closure (M1)** | **`594e12f`** | `audit_batch2_closure/01_red.txt`（`4 failed, 2 passed in 16.75s`） | `audit_batch2_closure/02_green_targeted.txt`（`27 passed in 73.09s`）；`03_full_pytest_on_candidate_sha.txt`（**`298 passed in 311.49s`**, `EXIT_CODE=0`）；`04_gitleaks_on_candidate_sha.txt`（`c373dd5..HEAD` `RANGE_EXIT=0` + 全历史 107 提交 `FULL_EXIT=0`） | **`CONDITIONAL GO`**（已签收进入 Batch 3） |
| **Batch 3**（`A-01` + `A-02`） | `aafbd12` | `audit_batch3/01_red_unit.txt`（2 项失败）；`02_red_chromium_e2e.txt`（3/3 失败） | `03_green_frontend_unit_and_build.txt`（`44/44 passed`, `vite build 5.44s`）；`04_green_chromium_e2e.txt`（`6/6 PASS`）；`05_backend_regression.txt`（`45 passed in 97.74s`） | **`HOLD`**（`A-02` 关闭；`F-B3-01` 升 P1） |
| **Batch 3.1**（`F-B3-01`） | **`6f746e8`** | `audit_batch3_1/01_red_unit.txt`（12/12 failed）；`02_red_chromium_e2e.txt`（2/2 failed，5/5 网关形态均丢 key） | `audit_batch3_1/03_fixed_sha_frontend_unit_and_build.txt`（**`58/58 passed`**, `vite build 5.39s`）；`04_fixed_sha_chromium_e2e.txt`（**`8/8 PASS`**, `EXIT_CODE=0`） | **最终契约核查 `GO`** |
| **Batch 4.1**（`F-CL-01` + `F-B3-05` + 归档） | **`7b852c9`** | — | `audit_batch4_1/01_fixed_sha_unit_and_build.txt`（`58/58 passed`, `vite build 5.27s`）；`audit_batch4_1/02_fixed_sha_chromium_e2e.txt`（`8/8 PASS`）；`audit_batch4_1/03_fixed_sha_param_baseurl_e2e.txt`（`2/2 PASS`） | **`CONDITIONAL GO`**（发现 `F-B41-01`..`05`） |
| **Batch 4.2**（`F-B41-01`..`05` 收尾） | *（本提交，见 `git log -1`）* | `audit_batch4_2/01_red.txt`（`6 failed` + `chromium-999` 复现） | 见提交后生成的 `.local/.../audit_batch4_2/` 实测日志（不在提交前预写未执行结果） | **待独立只读审查** |

> 所有历史证据均位于本地 gitignored 目录 `.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/`，原始文件未被覆盖或删除。

### 证据层级边界说明
- **真实 PG16 + Redis 7 集成测试**：后端 `298 passed`（固定 SHA `594e12f`）覆盖真实事务、咨询锁、租约心跳、Fencing、`0012→0015` / `0015→0014→0015` 迁移路径及共享出口投影。
- **真实 Chromium 线级（wire-level）HTTP/SSE E2E**：`frontend/tests/e2e/copilot_chromium_e2e.mjs` 对接本地参数化 Node HTTP/SSE 服务加载 `frontend/dist`，验证浏览器多标签页存储、显式新建幂等、SSE 游标隔离、REST 降级及 5 种网关错误形态下的 `Idempotency-Key` 保留/复用/清理。**它不是连接真实 PostgreSQL 的端到端持久化测试。**
- **真实 LLM 在线验证**：Stage 1（`ce046ec`）已完成真实 DeepSeek + Redis 7 + 同窗口 Loki 端到端留证；Stage 1.0.2 全程使用确定性 Mock/合成夹具。
- **云端 CI**：**`NOT TRIGGERED`**（`fix/phase90-stage102-p1-remediation` 尚未推送至 GitHub）。

---

## 3. 缺陷关闭矩阵（`CLOSED` / `DEFERRED` / `OPEN`）

### 3.1 `CLOSED`（已闭环并留证）

| 编号 | 级别 | 简要描述 | 关闭批次 / SHA | 核心证据 |
| --- | --- | --- | --- | --- |
| `A-01` | P1 | 多标签页 `localStorage` 擦除待重试凭据与显式新建无幂等键 | Batch 3 (`aafbd12`) | `copilot.audit_batch3.test.ts`、`A-01-BROWSER-1/2/3` |
| `A-02` | P1 | 同会话切 Incident 沿用旧工单 SSE 游标 | Batch 3 (`aafbd12`) | `ScopedTraceCache`、`A-02-BROWSER-1/2/3` |
| `A-03` | P1 | `0012` 升级后无租约 `IN_PROGRESS` / 旧截断键误判可重试 | Batch 2 (`c373dd5`) → 2.1B (`f26f86c`) | `0015` 迁移 + `audit_batch2` / `2.1b` PG16 回归 |
| `A-04` | P1 | 异键并发旧操作覆盖新会话状态与 `version` | Batch 2 (`c373dd5`) → Closure (`594e12f`) | `turn_epoch` / `base_turn_epoch` CAS + 单活跃轮次 |
| `A-05` | P1 | 共享出口仍暴露历史 Copilot 自由文本路由/载荷 | Batch 1 (`207d679`) + 2.1B (`f26f86c`) | `redaction.py` 10 出口验证 + `0015` 净化 |
| `A-06` | P1 | Copilot 间接外键引用缺少工单/消息归属复核 | Batch 1 (`207d679`) | `403 COPILOT_OWNERSHIP_INTEGRITY_VIOLATION` + 预检 |
| `A-08` | P2 | 租约到期且无人接管时旧持有者仍可写回或续期 | Batch 2.1A (`5bd790f`) → Closure (`594e12f`) | DB `now()` 硬到期 + 心跳 SQL 四谓词 |
| `A-09` | P2 | 对账 URL 路径与合法操作键字符集不一致（`/` 与短键） | Batch 2.1B (`f26f86c`) | `POST .../operations/reconcile` JSON body 入口 |
| `R-01` | P1 | 过期租约写回、心跳复活与旧操作反杀新操作 | Batch 2.1A (`5bd790f`) | `audit_batch2_1a/02_green.txt` |
| `R-02` | P1 | `reconcile_operation` 劫持会话或破坏在途轮次 | Batch 2.1A (`5bd790f`) | `audit_batch2_1a/02_green.txt` |
| `R-03` | P1 | 过期恢复丢弃显式 `incident_id` 及缺失间接归属校验 | Batch 2.1A (`5bd790f`) | `audit_batch2_1a/02_green.txt` |
| `R-04` | P1 | `IncidentDetailOut` Copilot 子任务脱敏遗漏 | Batch 2.1B (`f26f86c`) | `_is_copilot_incident` `PrivateAttr` |
| `R-05` | P1 | `OutboxRelay` 发布时误删本地已注册 Runbook Skill | Batch 2.1B (`f26f86c`) | `skill_registry` 传递与默认构造回退 |
| `R-06` | P1 | `0015` 迁移完整性与 Fail-Loud `SKILLS_DIR` 加载 | Batch 2.1B (`f26f86c`) | 分批过滤 SQL + 私有消息零改动 |
| `R-07` | P1 | `FAILED` / `UNCERTAIN` 快速路径归属与安全重试边界 | Batch 2.1A (`5bd790f`) | `audit_batch2_1a/02_green.txt` |
| `R-08` | P1 | 被动 `/sync` 覆盖较新纯文本轮次状态 | Batch 2.1B (`f26f86c`) | `has_newer_non_incident_turn` 守卫 |
| `D-02` | P2 | `0015` 降级再升级保留 CAS epoch 策略 | Batch 2.1B (`f26f86c`) | `copilot_epoch_downgrade_backup` |
| `D-03` | P2 | `asyncio.CancelledError` 取消后租约状态处理 | Batch 2.1B (`f26f86c`) → Closure (`594e12f`) | 前/中/后/清理四阶段取消保护 |
| `D-04` | P2 | 128 字符截断边界（`>= 128`）与旧短键对账可达性 | Batch 2.1B (`f26f86c`) | `audit_batch2_1b/02_green.txt` |
| `F-21A-02` | P1 | 遗留 `NULL` `base_turn_epoch` 在会话推进后重绑定与续租 | Batch 2 Closure (`594e12f`) | `_is_stale_turn_epoch()` + 两条真实 PG16 迁移路径 |
| `F-21A-04` | Info | Batch 2.1A 单条合成测试哨兵 Gitleaks 指纹锁定 | `9a72589` | `.gitleaksignore` 精确单行 + 全历史 `0 leaks` |
| `F-21B-01` | P2 | 全部 7 处 `_append_turn` 调用点取消状态判定补齐 | Batch 2 Closure (`594e12f`) | `_commit_append_turn` + 4 阶段取消单测 |
| `F-21B-03` | P2 | `OutboxRelay(skill_registry=None)` 默认构造回归缺失 | Batch 2 Closure (`594e12f`) | `test_f21b03_outbox_relay_default_constructor_resolves_local_skills` |
| `F-21B-04` | P2 | 固定候选 SHA 上全量后端回归与 Gitleaks 重扫 | Batch 2 Closure (`594e12f`) | `298 passed in 311.49s`、`RANGE_EXIT=0`、`FULL_EXIT=0` |
| `F-B3-01` | P1 | 非 JSON 502/503/504 双重读取与 JSON 503 丢状态码 | Batch 3.1 (`6f746e8`) | 单次 `resp.text()` + `CopilotApiError` + 契约核查 `GO` |
| `F-CL-01` | P2 | `0014` 停驻期间 Zero-Write Dwell 运维 Runbook 入库 | Batch 4.1 (`7b852c9`) 已审计关闭，Batch 4.2 补修 `F-B41-01`/`02` | [COPILOT_0015_ZERO_WRITE_DWELL_RUNBOOK.md](./runbooks/COPILOT_0015_ZERO_WRITE_DWELL_RUNBOOK.md) |
| `F-B3-05` | P2 | E2E harness 脱离 `.local`、移除硬编码路径并纳入版本控制 | Batch 4.1 (`7b852c9`) 已审计关闭，Batch 4.2 补修 `F-B41-03`/`04` | [copilot_chromium_e2e.mjs](../frontend/tests/e2e/copilot_chromium_e2e.mjs) + `test:e2e:copilot` |

### 3.2 `DEFERRED`（非阻断延期项，不得隐瞒）

| 编号 | 级别 | 简要描述 | 计划去向 |
| --- | --- | --- | --- |
| `A-07` | P2 | DLQ 全局异常汇总计数与 SQL 侧团队分页性能优化 | 企业多租户验收 Backlog |
| `A-10` | P2 | 会话版本未覆盖子任务/关联工单完整组合快照 | 后续状态一致性 Backlog |
| `A-11` | P3 | 早期测试命名历史口径与实际断言范围说明 | 已在本归档与审计报告注明 |
| `F-21A-01` | P2 | 历史审查登记的非阻断并发/边界观察项 | 后续 Hardening Backlog |
| `F-21A-03` | P2 | 正常数据库约束下不可达的理论防御边界 | 后续 Hardening Backlog |
| `F-21B-05` | P3 | 非阻断测试/代码微调建议 | 后续 Hardening Backlog |
| `F-B3-04` | P3 | 前端 `ScopedTraceCache` 缓存容量上界与淘汰策略 | 后续前端性能 Backlog |
| `F-AI-01` | P2 | 诊断根因同义异名标签归一化（Macro-F1 提升） | Phase 9.0 Stage 2（Agent Harness） |

### 3.3 `OPEN`（尚未完成或保持阻断的事项）

| 编号 / 事项 | 状态 | 说明 |
| --- | --- | --- |
| **Batch 4.1 独立只读审计（`7b852c9`）** | **`CLOSED`（`CONDITIONAL GO`）** | 确认 P0=0 / P1=0，发现 `F-B41-01`..`F-B41-05` 需收尾 |
| **`F-B41-01`..`F-B41-05`（Batch 4.2 收尾）** | **`OPEN`（待独立复核）** | 本提交完成 5 项最小修复，最终关闭需待独立只读审查确认 |
| **云端 CI（GitHub Actions）** | **`OPEN / NOT TRIGGERED`** | `fix/phase90-stage102-p1-remediation` 尚未推送至远端，云端 Backend/Frontend/Security/Helm CI 均未触发 |
| **最终推送与合入授权** | **`OPEN`** | 经独立审查与授权后推送触发云端 CI，覆盖 `594e12f..HEAD` 全量门禁 |
| **生产高危写操作与企业常驻运行** | **`NO-GO`** | 维持 `ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true` |

---

## 4. 变更隔离与未修改文件声明

Batch 4.1（`7b852c9`）严格仅新增/修改 4 个受版本控制文件：`docs/runbooks/COPILOT_0015_ZERO_WRITE_DWELL_RUNBOOK.md`、`docs/PHASE90_STAGE102_DELIVERY_EVIDENCE_ARCHIVE.md`、`frontend/tests/e2e/copilot_chromium_e2e.mjs`、`frontend/package.json`。

Batch 4.2（本提交，见 `git log -1`）严格仅修改以下 3 个文件：
1. `docs/runbooks/COPILOT_0015_ZERO_WRITE_DWELL_RUNBOOK.md`（`F-B41-01`、`F-B41-02`）
2. `frontend/tests/e2e/copilot_chromium_e2e.mjs`（`F-B41-03`、`F-B41-04`）
3. `docs/PHASE90_STAGE102_DELIVERY_EVIDENCE_ARCHIVE.md`（`F-B41-05`）

未修改任何业务逻辑（`backend/app/`、`frontend/src/`）、数据库结构、历史迁移（`0013`、`0014`、`0015`）、`frontend/package.json`、`.gitleaksignore`、`charts/` 或既有未追踪文件。
