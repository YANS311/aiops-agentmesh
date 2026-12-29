# AIOps-AgentMesh 运维 Runbook：Alembic `0015` 降级与 `0014` Zero-Write Dwell 规范

- **文档编号**：`RB-COPILOT-0015-ZWD`
- **对应缺陷**：`F-CL-01`（`M1` 策略下的正式运维约束）
- **适用基线**：`fix/phase90-stage102-p1-remediation` @ `7b852c958341fccd83e36016ea0c50ce78d9c729`（Batch 4.2 依据独立审计 `F-B41-01` / `F-B41-02` 修订）
- **涉及迁移**：
  - `0014_copilot_conv_idem_ver`（`backend/alembic/versions/0014_copilot_conv_idempotency_and_version.py`）
  - `0015_copilot_legacy_compat`（`backend/alembic/versions/0015_copilot_legacy_compat.py`）
- **策略约束**：**M1 不可变迁移策略**——严禁修改已提交的历史迁移 `0013`、`0014`、`0015`；本 Runbook 不新增 `0016` 迁移。
- **生产写边界**：`ENABLE_LIVE_REMEDIATION=false`、`ENABLE_FAULT_INJECTION=false`、`emergency_write_stop=true`；真实生产高危写操作维持 **`NO-GO`**。

---

## 1. 适用范围与核心结论

> [!CAUTION]
> **`alembic downgrade 0014_copilot_conv_idem_ver` 仅限计划内维护窗口或紧急只读回滚窗口（Zero-Write Dwell）使用。**
> **严禁在停驻于 `0014` 期间向 Copilot 或关联表开放任意业务写入。**

- 本 Runbook 适用于需要将已升级至 `0015_copilot_legacy_compat` 的 PostgreSQL 16 实例临时回退至 `0014_copilot_conv_idem_ver`，并在窗口结束后重新升级至 `0015_copilot_legacy_compat` 的场景。
- 若停驻期间发生了任意业务写入（尤其是对 `turn_epoch = 1` 会话的纯文本轮次写入），不得直接重新升级并宣称 CAS 状态完整；必须触发第 7 节的 **`HOLD` 升级处置流程**。

---

## 2. 可逆与有意不可逆变更清单

基于 `backend/alembic/versions/0015_copilot_legacy_compat.py` 实际实现：

| 变更项 | 执行阶段 | 是否可逆 | 说明 |
| --- | --- | --- | --- |
| `copilot_conversations.turn_epoch` 列 | `upgrade()` 新增 / `downgrade()` 删除 | **条件可逆（依赖备份表）** | `downgrade()` 先写入 `copilot_epoch_downgrade_backup`（`entity_type='conversation'`），再执行 `DROP COLUMN`；再次 `upgrade()` 按 `id` 还原并删除备份表 |
| `copilot_message_operations.base_turn_epoch` 列 | `upgrade()` 新增 / `downgrade()` 删除 | **条件可逆（依赖备份表）** | `downgrade()` 先快照所有 `base_turn_epoch IS NOT NULL` 行（`entity_type='operation'`），再 `DROP COLUMN`；再次 `upgrade()` 还原并删除备份表 |
| 无租约或半空租约 `IN_PROGRESS` → `UNCERTAIN`（`LEGACY_UNLEASED_IN_PROGRESS`） | `upgrade()` | **有意不可逆** | `WHERE status = 'IN_PROGRESS' AND (lease_owner IS NULL OR lease_expires_at IS NULL)`；安全收敛禁止自动重试 |
| 共享表历史自由文本净化（`incidents`、`trace_events`、`outbox_events`、`agent_tasks`） | `upgrade()`（按 500 条批处理） | **有意不可逆** | 仅净化共享导出表，标注 `legacy_sanitized = true`；**私有 `copilot_messages` 原文从不修改** |

---

## 3. 为什么必须强制 Zero-Write Dwell

1. **备份表是静态快照，不记录停驻期增量写入**：
   `copilot_epoch_downgrade_backup` 仅在执行 `downgrade()` 瞬间保存既有 `turn_epoch` 与非空 `base_turn_epoch`。在 `0014` 版本结构下，数据库不存在 `turn_epoch` 与 `base_turn_epoch` 列，无法记录新写入或轮次推进。
2. **纯文本轮次在 `turn_epoch = 1` 会话上不留残留状态标记**：
   若停驻于 `0014` 期间允许业务写入，一个原本处于 `turn_epoch = 1, active_incident_id IS NULL, status = 'ACTIVE', pending_context = {}` 的会话可能完成纯文本问答并推进业务含义，但重升 `0015` 后上述字段仍与初始干净状态无异，无法由迁移自动重建真实 epoch。
3. **运行时守卫的真实保护边界（`F-21A-02`）**：
   重升 `0015` 后，`backend/app/copilot/service.py` 中的单一真源 `_is_stale_turn_epoch()`（第 1008 行）及与之四谓词对齐的 `_OpLeaseHeartbeat` SQL（第 83–167 行）会在以下任一条件满足时对遗留 `base_turn_epoch IS NULL` 操作执行 **Fail-Closed**（拒绝重绑定与心跳续租，返回 `409 STALE_CONVERSATION_STATE`）：
   - `COALESCE(turn_epoch, 1) > 1`
   - `active_incident_id IS NOT NULL`
   - `status != 'ACTIVE'`
   - `pending_context` 非空（非 `NULL` 且非 `'{}'::jsonb`）
   该守卫仅保障已推进/非初始会话不被旧 `NULL` epoch 操作覆盖，**不构成对 `0014` 停驻期间任意业务写入的支持承诺**。

---

## 4. 维护窗口与降级前停写检查（Pre-Downgrade）

执行降级前，DBA / 值班负责人必须逐项完成并留存命令输出：

1. **宣布维护窗口并阻断全部写入口**：
   - 在网关/Ingress 或应用层停止/排空全部写流量（特别是 `/api/v1/copilot/conversations` 及其 `/messages`、`/operations/*/reconcile`、`/sync`）。
   - 停止所有连接目标库的 `backend-api`、`backend-worker`、`outbox-relay` 及写请求副本，确认 `pg_stat_activity` 中无在途业务写连接。
2. **停服期间通过只读 SQL 核验安全停写开关（严禁依赖已停服的在线 API）**：
   - 维护窗口内 API 进程已停止，**不得**依赖需要在线鉴权的 `GET /api/v1/safety/write-stop`。改为使用独立只读 `PG_DUMP_DATABASE_URL` / `libpq` 连接直查 `safety_write_controls`（表结构见 `0008_safety_write_controls.py`）：
     ```sql
     SELECT control_key, enabled, reason, updated_by, updated_at
     FROM safety_write_controls
     WHERE control_key = 'emergency_write_stop';
     ```
   - 预期：**严格返回 1 行且 `enabled = true`**。若表缺失、查询报错、无记录或 `enabled = false`，立即 **`HOLD`**，不得继续降级。
3. **区分 SQLAlchemy URL 与 `libpq` / `pg_dump` URL 并创建完整逻辑备份（严禁省略）**：
   - 项目应用与 Alembic 使用 SQLAlchemy 异步连接串 `DATABASE_URL`（例如 `postgresql+asyncpg://...`，详见 `backend/app/config.py:19` 与 `backend/alembic/env.py:29-33`），**不能**直接传给 `pg_dump` 或 `psql`（`libpq` 会因未知 URI scheme `postgresql+asyncpg://` 直接报错退出）。
   - **推荐做法（优先）**：由运维/DBA 单独提供经过验证的标准 `libpq` 连接串环境变量 `PG_DUMP_DATABASE_URL`（`postgresql://...`），或使用 `PGHOST`、`PGPORT`、`PGUSER`、`PGDATABASE` 配合权限为 `0600` 的 `~/.pgpass`（或 `PGPASSFILE`）。**严禁将密码直接写入命令行参数、Shell 历史、日志或审计报告。**
   - **SSL 参数兼容性**：`asyncpg` 常用 `ssl=require` 等参数，而 `libpq` 使用 `sslmode=require` / `sslmode=verify-ca` / `sslmode=verify-full`（及按需配置 `sslrootcert=...`）。遇到任何 `ssl=` 或非标准查询参数时，不得做猜测性字符串替换，必须由 DBA 显式提供已验证的 `PG_DUMP_DATABASE_URL`。
   - **可选受控转换辅助（仅在无法预置独立连接串、且确认不含 `asyncpg` 专属参数时使用；仅从环境变量读取，绝不打印连接串）**：
     ```bash
     # 仅校验并将 scheme 从 postgresql+asyncpg 改为 postgresql；遇 ssl= 等不兼容参数立即 Fail-Loud 退出
     python3 - <<'PY'
     import os, sys, urllib.parse

     raw = os.environ.get("DATABASE_URL", "")
     if not raw:
         sys.exit("ERROR: DATABASE_URL is empty; provide verified PG_DUMP_DATABASE_URL.")
     parts = urllib.parse.urlsplit(raw)
     if parts.scheme != "postgresql+asyncpg":
         sys.exit(f"ERROR: unexpected scheme {parts.scheme!r}; provide verified PG_DUMP_DATABASE_URL.")
     qs = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
     allowed_libpq_keys = {"sslmode", "sslrootcert", "sslcert", "sslkey", "application_name", "connect_timeout", "target_session_attrs"}
     bad = [k for k, _ in qs if k not in allowed_libpq_keys]
     if bad:
         sys.exit(f"ERROR: incompatible or unverified query params {bad}; provide verified PG_DUMP_DATABASE_URL.")
     # 仅输出校验结果，绝不打印含凭证的 URL
     print("COMPAT_CHECK=OK (scheme=postgresql, query_keys=" + ",".join(k for k, _ in qs) + ")")
     PY
     ```
     > 上述脚本只做安全校验，不向 stdout 输出凭证。若输出 `ERROR`，必须由 DBA 独立提供经过验证的 `PG_DUMP_DATABASE_URL` 后再继续。
   - **执行备份（通过 `PGPASSFILE` 或已注入的 `PG_DUMP_DATABASE_URL`；`--dbname` 不在文档中硬编码密码）**：
     ```bash
     : "${PG_DUMP_DATABASE_URL:?Provide a verified libpq postgresql:// URL via PG_DUMP_DATABASE_URL}"
     export PGPASSFILE="${PGPASSFILE:-$HOME/.pgpass}"
     pg_dump --format=custom --no-owner \
       --dbname="$PG_DUMP_DATABASE_URL" \
       --file="backup_pre_0014_downgrade_$(date -u +%Y%m%dT%H%M%SZ).dump"
     ```
4. **核查当前版本与活跃 `IN_PROGRESS` 操作**（只读 SQL）：
   ```sql
   SELECT version_num FROM alembic_version;

   SELECT status,
          count(*) AS cnt,
          count(*) FILTER (WHERE lease_owner IS NULL OR lease_expires_at IS NULL) AS unleased_cnt,
          count(*) FILTER (WHERE lease_expires_at > now()) AS active_lease_cnt
   FROM copilot_message_operations
   GROUP BY status
   ORDER BY status;
   ```
   - 预期：`version_num = '0015_copilot_legacy_compat'`；`active_lease_cnt = 0`（等待在途请求排空后再继续）。
   - 若发现意外的活跃写连接，终止降级并先完成排空。
5. **记录停驻基准快照**（覆盖可能发生原地 `UPDATE` 的关键表；字段严格对齐 `backend/app/db/models.py`）：
   ```sql
   -- 基准 A：行数、主键/版本累计值与时间戳水位（必须将输出保存为 pre_dwell_baseline.txt）
   SELECT 'copilot_conversations' AS tbl,
          count(*) AS row_cnt,
          COALESCE(sum(version), 0) AS ver_or_cnt_sum,
          COALESCE(max(updated_at), '-infinity'::timestamptz) AS ts_watermark_1,
          '-infinity'::timestamptz AS ts_watermark_2
   FROM copilot_conversations
   UNION ALL
   SELECT 'copilot_messages',
          count(*),
          COALESCE(max(id), 0),
          COALESCE(max(created_at), '-infinity'::timestamptz),
          '-infinity'::timestamptz
   FROM copilot_messages
   UNION ALL
   SELECT 'copilot_message_operations',
          count(*),
          COALESCE(max(id), 0) + COALESCE(sum(fencing_token), 0),
          COALESCE(max(updated_at), '-infinity'::timestamptz),
          '-infinity'::timestamptz
   FROM copilot_message_operations
   UNION ALL
   SELECT 'incidents',
          count(*),
          COALESCE(sum(version), 0),
          COALESCE(max(updated_at), '-infinity'::timestamptz),
          '-infinity'::timestamptz
   FROM incidents
   UNION ALL
   SELECT 'agent_tasks',
          count(*),
          COALESCE(sum(attempt_count), 0),
          COALESCE(max(locked_at), '-infinity'::timestamptz),
          COALESCE(GREATEST(max(completed_at), max(dead_lettered_at)), '-infinity'::timestamptz)
   FROM agent_tasks
   UNION ALL
   SELECT 'outbox_events',
          count(*),
          COALESCE(max(id), 0) + COALESCE(sum(retry_count), 0),
          COALESCE(max(published_at), '-infinity'::timestamptz),
          COALESCE(max(dead_lettered_at), '-infinity'::timestamptz)
   FROM outbox_events
   UNION ALL
   SELECT 'trace_events',
          count(*),
          COALESCE(max(id), 0),
          COALESCE(max(created_at), '-infinity'::timestamptz),
          '-infinity'::timestamptz
   FROM trace_events
   ORDER BY tbl;

   -- 基准 B：PostgreSQL 行级 DML 统计计数快照（保存为 pre_dwell_stats.txt）
   SELECT relname, n_tup_ins, n_tup_upd, n_tup_del
   FROM pg_stat_user_tables
   WHERE relname IN (
     'copilot_conversations',
     'copilot_messages',
     'copilot_message_operations',
     'incidents',
     'agent_tasks',
     'outbox_events',
     'trace_events',
     'safety_write_controls'
   )
   ORDER BY relname;
   ```
   > **准确性边界声明**：普通行数检查及上述水位/统计快照**不是**完整数据一致性的密码学证明（例如原地更新非版本化/非 `updated_at` 触发列或统计重置均可能影响单一指标）。必须与“应用完全停写 + 数据库只读会话限制 + 完整 `pg_dump` 备份”组合执行，不得单独依赖行数检查宣称零写入。

---

## 5. 降级步骤与停驻期不变量

### 5.1 执行降级

```bash
cd backend
alembic downgrade 0014_copilot_conv_idem_ver
```

### 5.2 降级后即时核验（只读 SQL）

```sql
SELECT version_num FROM alembic_version;
-- 预期: 0014_copilot_conv_idem_ver

SELECT entity_type, count(*) AS backup_rows
FROM copilot_epoch_downgrade_backup
GROUP BY entity_type
ORDER BY entity_type;
```

- 确认 `copilot_epoch_downgrade_backup` 已创建且包含 `conversation` 全部行与此前非空的 `operation` 行。
- **严禁手动删除、截断或修改 `copilot_epoch_downgrade_backup`。**

### 5.3 Zero-Write Dwell 停驻期必须保持的不变量

在 `version_num = '0014_copilot_conv_idem_ver'` 期间：
- 不启动 Copilot 写入服务，不接受新会话创建、消息发送、`reconcile` 或 `/sync` 写操作。
- 不执行任何人工 DML 修改 `copilot_conversations`、`copilot_messages`、`copilot_message_operations` 或关联 `incidents`。
- 如必须向用户开放服务，仅限严格只读查询（建议在数据库账号层通过 `SET default_transaction_read_only = on` 或网关只读路由兜底）。

---

## 6. 恢复步骤（Re-Upgrade 至 `0015`）与恢复后验证

### 6.1 重升前检查 `SKILLS_DIR`（防 Fail-Loud 中断）

`0015_copilot_legacy_compat.py`（第 36–64 行）在执行共享表历史净化时会从 `SKILLS_DIR`（未设置时回退 `get_settings().skills_dir`）加载本地 Runbook Skill 列表，**加载失败会直接抛错中止迁移**，以避免合法 `suggested_skill` 被静默清空。执行前确认 `SKILLS_DIR` 指向真实可读且包含项目 Runbook 定义的目录。

### 6.2 停驻期零写入复核（执行 `upgrade` 前）

在停驻于 `0014` 期间保持服务停服状态下，重新运行第 4 节步骤 5 的 **基准 A** 与 **基准 B** 只读 SQL，并导出至 `post_dwell_baseline.txt` / `post_dwell_stats.txt`，使用 `diff -u` 逐行比对：
```bash
diff -u pre_dwell_baseline.txt post_dwell_baseline.txt
diff -u pre_dwell_stats.txt post_dwell_stats.txt
```
- 两份比对输出均必须为空（退出码 `0`）；所有 `row_cnt`、`ver_or_cnt_sum`、`ts_watermark_1`、`ts_watermark_2` 及 `n_tup_ins` / `n_tup_upd` / `n_tup_del` 必须完全一致。
- 若存在**任何差异**（或发现 `pg_stat_user_tables` 计数被重置），**立即进入 `HOLD`，严禁自动继续执行 `alembic upgrade`**，转入第 7 节升级处置流程。

### 6.3 执行重新升级

```bash
cd backend
alembic upgrade 0015_copilot_legacy_compat
```

### 6.4 恢复后强制验证清单

1. **Alembic 版本与备份表已清理**（只读 SQL）：
   ```sql
   SELECT version_num FROM alembic_version;
   -- 预期: 0015_copilot_legacy_compat

   SELECT to_regclass(current_schema() || '.copilot_epoch_downgrade_backup') AS backup_table;
   -- 预期: NULL（已还原并自动 DROP）
   ```
2. **列值完整性与无租约 `IN_PROGRESS` 收敛**（只读 SQL）：
   ```sql
   SELECT count(*) AS invalid_epoch_cnt
   FROM copilot_conversations
   WHERE turn_epoch IS NULL OR turn_epoch < 1;
   -- 预期: 0

   SELECT count(*) AS unleased_in_progress_cnt
   FROM copilot_message_operations
   WHERE status = 'IN_PROGRESS'
     AND (lease_owner IS NULL OR lease_expires_at IS NULL);
   -- 预期: 0
   ```
3. **Copilot 间接归属完整性只读预检**：
   通过只读数据库连接调用 `app.copilot.service.run_copilot_ownership_integrity_preflight(session)`（第 575 行），确认汇总违例数为 `0`（若大于 `0`，保持写流量关闭并人工审计）。
4. **安全停写状态只读 SQL 核验（应用恢复前）**：
   在启动任何应用副本前，直查 `safety_write_controls`：
   ```sql
   SELECT control_key, enabled, reason, updated_by, updated_at
   FROM safety_write_controls
   WHERE control_key = 'emergency_write_stop';
   ```
   预期严格返回 1 行且 `enabled = true`（否则立即 **`HOLD`**）。
5. **逐步恢复应用流量并执行 API 二次核验**：
   确认上述 1–4 项全部通过后，先恢复只读/常规 API 副本（保持高危写开关关闭），随后携带有效 Bearer Token 调用 `GET /api/v1/safety/write-stop`，二次确认返回 `"enabled": true` 且 `"fail_closed_fallback": false`，再恢复 Worker 与 Relay 进程。

---

## 7. 异常与升级处置（Violation / Escalation）

出现以下任一情况时，**立即保持 `HOLD`（禁止放行写流量）并上报 DBA / 安全负责人**：

1. **停驻期检测到业务写入**：对比第 4.5 节与第 6.2 节发现行数、最大 ID 或 `updated_at` 发生变化。
   - **处置**：禁止直接忽略并放行；保留现场 `pg_dump`，比对写入前后的备份快照，逐会话核实是否发生无状态标记的纯文本轮次或新工单关联；必要时将受影响旧操作置为人工核实态并评估是否从降级前快照恢复。
2. **`copilot_epoch_downgrade_backup` 缺失或损坏**：
   - **处置**：不得直接启动业务写服务；使用第 4.3 节 `pg_dump` 恢复至独立隔离实例后提取并核验历史 epoch 与归属状态。
3. **`alembic upgrade 0015_copilot_legacy_compat` 因 `SKILLS_DIR` 失败中止**：
   - **处置**：修正 `SKILLS_DIR` 环境变量指向有效 Runbook 目录后重跑升级；不得临时注释净化逻辑绕过检查。
4. **持久化数据库已位于 `0015` 但无法证明实际迁移文件版本**：
   - **处置**：立即 `HOLD`，对照 `0015_copilot_legacy_compat.py` 校验 `turn_epoch`、`base_turn_epoch` 与 `legacy_sanitized` 状态及 `git` 发布记录，不得仅凭 `alembic_version` 字符串推定版本一致。

---

## 8. 自动化回归证据引用

以下两条真实 PostgreSQL 16 迁移路径已在 Batch 2 Closure（`594e12f`）中完成 RED → GREEN 验证（详见 `backend/tests/test_phase90_stage102_audit_batch2_closure.py` 与 `docs/PHASE90_STAGE102_DELIVERY_EVIDENCE_ARCHIVE.md`）：
- `0014 -> 0015` 正常升级：禁止遗留 `NULL` `base_turn_epoch` 操作重绑定已推进会话（返回 `409 STALE_CONVERSATION_STATE`）。
- `0015 -> 0014 -> 0015` 降级再升级：验证 `copilot_epoch_downgrade_backup` 还原 `turn_epoch` / `base_turn_epoch` 并自动清理备份表，且禁止陈旧 `NULL` epoch 覆盖会话状态。
