# 05. 运维排障操作手册（Operations Runbook — PG16 行锁阻塞场景）

- **适用场景**：PostgreSQL 16 行锁阻塞（`slow_sql_lock_contention`，已通过隔离环境真实故障注入与自愈验收）
- **重要操作属性区分**：
  - **无副作用 / 只读操作**：查询 `pg_locks`、`pg_stat_activity`、查看审计轨迹、执行 Dry-Run 预检。
  - **不可逆操作（高危）**：执行 `pg_terminate_backend(pid)` 会**立即强制断开目标数据库连接并回滚其未提交事务，属于不可逆操作，不能直接“撤销”**。恢复业务状态需依赖上游应用重连重试或业务侧补偿，严禁将其误解为可一键回滚动作。

---

## 1. 故障现象与告警触发条件

- **业务现象**：目标服务（如 `target_order_svc`）写请求超时、连接池等待堆积、接口 P99 飙升。
- **告警触发条件**：Prometheus 采集到 `aiops_pg_waiting_locks > 0` 持续 `5s`，触发 `AIOpsPgLockContention`（`severity: critical`, `fault_type: slow_sql_lock_contention`），经 Alertmanager 推送至 `POST /api/v1/webhooks/alertmanager`。

---

## 2. 证据采集方式与根因判断依据

### 自动只读取证（Agent 执行）
- `inspect_pg_locks`：真实查询 `pg_locks`（`waiting_locks`）与 `pg_blocking_pids(pid)`（`blocking_pids`），返回 `evidence_source=LIVE`、`probe_available=True`。
- `query_slow_sql_logs`：查询 Loki 慢 SQL/错误日志（若 Loki 不可达则明确返回 `log_source_available=False`，零伪造）。

### 人工独立核查 SQL（只读、无副作用 Dry-Run 预检）
值班 SRE 在审批前，**必须**在目标库或控制台证据区确认阻塞源满足全部 4 项安全前提：
```sql
SELECT
    a.pid,
    a.usename,
    a.application_name,
    a.state,
    r.rolsuper AS is_superuser,
    now() - a.xact_start AS xact_age,
    pg_blocking_pids(w.pid) AS blocking_pids,
    left(a.query, 200) AS query_sample
FROM pg_stat_activity a
LEFT JOIN pg_roles r ON r.rolname = a.usename
JOIN pg_stat_activity w ON a.pid = ANY(pg_blocking_pids(w.pid))
WHERE w.wait_event_type = 'Lock';
```

**根因成立依据**：
1. `waiting_locks >= 1` 且存在明确非空 `blocking_pids`；
2. 阻塞会话处于 `idle in transaction` 或长时间持有 `ExclusiveLock`/`RowExclusiveLock`；
3. 阻塞会话属于预期业务应用（`application_name = 'target_order_svc'`）且非超级用户（`rolsuper = false`）。

---

## 3. 允许操作 vs 禁止操作

### 允许执行的操作
- 只读查询 `pg_locks`、`pg_stat_activity`、Loki 日志、Tempo Trace。
- 在确认满足 4 重白名单前提后，由 `SRE_APPROVER` 人工审批执行 `cancel_blocking_backend_pid`（底层调用 `pg_terminate_backend(pid)`）。
- 当影响面不明确时，点击「拒绝（Reject）」终止自动化流程并转 DBA 人工处置。

### 严禁执行的操作
- **严禁**未经 `SRE_APPROVER` 审批直接触发写操作（系统 Fail-Closed 返回 403）。
- **严禁**终止非白名单 `application_name`、超级用户（`rolsuper=true`）、数据库复制/后台进程或控制面自身连接（`pg_backend_pid()`）。
- **严禁**在 `POST_CHECK_FAILED` 或 `UNKNOWN` 状态下对写任务进行盲目自动重试或强制重放 DLQ（系统已对存在写副作用的 DLQ 重放返回 `409 Conflict`）。

---

## 4. 人工审批条件与受控执行

审批前由 `SRE_APPROVER` 逐项核对：
1. 控制台展示的 `blocking_pids`、`target_resource`、`blast_radius` 与现场只读核查一致；
2. 审批未超期（默认 TTL `APPROVAL_TTL_SECONDS=900` 秒）；
3. 确认被终止会话对应的业务事务支持幂等重试或可接受事务回滚（**不可逆提醒**）。

审批通过后，Worker 在执行前自动执行 TOCTOU 防护（重检 `expires_at`、`tool_name`、`execution_plan_hash`）及 4 重实时白名单校验，随后执行 `pg_terminate_backend(pid)`。

---

## 5. 独立 Post-Check 与异常状态（`FAILED` / `UNKNOWN`）处置

系统执行完毕后调用 `run_remediation_post_check`，先执行 `SELECT pg_stat_clear_snapshot()` 清除会话级统计缓存，再独立查询 `pg_stat_activity` 与 `pg_locks`：
- **`VERIFIED`**：目标 PID 已消失且 `waiting_locks == 0` $\rightarrow$ 确认阻塞解除，观察上游服务指标恢复。
- **`FAILED`**：独立探针检测到 `waiting_locks > 0` 或阻塞仍存在 $\rightarrow$ 系统标记故障单 `FAILED` 且禁用自动重试；**值班人员立即人工接管**，排查是否出现级联新锁源或长事务重建。
- **`UNKNOWN`**：Post-Check 超时、数据库连接异常或 `NO_MATCHING_TARGET` $\rightarrow$ 系统标记 `NEEDS_HUMAN_REVIEW` 且禁用自动重试；**值班人员必须手动执行第 2 节只读 SQL 核对数据库真实状态**，禁止凭猜测重复点击执行。

---

## 6. 应急停止、人工接管与升级流程

1. **一键熔断自动化写能力**：将环境变量 `ENABLE_LIVE_REMEDIATION` 设为 `false` 并滚动重启 `backend-worker`（所有写工具立即降级为 `SIMULATED`，零基础设施变更）。
2. **人工接管**：在控制台对挂起故障单执行 `Reject`，由值班 SRE/DBA 按传统数据库应急预案（限流上游应用、排查慢事务 SQL、必要时人工 `pg_cancel_backend` 优先于 `pg_terminate_backend`）接管。
3. **升级路径**：若 10 分钟内锁阻塞未收敛或波及核心账务主库，立即升级至值班 DBA 与业务负责人（具体升级联系人名单与 SLA **待专业运维补充固化**）。
