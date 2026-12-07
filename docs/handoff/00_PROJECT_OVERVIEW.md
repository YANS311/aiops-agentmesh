# 00. AIOps-AgentMesh 项目总览（跨专业协作快速导读）

- **代码基线**：`main` 分支 `4251f8d`（2026-12-07）
- **适用对象**：网络安全、网络架构、专业运维（SRE/平台）及研发协作同学
- **项目归属边界说明**：`AIOps-AgentMesh` 是本人当前在多智能体工程实践方向独立/核心主导的具体业务项目（智能运维排障与评测控制面）。公司其他数字人、虚拟主播或内容生成类业务线不在本项目交付范围内，亦不作为本项目成果陈述。

---

## 1. 核心业务问题与目标使用者

### 解决什么问题？
传统微服务与数据库告警处置高度依赖人工逐项查日志、查锁表、拼上下文，响应慢；而直接让大模型自动执行线上修复又面临**幻觉误操作、越权修改、异步任务丢状态、模型迭代效果无法量化**四大生产风险。

`AIOps-AgentMesh` 将故障处置拆解为**“只读取证 $\rightarrow$ 多智能体共识诊断 $\rightarrow$ 人工审批门禁 $\rightarrow$ 受控白名单执行 $\rightarrow$ 独立后置校验 $\rightarrow$ 轨迹审计与评测”**的受控闭环。

### 目标使用者
- **一线值班 SRE / 运维工程师（`SRE_APPROVER`）**：接收结构化根因诊断与现场证据，审阅修复计划、影响半径与回滚预案，决定批准或拒绝高危操作。
- **研发 / 审计只读人员（`VIEWER`）**：查看故障单队列、审计轨迹、AgentEval 评测指标及可观测关联数据，无高危写与审批权限。
- **跨专业评审方（网安 / 网络 / 运维）**：审阅认证授权边界、网络隔离矩阵、容灾恢复能力及生产就绪（PRR）门禁。

---

## 2. 端到端排障流程（业务视角）

1. **告警接入**：Alertmanager Webhook（或受控排障入口）触发告警，系统基于指纹进行并发去重。
2. **异步调度与只读取证**：后台 Worker 抢占任务，并行调用只读探针（PG16 `pg_locks`/`pg_stat_activity`、Redis `INFO`/`SLOWLOG`、Loki、Tempo 及授权内网 A2A Peer），严禁诊断阶段执行写操作。
3. **共识仲裁与修复提案**：多智能体交叉诊断并产出共识；若分歧过大或置信度不足，直接 Fail-Closed 进入 `NEEDS_HUMAN_REVIEW`。共识达成后生成带 `execution_plan_hash` 与 TTL 的修复提案，挂起在 `PENDING_APPROVAL`。
4. **人工审批与受控执行**：仅 `SRE_APPROVER` 可批准；执行前 Worker 再次核验审批未过期、计划未被篡改、目标符合 4 重白名单后方可执行受控动作（当前真实执行器仅限白名单 PG16 会话终止，其余动作显式标为 `SIMULATED`）。
5. **独立 Post-Check 与审计归档**：不轻信写工具自身返回值，通过独立只读查询确认故障解除（`VERIFIED` / `FAILED` / `UNKNOWN`），全过程记录 `TraceEvent` 与 `IncidentTrajectory` 并供 `AgentEval` 回归评测。

---

## 3. 当前实现进度与验证等级（严格区分环境）

| 能力模块 | 代码已实现 | 测试环境验证 | 真实隔离环境验证 | 企业生产环境验证 |
| :--- | :---: | :---: | :---: | :---: |
| 异步调度底座（PG16 `SKIP LOCKED` + Outbox + Redis Streams + DLQ） | ✅ | ✅（115 项 `pytest`） | ✅（50 并发 + `SIGKILL` 混沌） | ❌ 未接入 |
| Fail-Closed 审批、计划哈希防篡改、Worker TOCTOU 防护 | ✅ | ✅（含 5/5 变异测试） | ✅（隔离 PG16 实测） | ❌ 未接入 |
| 真实 PG16 行锁自愈（白名单 `pg_terminate_backend`）+ 独立 Post-Check | ✅ | ✅ | ✅（`target_order_svc` 实测） | ❌ 未接入 |
| 可替换 OIDC 身份认证适配层（PKCE + JWKS + 角色映射 + JTI 撤销） | ✅ | ✅（RSA2048 模拟 IdP） | ❌ 待接真实企业 IdP | ❌ 未接入 |
| 独立 PG16 逻辑备份与恢复演练（`pg_dump` / `pg_restore`） | ✅ | ✅ | ✅（6 表 100% 精确一致） | ❌ 缺 WAL PITR |
| 供应链安全门禁（Gitleaks + `pip-audit` + `npm audit` + `Trivy`） | ✅ | ✅（GitHub CI 运行） | ⚠️ 后端镜像 `Trivy` 仍拦截待处置 | ❌ 未签收 |
| K8s Helm Chart 与预发编排 | ✅ | ✅（`helm lint` / 渲染） | ❌ 本地无 K8s 集群（`BLOCKED`） | ❌ 未部署 |
| 控制台多路由（React Router 4 路由）与 PG16 真服务端分页 | ✅ | ✅ | ✅（本地 Docker + 浏览器 E2E） | ❌ 未接入 |

---

## 4. 本地隔离演示方式

- **本地 Docker 编排**：`docker compose -f docker-compose.prod.yml up -d`（默认绑定 `127.0.0.1:8088`，`/metrics` 已在 Nginx 层对外返回 `403`）。
- **认证说明**：默认演示使用隔离的强随机 Token（配置于本地 `.env`，严禁入库）；接入企业 IdP 时切换 `AUTH_MODE=oidc`。

---

## 5. 当前跨专业协作目标

本次交付并非申请直接上线生产（当前对企业生产上线结论为 **NO-GO**），而是邀请：
1. **网络安全同学**：评审威胁模型、OIDC 接入规范、A2A SSRF 白名单、Trivy 镜像漏洞处置及外部 LLM 数据合规边界（详见 `02_SECURITY_HANDOFF.md`）。
2. **网络架构同学**：评审内外网边界、服务端口通信矩阵、TLS/SSE 代理配置及内网防火墙策略（详见 `03_NETWORK_HANDOFF.md`）。
3. **专业运维（SRE）同学**：评审 K8s 多副本部署、PG16/Redis 高可用与 WAL PITR 方案、SLO/RTO/RPO 定义及值班接管手册（详见 `04_SRE_HANDOFF.md`、`05_OPERATIONS_RUNBOOK.md`）。
