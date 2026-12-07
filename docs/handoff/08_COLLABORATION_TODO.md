# 08. 跨专业四方协作清单（网安 / 网络 / 运维 / 开发）

> 本清单聚焦**需要解决的实际工程问题**，明确各方输入、落地方与验收标准，避免空泛罗列技术名词。

---

## 一、 需网络安全团队（InfoSec）协作事项

| 编号 | 当前实际问题 | 已有工程实现 | 为什么需要网安参与 | 希望网安提供的意见/交付物 | 后续落地方 | 验收标准 | 当前状态 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **SEC-1** | 控制面在线演示仍用静态 Bearer Token，无法满足企业员工离职即失效与统一审计要求 | 已完成 IdP 无关 `OIDCAuthProvider`（RS256/JWKS/PKCE/角色映射/JTI 撤销）并通过模拟测试 | 需要对接企业真实身份源并确定合规的 Token 有效期与撤销策略 | 提供预发 OIDC Issuer/JWKS/Client ID、角色 Claim 命名规范及 Token TTL 要求 | 开发联调配置 + 网安验收 | 真实企业账号登录获取 JWT，`VIEWER` 403、`SRE_APPROVER` 审批留痕为真实员工邮箱/工号 | 待启动 |
| **SEC-2** | 云端 CI `Trivy` 在 `aiops-agentmesh-backend:ci`（`python:3.12-slim`）检出可修复高危 CVE，门禁处于阻断态 | CI 已集成 Gitleaks + `pip-audit` + `npm audit` + `Trivy` 并留存 `security-scan-reports` Artifact（47.8 KB） | 需网安评估剩余 OS 层 CVE 的实际可利用性与基线镜像合规白名单 | 审阅 `trivy-backend.json` 报告，确认采用企业合规基础镜像或批准切换 `alpine`/distroless | 开发修改 Dockerfile + 网安复核 | 云端 `security-ci` 全绿，零未审批 `CRITICAL`/`HIGH` 漏洞 | 进行中（CI 阻断） |
| **SEC-3** | 开启真实外部 LLM（如 DeepSeek）时，告警与数据库诊断片段会外发第三方，存在数据出境/泄密风险 | 已实现日志/Span 凭证脱敏与默认 `LLM_PROVIDER=mock` 隔离 | 研发无权单方面决定企业故障数据是否允许调用公网大模型 API | 明确生产是否必须接入企业内网私有化模型网关，并给出告警载荷字段脱敏红线 | 开发接入指定网关 + 网安合规签收 | 生产环境零敏感字段外发公网，通过合规评审 | 待评审 |
| **SEC-4** | 高危写操作（如终止 PG 会话）当前为单人 `SRE_APPROVER` 审批，且审计轨迹仅存 PG 常规表 | 已落地 4 重白名单、TOCTOU 计划哈希校验与全量 `TraceEvent` 记录 | 需确认核心库写操作是否需要双人复核（四眼原则）及外部防篡改审计归档 | 给出高危动作审批分级要求及 SIEM 审计日志接入格式 | 开发补充策略 + 网安验收 | 满足企业变更审计规范并完成红队 Prompt 注入复测 | 待评审 |

---

## 二、 需网络架构团队（Network）协作事项

| 编号 | 当前实际问题 | 已有工程实现 | 为什么需要网络架构参与 | 希望网络侧提供的意见/交付物 | 后续落地方 | 验收标准 | 当前状态 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **NET-1** | 应用层虽已限制 `A2A_ALLOWED_HOSTS` / 端口，但仍存在 DNS Rebinding 或容器直连内网非授权网段风险 | 已实现应用层 SSRF 白名单、元数据 IP 阻断与禁用重定向 | 应用层白名单需要与基础设施层 L3/L4 防火墙（`NetworkPolicy`）形成纵深防御 | 评审 `03_NETWORK_HANDOFF.md` 通信矩阵，输出目标环境的 Default-Deny `NetworkPolicy` 与 Egress 白名单 | 网络/运维下发策略 + 联调验证 | 容器内无法访问 `169.254.169.254`、非授权 DB/Redis 端口，合法 A2A Peer 正常连通 | 待评审 |
| **NET-2** | 控制面当前仅在本地 `127.0.0.1:8088` 明文运行，公网穿透下 SSE 长连接易被代理截断 | `nginx.conf` 已关缓冲/设 3600s 超时且前端具备 REST Polling 降级 | 生产环境需确定内网专属域名、HTTPS TLS 终止与企业反代/WAF 对 SSE 的放行规则 | 提供预发/生产内网 Ingress 域名、TLS 证书策略及 WAF SSE 白名单配置 | 网络配置网关 + 开发联调 | HTTPS 正常访问，`/metrics` 外网返回 403，SSE 在企业网关下稳定推送 | 待评审 |

---

## 三、 需专业运维团队（SRE / DBA）协作事项

| 编号 | 当前实际问题 | 已有工程实现 | 为什么需要专业运维参与 | 希望运维提供的意见/交付物 | 后续落地方 | 验收标准 | 当前状态 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **OPS-1** | 本地无 K8s 集群，Helm Chart 的多副本调度、滚动升级、回滚与外部 Secret 注入尚未在真实集群实测 | 已完成 `charts/aiops-agentmesh` 并通过 CI `helm lint --strict` 与全量模板渲染 | 需要预发 K8s 集群、外部 Secret 体系及多节点环境验证真实部署与回滚 | 提供预发 K8s Namespace、Secret 注入方式，协同执行 `helm install` / `upgrade` / `rollback` | 运维主导集群 + 开发配合 | 多副本 API/Worker 就绪，Alembic Hook 成功，滚动升级零中断，回滚 1 分钟内恢复 | 待启动（本地 `BLOCKED`） |
| **OPS-2** | 当前 PG16 与 Redis 7 为单实例，且仅完成逻辑快照恢复（无连续 WAL PITR），无法满足生产高可用 | 已完成独立 PG16 `pg_dump`/`pg_restore` 实测（6 表 100% 一致）与 Redis AOF | 生产级主从 Failover、WAL 归档存储与 PITR 依赖企业 DBA/云数据库基建 | 确定生产 PG16 HA 与 Redis Sentinel/Cluster 方案，联合执行一次主从切换与 PITR 演练 | 运维/DBA 主导 + 开发验证业务重连 | 切换期间零任务丢失（`DupTasks=0`、`XPENDING=0`），产出实测 RTO/RPO 报告 | 待启动 |
| **OPS-3** | 可观测栈（Prometheus/Alertmanager/Loki/Tempo/Grafana）仅存在于本地叠加层，且缺企业级 SLO 与值班机制 | 已完成 OTel 全链路透传、Span Link、3 条核心告警规则及 `05_OPERATIONS_RUNBOOK.md` | 监控告警必须并入企业现有 On-Call 值班台，且 SLO/RTO/RPO 需由运维与业务方联合定义 | 协助并网现有监控平台，确认 SLO/RTO/RPO 目标与 `NEEDS_HUMAN_REVIEW`/`UNKNOWN` 升级联系人 | 运维主导并网 + 开发适配指标 | 真实告警触发并送达控制面，Grafana 按 `trace_id` 一键下钻，值班手册签收 | 待评审 |
| **OPS-4** | 上线前缺少真实业务流量的无风险试运行与灰度切流机制 | 已具备 `ENABLE_LIVE_REMEDIATION=false` 一键熔断开关 | 影子流量复制与灰度切流涉及生产网关与变更审批流程 | 制定 7 天 Shadow Traffic 试运行方案与 `10% -> 50% -> 100%` 灰度准入标准 | 运维 + 开发联合值守 | 连续 7 天试运行零 P0 故障，完成 10/10 PRR 正式签收 | 待排期 |

---

## 四、 开发侧后续待落实事项（Dev）

| 编号 | 当前问题与待办 | 触发条件 | 验收标准 | 当前状态 |
| :--- | :--- | :--- | :--- | :---: |
| **DEV-1** | 将 OIDC JTI 撤销黑名单与 Webhook 滑动窗口限流从进程内存升级为 Redis 共享状态 | 多副本 `backend-api` 预发部署前 | 2 副本 API 下撤销一个 JTI 后，任意副本立即返回 `401` | 待实施 |
| **DEV-2** | 清理 `trivy-backend.json` 中的基础镜像高危 CVE（与网安确认基础镜像策略后） | 收到网安 SEC-2 评审意见后 | 云端 `security-ci` 全绿 | 待 SEC-2 确认 |
| **DEV-3** | 将 Golden Dataset 从 16 条核心 Case 扩充至 100+ 并在授权真实模型上跑完 `v2.0-hard-soft-gated` 评测 | 确定企业目标模型网关（SEC-3）后 | 注入拦截率 100%、根因准确率 $\ge 90\%$、无 Hard Assertion 违规 | 待 SEC-3 确认 |
| **DEV-4** | 在 PG16 真实自愈前增加 `backend_start` 时间戳绑定校验，进一步收敛极小概率 PID 复用风险 | 预发联调阶段 | 单元测试覆盖 PID 复用拒绝场景 | 待实施 |
