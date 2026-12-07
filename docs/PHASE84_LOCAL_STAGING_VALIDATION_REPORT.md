# AIOps-AgentMesh Phase 8.4 — Local Staging Validation 交付报告

- **日期**：2026-12-07
- **基线 Commit**：`aa795f2`（Phase 8.3 DevSecOps & Observability）
- **范围**：可替换 OIDC 身份认证适配层（IdP 无关）、独立 PG16 真实备份与恢复演练、Helm Chart / 本地 K8s 预发部署验证与未验证生产能力清单。

---

## 1. A. 可替换 OIDC 身份认证适配层（IdP-Agnostic）

### 1.1 架构与安全设计
- **核心文件**：`backend/app/auth/oidc.py`、`backend/app/auth/rbac.py`、`backend/app/config.py`、`backend/app/main.py`
- **认证抽象**：定义 `AuthProvider` 协议，支持 `AUTH_MODE=static`（隔离开发/测试静态 Token）与 `AUTH_MODE=oidc`（标准 OIDC，兼容 Keycloak / Okta / Entra ID / Dex / Auth0，不绑定单一厂商）。
- **核心能力**：
  1. **Authorization Code + PKCE（RFC 7636 `S256`）**：实现 `generate_pkce_pair()`、`build_oidc_authorize_url()`、`verify_pkce_challenge()`（常量时间比较）。
  2. **JWT 签名与声明校验**：通过标准 `/.well-known/openid-configuration` 自动发现或显式 `OIDC_JWKS_URI` 拉取 JWKS 公钥（支持 TTL 缓存与 `kid` 轮换刷新），强制校验 `RS256/RS384/RS512/ES256` 签名、`iss`、`aud`、`exp`、`sub`（禁止 `HS256`/无签名降级）。
  3. **多路径角色映射**：支持 `OIDC_ROLE_CLAIM_PATHS`（默认 `roles,groups,realm_access.roles`），将企业角色映射为 `SRE_APPROVER` 或 `VIEWER`；未命中角色返回 `401 OIDC_ROLE_UNMAPPED`。
  4. **审批身份强绑定**：将 JWT 中的真实用户标识（`preferred_username` / `email` / `sub`）写入 `Actor.actor_id`，持久化至 PG16 `remediation_approvals.approved_by` 与 `trace_events`。
  5. **Token 撤销策略**：支持 `revoke_jti(jti, ttl_seconds)` 黑名单，撤销后原有效 Token 立即返回 `401 OIDC_TOKEN_REVOKED`。
  6. **严禁生产静默降级**：`AUTH_MODE=oidc` 时缺失 `OIDC_ISSUER`/`OIDC_AUDIENCE` 启动即 Fail-Fast 报错，且任何静态演示 Token 均返回 `401`。

### 1.2 自动化测试结果（`backend/tests/test_phase84_oidc_auth.py`）
- **实测结果**：**3 passed in 3.79s**（使用真实 2048-bit RSA 密钥对 + 标准 OIDC Discovery/JWKS 模拟 IdP）：
  - `test_pkce_s256_authorize_url_and_verification`：PASS
  - `test_oidc_mode_fail_fast_rejects_missing_issuer`：PASS
  - `test_oidc_jwt_jwks_role_mapping_approval_audit_and_revocation`：PASS（覆盖 401 过期/错误 iss/错误 aud/未映射角色/静态 Token 拒收/JTI 撤销、VIEWER 403、SRE_APPROVER 真实身份 `alice.sre@example.com` 写入 PG16 审批表）
- **供应链检查**：新增 `PyJWT[crypto]>=2.10.0` 后执行 `pip-audit --skip-editable`：**`No known vulnerabilities found`**。

---

## 2. B. PostgreSQL 16 独立实例真实备份与恢复演练

- **演练隔离原则**：仅对源库 `aiops-agentmesh-prod-postgres-1`（`aiops_mesh`）执行**只读 `pg_dump -Fc`**，恢复目标为全新临时容器 `aiops-pg16-restore-drill`（`postgres:16-alpine`，无共享卷），演练后自动销毁临时容器与转储文件，零破坏现有持久化数据卷。

### 2.1 实测数据与完整性对比
| 核心业务表 | 源库行数（`aiops_mesh`） | 独立恢复库行数（`aiops_mesh_restored`） | 一致性 |
| :--- | :---: | :---: | :---: |
| `incidents` | 6 | 6 | **EXACT MATCH** |
| `remediation_approvals` | 6 | 6 | **EXACT MATCH** |
| `trace_events` | 80 | 80 | **EXACT MATCH** |
| `eval_runs` | 3 | 3 | **EXACT MATCH** |
| `eval_case_results` | 13 | 13 | **EXACT MATCH** |
| `agent_tasks` | 30 | 30 | **EXACT MATCH** |

### 2.2 恢复目标（RTO/RPO）与实测值区分
| 指标 | 生产目标（Target） | 本次演练实测值（Measured，逻辑快照） | 差距与说明 |
| :--- | :--- | :--- | :--- |
| **备份耗时** | — | **`1,033 ms`**（归档体积 `67,590 bytes`） | 当前测试数据量较小，真实生产需按 GB 级库容重测 |
| **恢复耗时（RTO）** | $\le 15\text{ min}$ | **`919 ms`**（`pg_restore` 执行时间，不含人工发现与建库） | 尚未计入生产级实例拉起与流量切换耗时 |
| **数据丢失窗口（RPO）** | $\le 5\text{ min}$（需 WAL PITR） | **取决于定时 `pg_dump` 周期**（本次为逻辑快照，未启用连续 WAL 归档） | 物理基线备份（`pg_basebackup`）+ 连续 WAL 归档 PITR 待与专业运维在目标环境联合演练 |

---

## 3. C. 本地 Kubernetes / Helm 部署验证现状（诚实标注）

| 验证项 | 当前状态 | 实测依据与说明 |
| :--- | :---: | :--- |
| Helm Chart 静态结构、无硬编码密钥、Probe/滚动更新/Migration Hook/HA 模板 | `TESTED` | `test_phase91_helm_chart.py`（3 项通过）+ GitHub Actions CI `helm lint --strict` 与全量 `helm template` 渲染通过 |
| 本地实时 K8s 集群安装（`helm install` / Pod 重启 / `helm upgrade` / `helm rollback`） | `BLOCKED` | 本地 Windows 宿主探测：`kubectl` 存在但 `current-context is not set`（Docker Desktop K8s 未开启），且 `kind`/`minikube`/`k3d`/`helm` 未安装。**不宣称已完成实时集群部署、HPA、节点级 HA 或 PDB 生产验收**。 |

### 本地预生产 K8s 验证标准操作步骤（启用 `kind` 或 Docker Desktop K8s 后即可直接执行）
```bash
# 1. 创建隔离命名空间与外部 Secret（严禁把生产密钥写进 values.yaml）
kubectl create namespace aiops-staging
kubectl -n aiops-staging create secret generic aiops-staging-secrets \
  --from-literal=DATABASE_URL="postgresql+asyncpg://aiops:<strong-pwd>@<pg-host>:5432/aiops_mesh" \
  --from-literal=REDIS_URL="redis://<redis-host>:6379/0" \
  --from-literal=ALERTMANAGER_WEBHOOK_SECRET="<strong-webhook-secret>" \
  --from-literal=RBAC_VIEWER_TOKEN="<strong-viewer-token>" \
  --from-literal=RBAC_APPROVER_TOKEN="<strong-approver-token>"

# 2. 安装 Chart（开启多副本 API/Worker 与 Alembic 迁移 Hook）
helm upgrade --install aiops charts/aiops-agentmesh \
  --namespace aiops-staging \
  --set secrets.existingSecret=aiops-staging-secrets \
  --set backendApi.replicaCount=2 \
  --set backendWorker.replicaCount=2 \
  --wait --timeout 5m

# 3. 验证滚动更新与安全回滚
kubectl -n aiops-staging rollout status deployment/aiops-aiops-agentmesh-backend-api
helm upgrade aiops charts/aiops-agentmesh -n aiops-staging --reuse-values --set config.APPROVAL_TTL_SECONDS=600 --wait
helm rollback aiops 1 -n aiops-staging --wait
```

---

## 4. D. 尚未验证的生产能力与跨专业协作清单

以下能力明确归类为**跨专业协作项**（本阶段不引入 Vault / Argo CD / CloudNativePG / Redis Cluster）：
1. **专业运维（SRE / 平台工程）**：真实多节点 K8s 集群部署、Metrics Server 驱动的真实 HPA 扩缩容、跨节点 PDB 与节点级 HA、CloudNativePG/RDS 主从 + Redis Sentinel、基于 `pg_basebackup` + 连续 WAL 归档的真实 PITR 演练、Argo CD GitOps 审批发布。
2. **网络安全（InfoSec）**：对接企业正式 OIDC 身份源（Keycloak / Entra ID / Okta）、生产级 K8s Secrets / Vault 动态密钥管理、清理云端 Trivy 后端镜像剩余可修复 CVE 并签收扫描报告。
3. **网络架构与发布治理**：生产网络隔离策略（NetworkPolicy / 内网 Ingress）、真实业务 Shadow Traffic 影子流量接入与正式发布审批。
