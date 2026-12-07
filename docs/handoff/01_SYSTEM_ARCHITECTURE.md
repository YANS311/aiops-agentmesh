# 01. 系统架构与数据流说明

- **依据源码与配置**：`docker-compose.prod.yml`、`docker-compose.observability.yml`、`frontend/nginx.conf`、`backend/app/agents/orchestrator.py`、`backend/app/agents/reliability.py`、`charts/aiops-agentmesh/values.yaml`

---

## 1. 系统组件架构图

```mermaid
flowchart LR
    subgraph ClientZone["外部/用户接入层"]
        Browser["SRE / Viewer 浏览器"]
        AM["Alertmanager (可观测叠加层)"]
    end

    subgraph EdgeZone["边缘反代层 (frontend-nginx)"]
        Nginx["Nginx :80 (宿主机 127.0.0.1:8088)\n/metrics -> 403 阻断\n/api/ -> backend-api:8016"]
    end

    subgraph ControlPlane["AIOps 控制面 (backend)"]
        API["backend-api (FastAPI :8016)\nAuth(Static/OIDC) + RBAC + Webhook"]
        Worker["backend-worker\nSKIP LOCKED 消费 + LeaseWatchdog\nPolicyGuard + Post-Check + AgentEval"]
        Relay["backend-relay\nOutboxRelay + TrajectoryConsumer"]
    end

    subgraph DataZone["状态与消息存储层"]
        PG["PostgreSQL 16 (:5432)\n业务表/任务队列/Outbox/审计/评测"]
        Redis["Redis 7 (:6379, AOF)\nStreams 事件流 + 黑板缓存"]
    end

    subgraph ExternalZone["受控外部与可观测依赖"]
        A2A["guidance-a2a-adapter (:8020)\nA2A 只读探针 (白名单限制)"]
        LLM["外部 LLM API (HTTPS :443)\n仅 LLM_PROVIDER!=mock 时启用"]
        Obs["OTel Collector (:4318)\nPrometheus(:9090)/Loki(:3100)/Tempo(:3200)"]
    end

    Browser --> Nginx --> API
    AM -->|"Bearer / Basic / HMAC"| API
    API --> PG
    API --> Redis
    Worker --> PG
    Worker --> Redis
    Worker --> A2A
    Worker --> LLM
    Relay --> PG
    Relay --> Redis
    API -.-> Obs
    Worker -.-> Obs
    Relay -.-> Obs
```

---

## 2. 部署拓扑图（本地 Docker 生产编排 vs K8s 目标态）

```mermaid
flowchart TD
    subgraph DockerProd["当前本地验证拓扑 (docker-compose.prod.yml)"]
        FE["frontend-nginx (127.0.0.1:8088 -> :80)"]
        BAPI["backend-api (:8016, 仅内网)"]
        BWK["backend-worker (无入站端口)"]
        BRL["backend-relay (无入站端口)"]
        GA2A["guidance-a2a-adapter (:8020, 仅内网)"]
        DPG["postgres:16-alpine (单实例 + pg16_prod_data 卷)"]
        DRD["redis:7-alpine (单实例 AOF + redis_data 卷)"]
        FE --> BAPI
        BAPI --> DPG
        BAPI --> DRD
        BWK --> DPG
        BWK --> DRD
        BWK --> GA2A
        BRL --> DPG
        BRL --> DRD
    end
```

---

## 3. 分布式任务调度与零丢事件时序图

```mermaid
sequenceDiagram
    participant AM as Alertmanager / User
    participant API as backend-api
    participant PG as PostgreSQL 16
    participant Relay as backend-relay
    participant Redis as Redis 7 Streams
    participant Worker as backend-worker

    AM->>API: POST /api/v1/webhooks/alertmanager
    API->>PG: BEGIN; pg_advisory_xact_lock(fingerprint)
    API->>PG: INSERT Incident + AgentTask(QUEUED) + TraceEvent + OutboxEvent(PENDING)
    API->>PG: COMMIT
    API-->>AM: 200 OK (incident_id)

    Relay->>PG: SELECT outbox_events WHERE status='PENDING' FOR UPDATE SKIP LOCKED
    Relay->>Redis: XADD incident_events_stream
    Relay->>PG: UPDATE outbox_events SET status='PUBLISHED'

    Worker->>PG: SELECT agent_tasks WHERE status='QUEUED' FOR UPDATE SKIP LOCKED
    Worker->>PG: UPDATE status='RUNNING', lease_owner=worker_id, lease_expires_at=+30s
    Note over Worker,PG: 心跳协程每 lease/3 续约；Watchdog 回收超期僵尸任务
    Worker->>PG: 提交前 Fencing 校验 (status=='RUNNING' AND lease_owner==worker_id)
    Worker->>PG: 写入证据/结果 + OutboxEvent 并 COMMIT
```

---

## 4. 人工审批与受控高危执行时序图

```mermaid
sequenceDiagram
    participant SRE as SRE_APPROVER
    participant API as backend-api
    participant PG as PostgreSQL 16
    participant Worker as backend-worker
    participant TargetPG as 目标 PG16 会话 (target_order_svc)

    Note over PG: 诊断完成 -> Incident=PENDING_APPROVAL<br/>保存 execution_plan_hash 与 expires_at
    SRE->>API: POST /api/v1/incidents/{id}/approve (Bearer JWT/Token)
    API->>PG: 校验 RBAC=SRE_APPROVER + 未过期 + execution_plan_hash 一致
    API->>PG: Approval=APPROVED, Incident=EXECUTING_REMEDIATION, EXECUTOR=QUEUED
    API-->>SRE: 200 OK

    Worker->>PG: 抢占 EXECUTOR 任务
    Worker->>PG: 二次 TOCTOU 校验: expires_at 未过期 + tool_name 一致 + plan_hash 一致
    Worker->>TargetPG: 4 重白名单预检 (app_name/非自身/非超管/阻塞或idle-in-tx)
    Worker->>TargetPG: SELECT pg_terminate_backend(pid)
    Worker->>TargetPG: 独立只读 Post-Check (pg_stat_clear_snapshot + pg_stat_activity + pg_locks)
    alt 阻塞解除且目标 PID 消失
        Worker->>PG: outcome=VERIFIED, 写 POST_CHECK_VERIFIED 审计
    else 锁仍存在 / 超时
        Worker->>PG: outcome=FAILED/UNKNOWN, max_attempts=attempt_count (禁自动重试)
    end
```

---

## 5. 数据与外部服务职责边界

| 组件 | 权威职责 | 非权威/禁止承担的职责 |
| :--- | :--- | :--- |
| **PostgreSQL 16** | 唯一真相源（Source of Truth）：故障单、任务队列、租约、审批哈希、Outbox、审计 `TraceEvent`、`AgentEval` 批次与明细 | 不直接对外网暴露端口 |
| **Redis 7 (AOF)** | 实时事件流分发（SSE）、轨迹归档缓冲（Consumer Group + `XAUTOCLAIM`）、非权威黑板缓存 | 不作为审批或业务状态唯一真相源（宕机不丢主业务） |
| **外部 LLM API** | 仅用于只读诊断推理与修复提案生成（强制 Pydantic JSON 校验） | 无任何直接数据库/网络执行权限 |
| **A2A Peer (`guidance-a2a-adapter`)** | 仅限只读跨系统诊断（受 `A2A_ALLOWED_HOSTS`/`A2A_ALLOWED_PORTS` 白名单限制） | 禁止注册/调用写类 Skill |

---

## 6. 系统信任边界与当前单点故障（SPOF）风险

### 信任边界
1. **边界 T1（公网/内网用户 $\rightarrow$ `frontend-nginx`）**：不可信输入边界；必须阻断 `/metrics`（403）并强制鉴权。
2. **边界 T2（Webhook 调用方 $\rightarrow$ `backend-api`）**：必须校验 Bearer/Basic/HMAC 与滑动窗口限流（429）。
3. **边界 T3（LLM 输出 $\rightarrow$ `PolicyGuard` / 工具执行）**：**零信任边界**；LLM 输出一律视为不可信，必须经 Schema 校验、RBAC、人工审批、`execution_plan_hash` 与 4 重白名单拦截。
4. **边界 T4（控制面 $\rightarrow$ A2A Peer）**：出站 SSRF 防护边界，严禁访问云元数据、链路本地与非白名单端口。

### 当前单点故障与依赖风险
- **PostgreSQL 16 单实例**：当前 Compose 为单容器 + 本地卷，无主从自动切换（Failover）与连续 WAL 归档。
- **Redis 7 单实例**：虽开启 AOF，但无 Sentinel/Cluster；宕机期间 SSE 实时推送中断（前端已降级 REST Polling，Outbox 积压待恢复后补发）。
- **`backend-relay` 单实例**：受 PG 咨询锁保护保证单活有序，无多活自动接管演练。
- **外部 LLM 依赖**：`LLM_PROVIDER!=mock` 时依赖公网 API 可达性与配额，超时由 `LLM_TIMEOUT_SECONDS=45` 截断并 Fail-Closed。
