# 03. 网络架构对接手册（Network Handoff）

- **面向角色**：网络架构 / 基础设施网络 / 防火墙策略评审同学
- **核查依据（100% 来自实际配置文件，无默认值猜测）**：
  - `docker-compose.prod.yml`
  - `docker-compose.observability.yml`
  - `frontend/nginx.conf`
  - `observability/prometheus/prometheus.yml`
  - `observability/otel-collector-config.yaml`
  - `observability/alertmanager/alertmanager.yml`
  - `charts/aiops-agentmesh/values.yaml`

---

## 1. 实际服务网络拓扑与内外网边界

```mermaid
flowchart LR
    subgraph PublicOrIntranet["外部 / 运维办公网"]
        User["浏览器 / 客户端"]
        PublicLLM["外部 LLM API\n(api.deepseek.com:443)"]
    end

    subgraph EdgeDMZ["边缘接入层"]
        Nginx["frontend-nginx\n宿主机 127.0.0.1:8088 -> 容器 :80"]
    end

    subgraph AppNet["应用内网 (Docker Bridge / K8s ClusterIP)"]
        API["backend-api :8016"]
        Worker["backend-worker (仅出站)"]
        Relay["backend-relay (仅出站)"]
        A2A["guidance-a2a-adapter :8020"]
    end

    subgraph DataNet["数据存储内网 (禁止公网暴露)"]
        PG["postgres :5432"]
        Redis["redis :6379"]
    end

    subgraph ObsNet["可观测叠加内网 (docker-compose.observability.yml)"]
        OTel["otel-collector :4317/:4318/:8889"]
        Prom["prometheus :9090"]
        AM["alertmanager :9093"]
        Loki["loki :3100"]
        Tempo["tempo :3200/:4317"]
        Grafana["grafana :3000"]
    end

    User -->|"HTTP/1.1 + SSE"| Nginx
    Nginx -->|"/api/* -> :8016\n/metrics -> 403"| API
    AM -->|"HTTP POST Webhook"| API
    API --> PG
    API --> Redis
    API --> A2A
    API --> Loki
    API --> Tempo
    Worker --> PG
    Worker --> Redis
    Worker --> A2A
    Worker -->|"HTTPS :443 (仅非 mock)"| PublicLLM
    Relay --> PG
    Relay --> Redis
    API -.->|"OTLP HTTP :4318"| OTel
    Worker -.->|"OTLP HTTP :4318"| OTel
    Relay -.->|"OTLP HTTP :4318"| OTel
    OTel --> Tempo
    OTel --> Loki
    Prom -->|"Scrape :8016/metrics"| API
    Prom -->|"Scrape :8889/metrics"| OTel
    Prom --> AM
    Grafana --> Prom
    Grafana --> Loki
    Grafana --> Tempo
```

---

## 2. 实际服务通信矩阵（经配置文件逐项核实）

| 源服务 | 目标服务 | 协议 | 目标端口 | 方向 | 业务用途 | 来源配置文件 |
| :--- | :--- | :--- | :---: | :---: | :--- | :--- |
| 浏览器/客户端 | `frontend-nginx` | HTTP/1.1 (含 SSE) | 宿主机 `127.0.0.1:8088` $\rightarrow$ 容器 `80` | 入站 | SPA 页面、REST API、SSE 实时事件流 | `docker-compose.prod.yml` L108-109, `nginx.conf` |
| `frontend-nginx` | `backend-api` | HTTP/1.1 (含 SSE) | `8016` | 内网东西向 | `/api/` 与 `/api/v1/incidents/*/events` 反代（`/metrics` 已在 Nginx 返回 `403`） | `frontend/nginx.conf` L9-34 |
| `backend-api` / `worker` / `relay` | `postgres` | TCP (PostgreSQL) | `5432` | 内网东西向 | 事务存储、`SKIP LOCKED` 队列、Outbox、分页查询 | `docker-compose.prod.yml` L5 |
| `backend-api` / `worker` / `relay` | `redis` | TCP (RESP) | `6379` | 内网东西向 | Redis Streams 事件流与黑板缓存 | `docker-compose.prod.yml` L6 |
| `backend-api` / `worker` | `guidance-a2a-adapter` | HTTP/1.1 | `8020` | 内网东西向 | A2A Agent Card 发现、只读诊断委托与连通性探测 | `docker-compose.prod.yml` L22, L126 |
| `guidance-a2a-adapter` | 上游 Neo4j / RAG（可选） | Bolt/HTTP | 按配置（默认空） | 内网东西向 | 仅 `ADAPTER_MODE=live` 且配置 `GUIDANCE_NEO4J_URI`/`GUIDANCE_RAG_*` 时启用 | `docker-compose.prod.yml` L119-124 |
| `backend-api` / `worker` | 外部 LLM API（可选） | HTTPS | `443` | 出站（公网/内网网关） | `LLM_PROVIDER!=mock` 时调用 `https://api.deepseek.com/v1` | `docker-compose.prod.yml` L7-9 |
| `backend-api` / `worker` / `relay` | `otel-collector` | HTTP (OTLP) | `4318` | 内网东西向 | 仅 `OTEL_ENABLED=true` 时导出 Traces/Logs | `docker-compose.observability.yml` L4-30 |
| `otel-collector` | `tempo` | gRPC (OTLP) | `4317` | 内网东西向 | Trace 写入（当前配置 `tls.insecure: true`） | `observability/otel-collector-config.yaml` L19-22 |
| `otel-collector` | `loki` | HTTP (OTLP) | `3100` | 内网东西向 | `/otlp` 日志写入 | `observability/otel-collector-config.yaml` L23-24 |
| `prometheus` | `backend-api` | HTTP | `8016` | 内网东西向 | 定时抓取 `/metrics`（15s 间隔） | `observability/prometheus/prometheus.yml` L15-19 |
| `prometheus` | `otel-collector` | HTTP | `8889` | 内网东西向 | 定时抓取 Collector 指标 | `observability/prometheus/prometheus.yml` L21-25 |
| `prometheus` | `alertmanager` | HTTP | `9093` | 内网东西向 | 推送触发的告警 | `observability/prometheus/prometheus.yml` L6-9 |
| `alertmanager` | `backend-api` | HTTP POST | `8016` | 内网东西向 | `/api/v1/webhooks/alertmanager`（Bearer 认证） | `observability/alertmanager/alertmanager.yml` L14-19 |
| `backend-api` | `loki` / `tempo` | HTTP | `3100` / `3200` | 内网东西向 | 控制台可观测面板按 `trace_id` 聚合查询 | `docker-compose.observability.yml` L7-8 |

---

## 3. 对外暴露端口 vs 内部端口核查

- **生产核心编排（`docker-compose.prod.yml`）**：
  - 宿主机绑定端口：**仅 `127.0.0.1:8088 -> frontend-nginx:80`**（仅本机回环监听，未绑定 `0.0.0.0`）。
  - 纯内部端口（未映射宿主机）：`backend-api:8016`、`postgres:5432`、`redis:6379`、`guidance-a2a-adapter:8020`；`backend-worker` 与 `backend-relay` 无任何入站监听端口。
- **可观测叠加层（`docker-compose.observability.yml`，仅本地联调按需启动）**：
  - 全部绑定 `127.0.0.1`：`3000`（Grafana）、`3100`（Loki）、`3200`（Tempo）、`4317/4318/8889`（OTel Collector）、`9090`（Prometheus）、`9093`（Alertmanager）。
  - **注意**：叠加层中 Grafana 当前配置 `GF_AUTH_ANONYMOUS_ENABLED=true`、`GF_AUTH_ANONYMOUS_ORG_ROLE=Admin`，**严禁直接用于生产或暴露公网**。

---

## 4. TLS、DNS、代理与 SSE 长连接要求

1. **TLS 终止**：当前容器内部均为明文 HTTP（本地验证）；生产环境必须在 Ingress / LB 层终止 **HTTPS (TLS 1.2+)**，并评审内网数据库/Redis/OTLP 是否启用 TLS。
2. **SSE 长连接代理要求**（已验证于 `frontend/nginx.conf` L9-20）：
   - 路由 `^/api/v1/incidents/[^/]+/events$` 必须满足：`proxy_http_version 1.1`、`Connection ""`、`proxy_buffering off`、`proxy_cache off`、`chunked_transfer_encoding off`、`proxy_read_timeout 3600s`。
   - **弱网/代理断连降级**：若上游企业 WAF/CDN/Tunnel 强制截断长连接，前端已实现 SSE 断连自动降级为 REST Polling。
3. **A2A 出站访问边界**：
   - 应用层已强制校验 `A2A_ALLOWED_HOSTS`（默认 `guidance-a2a-adapter`）与 `A2A_ALLOWED_PORTS`（默认 `80,443,8020,8021,8080,8081,8443`），并禁用 HTTP 重定向。
   - **需网络侧配合**：在 K8s `NetworkPolicy` 或宿主机防火墙层实施同口径 Egress 白名单，防止应用层 DNS Rebinding 绕过。
4. **外部 LLM API 出口要求**：
   - 仅 `backend-api` 与 `backend-worker` 在 `LLM_PROVIDER!=mock` 时需要出站访问 LLM 域名（HTTPS `:443`）；建议生产通过企业统一出站代理或内网模型网关收敛出口，避免直接开放泛公网出站。

---

## 5. 待网络架构评审事项

1. K8s Ingress 域名、TLS 证书管理（cert-manager）及公网/内网访问隔离策略（建议控制面仅限办公 VPN/内网访问）。
2. K8s `NetworkPolicy` 默认拒绝（Default-Deny）规则设计与 A2A / LLM 出站 Egress 白名单落地。
3. 企业反向代理/WAF 对 SSE 长连接的超时与缓冲配置确认。
4. 生产环境移除 Grafana 匿名 Admin 并限制可观测组件仅内网访问。
