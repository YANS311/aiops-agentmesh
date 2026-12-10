# Kubernetes & Helm Deployment Guide

This guide covers production deployment, Ingress Controller selection, zero-downtime rolling upgrades, and schema-aware rollbacks for **AgentMesh AIOps Control Plane** using the Helm Chart at [`charts/aiops-agentmesh/`](../charts/aiops-agentmesh).

## 1. Prerequisites & Architectural Boundaries
- Kubernetes `>= 1.27` and Helm `>= 3.14`
- **External / Pre-Provisioned Stateful Dependencies**: This Chart intentionally deploys stateless control-plane workloads (`backend-api`, `backend-worker`, `backend-relay`, `frontend`) and expects a managed or pre-provisioned **PostgreSQL 16** and **Redis 7** (with AOF persistence enabled). Chart renders/installs fail closed if neither `secrets.existingSecret` nor `secrets.databaseUrl` + `secrets.redisUrl` is supplied.
- **Ingress Controller Lifecycle Notice**:
  - Kubernetes community `ingress-nginx` retired on **2026-03-24** and is **no longer recommended for new production deployments** (note: this retirement applies to the Kubernetes community `ingress-nginx` controller, NOT the Nginx web server used inside the `frontend` container).
  - By default, `ingress.controllerType` is set to **`traefik`** (`ingress.className: traefik`), an actively maintained CNCF/cloud-native Ingress Controller with native HTTP/1.1 & SSE unbuffered streaming.
  - Clusters still migrating away from community `ingress-nginx` must explicitly opt in via `--set ingress.controllerType=ingress-nginx-legacy --set ingress.className=nginx`. For Kubernetes Gateway API or enterprise gateways, set `ingress.controllerType=custom` or attach `HTTPRoute` directly to the internal `ClusterIP` Services.
- **Prometheus `/metrics` Isolation**: External Ingress strictly forbids `/metrics` exposure and `backendApi.service.type` is locked to `ClusterIP`. Prometheus scrapes `backend-api:8016/metrics` strictly over the cluster-internal network.

## 2. Provision Production Secret (`existingSecret` Recommended)
Create a Kubernetes `Secret` in the target namespace before running `helm install` so credentials never appear in `values.yaml` or shell history:

```bash
kubectl create namespace aiops-prod

kubectl -n aiops-prod create secret generic aiops-prod-secrets \
  --from-literal=DATABASE_URL="postgresql+asyncpg://aiops:<STRONG_PG_PASS>@pg16.internal:5432/aiops_mesh" \
  --from-literal=REDIS_URL="redis://redis7.internal:6379/0" \
  --from-literal=RBAC_VIEWER_TOKEN="<STRONG_VIEWER_TOKEN>" \
  --from-literal=RBAC_APPROVER_TOKEN="<STRONG_APPROVER_TOKEN>" \
  --from-literal=ALERTMANAGER_WEBHOOK_SECRET="<STRONG_WEBHOOK_SECRET>" \
  --from-literal=LLM_API_KEY="<OPTIONAL_LLM_API_KEY>" \
  --from-literal=A2A_AUTH_TOKEN="<OPTIONAL_A2A_TOKEN>"
```

## 3. Initial Install (`helm install`)
The chart runs a `pre-install,pre-upgrade` Helm Hook Job (`alembic upgrade head`, serialized via PostgreSQL session advisory lock `pg_advisory_lock`) before starting application pods, while `RUN_DB_MIGRATIONS_ON_STARTUP="false"` prevents multi-replica API pods from racing schema migrations at container boot:

```bash
helm install aiops charts/aiops-agentmesh \
  --namespace aiops-prod \
  --set secrets.existingSecret=aiops-prod-secrets \
  --set backendApi.hpa.enabled=true \
  --set backendWorker.hpa.enabled=true \
  --set backendApi.pdb.enabled=true \
  --set backendWorker.pdb.enabled=true \
  --set ingress.enabled=true \
  --set ingress.controllerType=traefik \
  --set ingress.className=traefik \
  --set ingress.hosts[0].host=aiops.corp.internal \
  --atomic \
  --timeout 5m
```

Verify rollout status across all 4 decoupled Deployments:

```bash
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-api
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-worker
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-relay
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-frontend
kubectl -n aiops-prod get pods,svc,hpa,pdb,ingress
```

## 4. Zero-Downtime Rolling Upgrade (`helm upgrade --atomic`)
`backend-api` and `frontend` enforce `maxUnavailable: 0, maxSurge: 1` with split HTTP `/api/v1/health/ready` and `/api/v1/health/live` probes, while `backend-worker` and `backend-relay` enforce `terminationGracePeriodSeconds: 30` so in-flight agent tasks drain gracefully on `SIGTERM`.

```bash
helm upgrade aiops charts/aiops-agentmesh \
  --namespace aiops-prod \
  --reuse-values \
  --set image.backend.tag=1.2.1 \
  --set image.frontend.tag=1.2.1 \
  --atomic \
  --timeout 5m
```

Monitor rolling update progress:

```bash
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-api --timeout=180s
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-worker --timeout=180s
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-relay --timeout=180s
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-frontend --timeout=180s
```

## 5. Application Rollback & Database Schema Compatibility (`helm rollback`)
> **IMPORTANT — Schema Rollback Boundary**: `helm rollback` rolls back Kubernetes workload manifests and container image versions, **NOT PostgreSQL schema migrations** (it does NOT automatically run `alembic downgrade`). All Alembic migrations must follow the **Expand / Contract** forward-compatible pattern; if a breaking schema rollback is ever required, execute controlled database PITR or manual `alembic downgrade` per DBA runbook before rolling back workloads.

```bash
helm -n aiops-prod history aiops

# Roll back application workloads to revision 1 (or the previous stable revision)
helm -n aiops-prod rollback aiops 1 --wait --timeout 5m

# Re-verify all Deployments converged cleanly
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-api
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-worker
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-relay
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-frontend
```

## 6. Local Chart Lint & Template Verification
```bash
helm lint charts/aiops-agentmesh --strict --set secrets.existingSecret=aiops-prod-secrets
helm template aiops charts/aiops-agentmesh --set secrets.existingSecret=aiops-prod-secrets
helm template aiops charts/aiops-agentmesh \
  --set secrets.existingSecret=aiops-prod-secrets \
  --set backendApi.hpa.enabled=true \
  --set backendWorker.hpa.enabled=true \
  --set backendApi.pdb.enabled=true \
  --set backendWorker.pdb.enabled=true \
  --set ingress.enabled=true \
  --set ingress.controllerType=traefik
```
