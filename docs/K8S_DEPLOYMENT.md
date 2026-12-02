# Kubernetes & Helm Deployment Guide

This guide covers production deployment, zero-downtime rolling upgrades, and one-command rollbacks for **AgentMesh AIOps Control Plane** using the Helm Chart at [`charts/aiops-agentmesh/`](../charts/aiops-agentmesh).

## 1. Prerequisites
- Kubernetes `>= 1.27` and Helm `>= 3.14`
- Managed or in-cluster **PostgreSQL 16** and **Redis 7** (with AOF persistence enabled)
- Recommended: ExternalSecrets Operator / SealedSecrets (or a pre-created Kubernetes `Secret`) so credentials never live in `values.yaml` or shell history

## 2. Provision Production Secret (`existingSecret` Recommended)
Create a Kubernetes `Secret` in the target namespace before running `helm install`:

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
The chart automatically runs a `pre-install,pre-upgrade` Helm Hook Job (`alembic upgrade head`) before starting or rolling application pods:

```bash
helm install aiops charts/aiops-agentmesh \
  --namespace aiops-prod \
  --set secrets.existingSecret=aiops-prod-secrets \
  --set backendApi.hpa.enabled=true \
  --set backendWorker.hpa.enabled=true \
  --set backendApi.pdb.enabled=true \
  --set backendWorker.pdb.enabled=true \
  --set ingress.enabled=true \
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
`backend-api` and `frontend` enforce `maxUnavailable: 0, maxSurge: 1` with HTTP readiness/liveness probes, while `backend-worker` and `backend-relay` enforce `terminationGracePeriodSeconds: 30` so in-flight agent tasks drain gracefully on `SIGTERM`.

Use `--atomic` so any failed Alembic migration Hook or unhealthy pod automatically rolls back to the previous healthy revision:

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

## 5. Fast Version Rollback (`helm rollback`)
Inspect release history and roll back to a known-good revision:

```bash
helm -n aiops-prod history aiops

# Roll back to revision 1 (or the previous stable revision)
helm -n aiops-prod rollback aiops 1 --wait --timeout 5m

# Re-verify all Deployments converged cleanly
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-api
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-worker
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-backend-relay
kubectl -n aiops-prod rollout status deployment/aiops-aiops-agentmesh-frontend
```

## 6. Local Chart Lint & Template Verification
```bash
helm lint charts/aiops-agentmesh --strict
helm template aiops charts/aiops-agentmesh --strict
helm template aiops charts/aiops-agentmesh --strict \
  --set secrets.existingSecret=aiops-prod-secrets \
  --set backendApi.hpa.enabled=true \
  --set backendWorker.hpa.enabled=true \
  --set backendApi.pdb.enabled=true \
  --set backendWorker.pdb.enabled=true \
  --set ingress.enabled=true
```
