"""Phase 9.1: Kubernetes + Helm Chart structure, security, hook, and rolling-update compliance tests."""

from __future__ import annotations

from pathlib import Path
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CHART_DIR = REPO_ROOT / "charts" / "aiops-agentmesh"
TEMPLATES_DIR = CHART_DIR / "templates"


def test_helm_chart_structure_metadata_and_zero_hardcoded_secrets() -> None:
    """Chart.yaml and values.yaml are valid YAML, point to GHCR images, and contain zero hardcoded secrets."""
    required_files = [
        CHART_DIR / "Chart.yaml",
        CHART_DIR / "values.yaml",
        TEMPLATES_DIR / "_helpers.tpl",
        TEMPLATES_DIR / "configmap.yaml",
        TEMPLATES_DIR / "secret.yaml",
        TEMPLATES_DIR / "migration-job.yaml",
        TEMPLATES_DIR / "deployment-backend-api.yaml",
        TEMPLATES_DIR / "deployment-backend-worker.yaml",
        TEMPLATES_DIR / "deployment-backend-relay.yaml",
        TEMPLATES_DIR / "deployment-frontend.yaml",
        TEMPLATES_DIR / "service-backend-api.yaml",
        TEMPLATES_DIR / "service-frontend.yaml",
        TEMPLATES_DIR / "ingress.yaml",
        TEMPLATES_DIR / "hpa.yaml",
        TEMPLATES_DIR / "pdb.yaml",
    ]
    for path in required_files:
        assert path.is_file(), f"Missing required Helm chart file: {path}"

    chart = yaml.safe_load((CHART_DIR / "Chart.yaml").read_text(encoding="utf-8"))
    assert chart["apiVersion"] == "v2"
    assert chart["name"] == "aiops-agentmesh"
    assert str(chart["appVersion"]) == "1.2.0"

    values = yaml.safe_load((CHART_DIR / "values.yaml").read_text(encoding="utf-8"))
    assert values["image"]["backend"]["repository"] == "ghcr.io/yans311/aiops-agentmesh-backend"
    assert values["image"]["frontend"]["repository"] == "ghcr.io/yans311/aiops-agentmesh-frontend"

    # Non-root security context enforced by default
    assert values["podSecurityContext"]["runAsNonRoot"] is True
    assert values["securityContext"]["runAsNonRoot"] is True
    assert values["securityContext"]["allowPrivilegeEscalation"] is False
    assert "ALL" in values["securityContext"]["capabilities"]["drop"]

    # Zero hardcoded credentials in values.yaml; existingSecret supported
    secrets = values["secrets"]
    assert "existingSecret" in secrets
    for key, val in secrets.items():
        assert val == "", f"Secret field {key!r} must remain empty placeholder in values.yaml"

    # Ingress, HPA, PDB disabled by default and configurable
    assert values["ingress"]["enabled"] is False
    assert values["backendApi"]["hpa"]["enabled"] is False
    assert values["backendWorker"]["hpa"]["enabled"] is False
    assert values["backendApi"]["pdb"]["enabled"] is False
    assert values["backendWorker"]["pdb"]["enabled"] is False
    assert values["backendApi"]["pdb"]["minAvailable"] == 1
    assert values["backendWorker"]["pdb"]["minAvailable"] == 1


def test_helm_deployments_rolling_update_graceful_shutdown_and_probes() -> None:
    """All 4 decoupled Deployments enforce resources, 30s graceful termination, securityContext, and probes."""
    values = yaml.safe_load((CHART_DIR / "values.yaml").read_text(encoding="utf-8"))

    for key in ("backendApi", "backendWorker", "backendRelay", "frontend"):
        cfg = values[key]
        assert cfg["terminationGracePeriodSeconds"] == 30
        assert "cpu" in cfg["resources"]["requests"] and "memory" in cfg["resources"]["requests"]
        assert "cpu" in cfg["resources"]["limits"] and "memory" in cfg["resources"]["limits"]

    # Zero-downtime rolling update for stateless traffic-serving workloads
    for key in ("backendApi", "frontend"):
        strategy = values[key]["strategy"]
        assert strategy["type"] == "RollingUpdate"
        assert strategy["rollingUpdate"]["maxUnavailable"] == 0
        assert strategy["rollingUpdate"]["maxSurge"] == 1

    api_tpl = (TEMPLATES_DIR / "deployment-backend-api.yaml").read_text(encoding="utf-8")
    assert "readinessProbe:" in api_tpl and "livenessProbe:" in api_tpl
    assert "httpGet:" in api_tpl
    assert "terminationGracePeriodSeconds:" in api_tpl
    assert "securityContext:" in api_tpl

    fe_tpl = (TEMPLATES_DIR / "deployment-frontend.yaml").read_text(encoding="utf-8")
    assert "readinessProbe:" in fe_tpl and "livenessProbe:" in fe_tpl
    assert "httpGet:" in fe_tpl
    assert "securityContext:" in fe_tpl

    worker_tpl = (TEMPLATES_DIR / "deployment-backend-worker.yaml").read_text(encoding="utf-8")
    assert '"python", "-m", "app.entrypoints.worker", "--healthcheck"' in worker_tpl
    assert "terminationGracePeriodSeconds:" in worker_tpl

    relay_tpl = (TEMPLATES_DIR / "deployment-backend-relay.yaml").read_text(encoding="utf-8")
    assert '"python", "-m", "app.entrypoints.relay", "--healthcheck"' in relay_tpl
    assert "terminationGracePeriodSeconds:" in relay_tpl


def test_helm_migration_hook_ha_templates_ci_and_docs_compliance() -> None:
    """Alembic pre-install/pre-upgrade Hook, HPA/PDB/Secret templates, CI lint step, and docs are in place."""
    mig_tpl = (TEMPLATES_DIR / "migration-job.yaml").read_text(encoding="utf-8")
    assert '"helm.sh/hook": pre-install,pre-upgrade' in mig_tpl
    assert '"helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded' in mig_tpl
    assert '"alembic", "upgrade", "head"' in mig_tpl

    secret_tpl = (TEMPLATES_DIR / "secret.yaml").read_text(encoding="utf-8")
    assert "{{- if not .Values.secrets.existingSecret }}" in secret_tpl

    hpa_tpl = (TEMPLATES_DIR / "hpa.yaml").read_text(encoding="utf-8")
    assert "apiVersion: autoscaling/v2" in hpa_tpl
    assert "backend-api" in hpa_tpl and "backend-worker" in hpa_tpl

    pdb_tpl = (TEMPLATES_DIR / "pdb.yaml").read_text(encoding="utf-8")
    assert "apiVersion: policy/v1" in pdb_tpl
    assert "minAvailable:" in pdb_tpl

    ci_yml = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "helm lint charts/aiops-agentmesh" in ci_yml
    assert "helm template aiops charts/aiops-agentmesh --strict" in ci_yml

    k8s_doc = (REPO_ROOT / "docs" / "K8S_DEPLOYMENT.md").read_text(encoding="utf-8")
    for token in ("helm install", "helm upgrade", "--atomic", "helm rollback", "kubectl", "rollout status"):
        assert token in k8s_doc

    prr_doc = (REPO_ROOT / "docs" / "PRR_CHECKLIST.md").read_text(encoding="utf-8")
    assert "10 / 10 PASS" in prr_doc
