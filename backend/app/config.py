from functools import lru_cache
from pathlib import Path
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


_WEAK_SECRET_MARKERS = ("demo", "changeme", "placeholder", "aiops_prod_pwd", "aiops_dev_pwd", "dev-")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=str(Path(__file__).resolve().parents[2] / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    app_env: str = "development"
    database_url: str = "postgresql+asyncpg://aiops:aiops_dev_pwd@127.0.0.1:5436/aiops_mesh"
    test_database_url: str = "postgresql+asyncpg://aiops:aiops_dev_pwd@127.0.0.1:5436/aiops_mesh_test"
    redis_url: str = "redis://127.0.0.1:6386/0"
    test_redis_url: str = "redis://127.0.0.1:6386/1"
    backend_host: str = "127.0.0.1"
    backend_port: int = 8016
    llm_provider: str = "mock"
    llm_base_url: str = "https://api.deepseek.com/v1"
    llm_model: str = "deepseek-chat"
    llm_api_key: str = ""
    llm_timeout_seconds: float = 45.0
    step_delay_ms: int = 0
    task_lease_seconds: float = 30.0
    watchdog_interval_seconds: float = 5.0
    outbox_batch_size: int = 100
    outbox_poll_interval_seconds: float = 0.2
    outbox_max_retries: int = 5
    shutdown_timeout_seconds: float = 10.0
    auth_mode: str = "static"
    oidc_issuer: str = ""
    oidc_audience: str = "aiops-agentmesh"
    oidc_jwks_uri: str = ""
    oidc_client_id: str = "aiops-agentmesh-ui"
    oidc_role_claim_paths: str = "roles,groups,realm_access.roles"
    oidc_approver_roles: str = "sre_approver,SRE_APPROVER,aiops-approver"
    oidc_viewer_roles: str = "viewer,VIEWER,aiops-viewer"
    rbac_viewer_token: str = Field(
        default="viewer-demo-token",
        validation_alias=AliasChoices("RBAC_VIEWER_TOKEN", "VIEWER_API_TOKEN"),
    )
    rbac_approver_token: str = Field(
        default="sre-approver-demo-token",
        validation_alias=AliasChoices("RBAC_APPROVER_TOKEN", "SRE_APPROVER_API_TOKEN"),
    )
    alertmanager_webhook_secret: str = "dev-alertmanager-webhook-secret"
    approval_ttl_seconds: int = 900
    enable_fault_injection: bool = False
    auto_init_db: bool = False
    embedded_workers: bool = False
    tool_execution_mode: str = "mock"
    enable_live_remediation: bool = False
    live_remediation_allowed_app_name: str = "target_order_svc"
    a2a_peer_urls: str = ""
    a2a_allowed_hosts: str = "guidance-a2a-adapter"
    a2a_allowed_ports: str = "80,443,8020,8021,8080,8081,8443"
    a2a_auth_token: str = ""
    a2a_timeout_seconds: float = 5.0
    webhook_rate_limit_per_minute: int = 120
    metrics_auth_token: str = ""
    otel_enabled: bool = False
    otel_exporter_otlp_endpoint: str = "http://otel-collector:4318"
    otel_service_name: str = "aiops-api"
    tempo_base_url: str = "http://tempo:3200"
    loki_base_url: str = "http://loki:3100"
    grafana_public_url: str = "http://127.0.0.1:3000"
    observability_http_timeout_seconds: float = 3.0
    skills_dir: Path = Path(__file__).resolve().parents[1] / "skills"

    def parsed_a2a_peer_urls(self) -> list[str]:
        return [item.strip().rstrip("/") for item in self.a2a_peer_urls.split(",") if item.strip()]

    def parsed_a2a_allowed_hosts(self) -> set[str]:
        from urllib.parse import urlparse

        hosts = {h.strip().lower() for h in self.a2a_allowed_hosts.split(",") if h.strip()}
        for raw_url in self.parsed_a2a_peer_urls():
            parsed = urlparse(raw_url)
            if parsed.hostname:
                hosts.add(parsed.hostname.lower())
        return hosts

    def parsed_a2a_allowed_ports(self) -> set[int]:
        ports: set[int] = set()
        for token in self.a2a_allowed_ports.split(","):
            cleaned = token.strip()
            if cleaned.isdigit():
                ports.add(int(cleaned))
        return ports

    def validate_production_secrets(self) -> None:
        """Fail-Fast at startup if APP_ENV=production uses missing or weak/placeholder secrets."""
        mode = self.auth_mode.strip().lower()
        if mode not in {"static", "oidc"}:
            raise ValueError(f"Unsupported AUTH_MODE={self.auth_mode!r}; expected 'static' or 'oidc'.")
        if mode == "oidc":
            if not (self.oidc_issuer or "").strip() or not (self.oidc_audience or "").strip():
                raise ValueError(
                    "Fail-Fast: AUTH_MODE=oidc requires non-empty OIDC_ISSUER and OIDC_AUDIENCE (never falls back to static tokens)."
                )

        if self.app_env.strip().lower() != "production":
            return

        checks = {
            "ALERTMANAGER_WEBHOOK_SECRET": self.alertmanager_webhook_secret,
            "DATABASE_URL": self.database_url,
        }
        if mode == "static":
            checks["RBAC_VIEWER_TOKEN / VIEWER_API_TOKEN"] = self.rbac_viewer_token
            checks["RBAC_APPROVER_TOKEN / SRE_APPROVER_API_TOKEN"] = self.rbac_approver_token
        for name, value in checks.items():
            raw = (value or "").strip()
            lowered = raw.lower()
            if not raw or len(raw) < 12 or any(marker in lowered for marker in _WEAK_SECRET_MARKERS):
                raise ValueError(
                    f"Production Fail-Fast: {name} is missing, too short (<12), or contains a weak/demo placeholder."
                )
        if mode == "static" and self.rbac_viewer_token == self.rbac_approver_token:
            raise ValueError(
                "Production Fail-Fast: VIEWER and SRE_APPROVER tokens must be distinct."
            )


@lru_cache
def get_settings() -> Settings:
    return Settings()
