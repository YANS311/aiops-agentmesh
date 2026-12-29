from contextlib import asynccontextmanager
import hmac
import logging
from pathlib import Path
import time

from fastapi import FastAPI, HTTPException, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
import redis.asyncio as aioredis

from app.a2a.client import A2AClient
from app.a2a.models import AgentCapabilities, AgentCard, AgentSkillCard
from app.agents.llm import LLMProvider, build_llm_provider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.reliability import LeaseWatchdog, OutboxRelay
from app.agents.tools import ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.api.eval_routes import eval_router
from app.api.routes import router as api_router
from app.auth.oidc import AuthProvider, OIDCAuthProvider, OIDCConfig, StaticTokenAuthProvider
from app.config import Settings, get_settings
from app.db.base import create_engine_and_sessionmaker, init_db
from app.observability.clients import LokiClient, TempoClient
from app.observability.logging import configure_json_logging
from app.observability.metrics import refresh_db_gauges, render_prometheus_metrics
from app.observability.telemetry import init_telemetry, shutdown_telemetry
from app.redis_bus.events import RedisEventBus
from app.skills.loader import SkillRegistry

configure_json_logging()
logger = logging.getLogger(__name__)


def create_app(
    *,
    settings: Settings | None = None,
    database_url: str | None = None,
    redis_url: str | None = None,
    skills_dir: Path | None = None,
    llm_provider: LLMProvider | None = None,
    start_worker: bool | None = None,
    auto_init_db: bool | None = None,
    tool_execution_mode: str | None = None,
    enable_fault_injection: bool | None = None,
    a2a_client: A2AClient | None = None,
    a2a_peer_urls: list[str] | None = None,
    auth_provider: AuthProvider | None = None,
) -> FastAPI:
    resolved_settings = settings or get_settings()
    resolved_settings.validate_production_secrets()
    resolved_db_url = database_url or resolved_settings.database_url
    resolved_redis_url = redis_url or resolved_settings.redis_url
    resolved_skills_dir = skills_dir or resolved_settings.skills_dir
    should_init_db = (
        resolved_settings.auto_init_db if auto_init_db is None else auto_init_db
    )
    run_embedded = (
        resolved_settings.embedded_workers if start_worker is None else start_worker
    )
    resolved_tool_mode = tool_execution_mode or resolved_settings.tool_execution_mode
    resolved_fault_injection = (
        resolved_settings.enable_fault_injection
        if enable_fault_injection is None
        else enable_fault_injection
    )
    resolved_a2a_peers = (
        resolved_settings.parsed_a2a_peer_urls() if a2a_peer_urls is None else a2a_peer_urls
    )
    resolved_a2a_client = a2a_client or A2AClient(
        timeout_seconds=resolved_settings.a2a_timeout_seconds,
        auth_token=resolved_settings.a2a_auth_token,
    )
    if auth_provider is not None:
        resolved_auth_provider: AuthProvider = auth_provider
    elif resolved_settings.auth_mode.strip().lower() == "oidc":
        resolved_auth_provider = OIDCAuthProvider(
            OIDCConfig(
                issuer=resolved_settings.oidc_issuer,
                audience=resolved_settings.oidc_audience,
                jwks_uri=resolved_settings.oidc_jwks_uri,
                client_id=resolved_settings.oidc_client_id,
                role_claim_paths=tuple(
                    p.strip() for p in resolved_settings.oidc_role_claim_paths.split(",") if p.strip()
                ),
                approver_roles=frozenset(
                    r.strip() for r in resolved_settings.oidc_approver_roles.split(",") if r.strip()
                ),
                viewer_roles=frozenset(
                    r.strip() for r in resolved_settings.oidc_viewer_roles.split(",") if r.strip()
                ),
            )
        )
    else:
        resolved_auth_provider = StaticTokenAuthProvider(
            viewer_token=resolved_settings.rbac_viewer_token,
            approver_token=resolved_settings.rbac_approver_token,
        )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        otel_provider = init_telemetry(
            resolved_settings.otel_service_name or "aiops-api",
            enabled=resolved_settings.otel_enabled,
            otlp_endpoint=resolved_settings.otel_exporter_otlp_endpoint,
            app=app,
        )
        engine, session_factory = create_engine_and_sessionmaker(resolved_db_url)
        if should_init_db:
            await init_db(engine)

        redis_client = aioredis.from_url(resolved_redis_url, decode_responses=True)
        redis_bus = RedisEventBus(redis_client)
        skill_registry = SkillRegistry(resolved_skills_dir)
        tempo_client = TempoClient(
            base_url=resolved_settings.tempo_base_url,
            timeout_seconds=resolved_settings.observability_http_timeout_seconds,
        )
        loki_client = LokiClient(
            base_url=resolved_settings.loki_base_url,
            timeout_seconds=resolved_settings.observability_http_timeout_seconds,
        )
        tool_registry = ToolRegistry(
            execution_mode=resolved_tool_mode,
            loki_client=loki_client,
            tempo_client=tempo_client,
            enable_live_remediation=resolved_settings.enable_live_remediation,
            live_remediation_allowed_app_name=resolved_settings.live_remediation_allowed_app_name,
        )
        resolved_llm = llm_provider or build_llm_provider(resolved_settings)

        outbox_relay = OutboxRelay(
            session_factory=session_factory,
            redis_bus=redis_bus,
            batch_size=resolved_settings.outbox_batch_size,
            poll_interval_seconds=resolved_settings.outbox_poll_interval_seconds,
            max_retries=resolved_settings.outbox_max_retries,
            skill_registry=skill_registry,
        )
        trajectory_consumer = TrajectoryStreamConsumer(
            session_factory=session_factory,
            redis_bus=redis_bus,
            consumer_name="archiver-api-1",
            outbox_relay=outbox_relay,
        )
        if run_embedded:
            await trajectory_consumer.initialize()

        orchestrator = AIOpsOrchestrator(
            session_factory=session_factory,
            redis_bus=redis_bus,
            skill_registry=skill_registry,
            tool_registry=tool_registry,
            llm_provider=resolved_llm,
            step_delay_ms=resolved_settings.step_delay_ms,
            trajectory_consumer=trajectory_consumer if run_embedded else None,
            outbox_relay=outbox_relay,
            lease_seconds=resolved_settings.task_lease_seconds,
            approval_ttl_seconds=resolved_settings.approval_ttl_seconds,
            a2a_client=resolved_a2a_client,
            a2a_peer_urls=resolved_a2a_peers,
        )
        worker = AgentWorker(
            orchestrator,
            worker_id="worker-api-1",
            trajectory_consumer=trajectory_consumer if run_embedded else None,
        )
        watchdog = LeaseWatchdog(
            orchestrator, interval_seconds=resolved_settings.watchdog_interval_seconds
        )

        app.state.settings = resolved_settings
        app.state.auth_provider = resolved_auth_provider
        app.state.enable_fault_injection = resolved_fault_injection
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.redis_client = redis_client
        app.state.redis_bus = redis_bus
        app.state.skill_registry = skill_registry
        app.state.tool_registry = tool_registry
        app.state.a2a_client = resolved_a2a_client
        app.state.a2a_peer_urls = resolved_a2a_peers
        app.state.orchestrator = orchestrator
        app.state.embedded_workers = run_embedded
        app.state.trajectory_consumer = trajectory_consumer
        app.state.outbox_relay = outbox_relay
        app.state.watchdog = watchdog
        app.state.worker = worker
        app.state.tempo_client = tempo_client
        app.state.loki_client = loki_client
        app.state.grafana_public_url = resolved_settings.grafana_public_url
        app.state.shutdown_report = None

        if run_embedded:
            outbox_relay.start()
            trajectory_consumer.start()
            watchdog.start()
            worker.start()
        else:
            logger.info(
                "API process started in decoupled mode (EMBEDDED_WORKERS=false, TOOL_EXECUTION_MODE=%s)",
                resolved_tool_mode,
            )

        try:
            yield
        finally:
            timeout = resolved_settings.shutdown_timeout_seconds
            started = time.monotonic()
            if run_embedded:
                worker_drained = await worker.stop(timeout=timeout)
                await watchdog.stop()
                outbox_remaining = await outbox_relay.flush(timeout=timeout)
                await trajectory_consumer.stop(timeout=timeout)
                outbox_remaining = await outbox_relay.flush(timeout=min(timeout, 2.0))
                await outbox_relay.stop()
            else:
                worker_drained = True
                outbox_remaining = 0

            app.state.shutdown_report = {
                "embedded_workers": run_embedded,
                "worker_drained": worker_drained,
                "outbox_pending_remaining": outbox_remaining,
                "duration_seconds": round(time.monotonic() - started, 3),
            }
            logger.info("Graceful shutdown completed: %s", app.state.shutdown_report)

            await redis_client.aclose()
            await engine.dispose()
            shutdown_telemetry(otel_provider)

    app = FastAPI(
        title="AgentMesh AIOps Control Plane",
        version="0.3.2",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://127.0.0.1:5176",
            "http://localhost:5176",
            "http://127.0.0.1:8088",
            "http://localhost:8088",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(api_router)
    app.include_router(eval_router)

    @app.get("/.well-known/agent.json", response_model=AgentCard, include_in_schema=True)
    async def well_known_agent_card(request: Request) -> AgentCard:
        base_url = str(request.base_url).rstrip("/")
        return AgentCard(
            name="aiops-agentmesh-control-plane",
            description=(
                "Enterprise AIOps Multi-Agent Troubleshooting Control Plane with PG16 SKIP LOCKED "
                "dispatch, Redis Streams, Consensus Arbiter, Exact Shapley Attribution, and Fail-Closed Gate."
            ),
            url=base_url,
            version="1.0.0",
            capabilities=AgentCapabilities(
                streaming=True,
                pushNotifications=False,
                stateTransitionHistory=True,
                readOnlyDiagnosticsOnly=False,
            ),
            skills=[
                AgentSkillCard(
                    id="aiops_multi_agent_triage",
                    name="Multi-Agent Triage & Consensus Arbitration",
                    description="Parallel DB/Cache/Log diagnosis, weighted consensus arbitration, and exact 2^3 Shapley attribution.",
                    permission="READ_ONLY",
                    tags=["aiops", "triage", "consensus", "shapley"],
                ),
                AgentSkillCard(
                    id="fail_closed_remediation_gate",
                    name="Human-Gated High-Risk Remediation",
                    description="Enforces RBAC SRE_APPROVER sign-off before executing any HIGH_RISK_WRITE remediation.",
                    permission="HIGH_RISK_GATED",
                    tags=["rbac", "fail-closed", "remediation"],
                ),
            ],
        )

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics(request: Request) -> Response:
        metrics_token = (request.app.state.settings.metrics_auth_token or "").strip()
        if metrics_token:
            auth_header = request.headers.get("authorization", "").strip()
            if not auth_header.lower().startswith("bearer "):
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail={"code": "METRICS_AUTH_REQUIRED", "message": "Bearer token required for /metrics."},
                    headers={"WWW-Authenticate": "Bearer"},
                )
            provided = auth_header[7:].strip()
            if not provided or not hmac.compare_digest(provided, metrics_token):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail={"code": "METRICS_AUTH_INVALID", "message": "Invalid /metrics Bearer token."},
                )
        await refresh_db_gauges(request.app.state.session_factory)
        body, media_type = render_prometheus_metrics()
        return Response(content=body, media_type=media_type)

    return app


app = create_app()
