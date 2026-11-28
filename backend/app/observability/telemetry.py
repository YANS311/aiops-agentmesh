"""OpenTelemetry tracing initialization and W3C TraceContext propagation helpers."""

from __future__ import annotations

import logging
from typing import Any

from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter

logger = logging.getLogger(__name__)

_active_provider: TracerProvider | None = None
_libraries_instrumented: bool = False


def get_tracer(name: str = "aiops-agentmesh") -> trace.Tracer:
    """Return an OpenTelemetry tracer (no-op tracer when OTEL_ENABLED=false)."""
    return trace.get_tracer(name)


def init_telemetry(
    service_name: str,
    *,
    enabled: bool = False,
    otlp_endpoint: str = "http://otel-collector:4318",
    app: Any | None = None,
    exporter: SpanExporter | None = None,
) -> TracerProvider | None:
    """Initialize OTel TracerProvider & auto-instrumentation when enabled.

    When `enabled=False`, does zero network setup and leaves the global no-op tracer active.
    """
    global _active_provider, _libraries_instrumented

    if not enabled:
        logger.debug("OpenTelemetry disabled (OTEL_ENABLED=false); skipping exporter setup.")
        return None

    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)

    if exporter is not None:
        span_exporter = exporter
    else:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        endpoint = otlp_endpoint.rstrip("/")
        if not endpoint.endswith("/v1/traces"):
            endpoint = f"{endpoint}/v1/traces"
        span_exporter = OTLPSpanExporter(endpoint=endpoint)

    provider.add_span_processor(BatchSpanProcessor(span_exporter))
    trace.set_tracer_provider(provider)
    _active_provider = provider

    if app is not None:
        try:
            from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

            FastAPIInstrumentor.instrument_app(app, tracer_provider=provider)
        except Exception:
            logger.warning("FastAPI OTel instrumentation skipped", exc_info=True)

    if not _libraries_instrumented:
        for label, fn in _auto_instrumentors():
            try:
                fn(provider)
            except Exception:
                logger.warning("OTel auto-instrumentation skipped for %s", label, exc_info=True)
        _libraries_instrumented = True

    logger.info("OpenTelemetry initialized for service=%s endpoint=%s", service_name, otlp_endpoint)
    return provider


def _auto_instrumentors():
    from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
    from opentelemetry.instrumentation.redis import RedisInstrumentor

    return [
        ("httpx", lambda p: HTTPXClientInstrumentor().instrument(tracer_provider=p)),
        ("asyncpg", lambda p: AsyncPGInstrumentor().instrument(tracer_provider=p)),
        ("redis", lambda p: RedisInstrumentor().instrument(tracer_provider=p)),
    ]


def shutdown_telemetry(provider: TracerProvider | None = None) -> None:
    """Flush pending spans and shut down the active TracerProvider gracefully."""
    global _active_provider
    target = provider or _active_provider
    if target is not None:
        try:
            target.force_flush(timeout_millis=5000)
            target.shutdown()
        except Exception:
            logger.warning("Error during OpenTelemetry shutdown", exc_info=True)
        if target is _active_provider:
            _active_provider = None


def inject_trace_context(carrier: dict[str, Any] | None = None) -> dict[str, Any]:
    """Inject current W3C TraceContext (`traceparent`, `tracestate`) into a JSONB/header dict."""
    target: dict[str, Any] = dict(carrier) if carrier is not None else {}
    string_carrier: dict[str, str] = {}
    propagate.inject(string_carrier)
    for k, v in string_carrier.items():
        target[k] = v
    return target


def extract_trace_context(carrier: dict[str, Any] | None) -> Context:
    """Extract W3C TraceContext from a JSONB/header dict (returns current/empty context if absent)."""
    if not carrier:
        return otel_context.Context()
    string_carrier: dict[str, str] = {}
    for key in ("traceparent", "tracestate"):
        val = carrier.get(key)
        if isinstance(val, str) and val.strip():
            string_carrier[key] = val.strip()
    if not string_carrier:
        return otel_context.Context()
    return propagate.extract(string_carrier)
