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
_active_logger_provider: Any | None = None
_active_log_handler: logging.Handler | None = None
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
    global _active_provider, _active_logger_provider, _active_log_handler, _libraries_instrumented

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
        span_exporter = OTLPSpanExporter(endpoint=endpoint, timeout=2)

    provider.add_span_processor(BatchSpanProcessor(span_exporter))
    trace.set_tracer_provider(provider)
    _active_provider = provider

    if exporter is None:
        try:
            from opentelemetry._logs import set_logger_provider
            from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
            from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
            from opentelemetry.sdk._logs.export import BatchLogRecordProcessor

            from app.observability.logging import JsonLogFormatter

            base = otlp_endpoint.rstrip("/")
            if base.endswith("/v1/traces"):
                base = base[: -len("/v1/traces")]
            log_endpoint = f"{base}/v1/logs"

            log_provider = LoggerProvider(resource=resource)
            log_provider.add_log_record_processor(
                BatchLogRecordProcessor(OTLPLogExporter(endpoint=log_endpoint))
            )
            set_logger_provider(log_provider)

            json_fmt = JsonLogFormatter()

            class _JsonOTelLoggingHandler(LoggingHandler):
                def _translate(self, record: logging.LogRecord):  # type: ignore[override]
                    otel_rec = super()._translate(record)
                    otel_rec.body = json_fmt.format(record)
                    return otel_rec

            otel_handler = _JsonOTelLoggingHandler(level=logging.INFO, logger_provider=log_provider)
            logging.getLogger().addHandler(otel_handler)
            _active_logger_provider = log_provider
            _active_log_handler = otel_handler
        except Exception:
            logger.warning("OTel OTLP log exporter setup skipped", exc_info=True)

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
    """Flush pending spans and logs and shut down active OTel providers gracefully."""
    global _active_provider, _active_logger_provider, _active_log_handler
    target = provider or _active_provider
    if target is not None:
        try:
            target.force_flush(timeout_millis=5000)
            target.shutdown()
        except Exception:
            logger.warning("Error during OpenTelemetry shutdown", exc_info=True)
        if target is _active_provider:
            _active_provider = None
    if _active_log_handler is not None:
        try:
            logging.getLogger().removeHandler(_active_log_handler)
        except Exception:
            pass
        _active_log_handler = None
    if _active_logger_provider is not None:
        try:
            _active_logger_provider.force_flush(timeout_millis=5000)
            _active_logger_provider.shutdown()
        except Exception:
            logger.warning("Error during OpenTelemetry logger shutdown", exc_info=True)
        _active_logger_provider = None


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


_SENSITIVE_ATTR_SUBSTRINGS = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "credential",
    "private_key",
)


def sanitize_span_attributes(attrs: dict[str, Any] | None) -> dict[str, Any]:
    """Ensure credentials and unredacted secrets are never attached to OpenTelemetry spans."""
    if not attrs:
        return {}
    from app.observability.logging import redact_sensitive_text

    sanitized: dict[str, Any] = {}
    for key, val in attrs.items():
        lowered = str(key).lower()
        if any(marker in lowered for marker in _SENSITIVE_ATTR_SUBSTRINGS):
            sanitized[key] = "[REDACTED]"
        elif isinstance(val, str):
            sanitized[key] = redact_sensitive_text(val)
        else:
            sanitized[key] = val
    return sanitized


def build_span_links_from_carrier(carrier: dict[str, Any] | None) -> list[trace.Link]:
    """Build W3C OTel Span Links from a stored traceparent carrier for async correlation."""
    ctx = extract_trace_context(carrier)
    span = trace.get_current_span(ctx)
    span_ctx = span.get_span_context() if span is not None else None
    if span_ctx is not None and span_ctx.is_valid:
        return [trace.Link(span_ctx)]
    return []
