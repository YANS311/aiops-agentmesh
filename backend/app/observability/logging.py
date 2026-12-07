from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import json
import logging
import re
from typing import Any

from opentelemetry import trace

_REDACTION_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]{6,}"), r"\1***"),
    (re.compile(r"(?i)(Basic\s+)[A-Za-z0-9+/=]{6,}"), r"\1***"),
    (re.compile(r"(://[^:/@\s]+:)([^@\s]+)(@)"), r"\1***\3"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{8,}\b"), "sk-***"),
    (
        re.compile(
            r"(?i)\b(password|passwd|secret|api_key|apikey|access_token|auth_token|authorization)\s*([=:])\s*([^\s,;\"'\}]+)"
        ),
        r"\1\2***",
    ),
)


def redact_sensitive_text(raw: str) -> str:
    """Scrub credentials, Bearer/Basic headers, URL passwords, and API keys from logs/traces."""
    if not raw:
        return raw
    cleaned = raw
    for pattern, repl in _REDACTION_PATTERNS:
        cleaned = pattern.sub(repl, cleaned)
    return cleaned

_incident_id_ctx: ContextVar[str | None] = ContextVar("incident_id", default=None)
_task_id_ctx: ContextVar[str | None] = ContextVar("task_id", default=None)
_actor_id_ctx: ContextVar[str | None] = ContextVar("actor_id", default=None)
_actor_role_ctx: ContextVar[str | None] = ContextVar("actor_role", default=None)


@contextmanager
def bind_log_context(
    *,
    incident_id: str | None = None,
    task_id: str | None = None,
    actor_id: str | None = None,
    actor_role: str | None = None,
) -> Iterator[None]:
    tokens = []
    if incident_id is not None:
        tokens.append((_incident_id_ctx, _incident_id_ctx.set(str(incident_id))))
    if task_id is not None:
        tokens.append((_task_id_ctx, _task_id_ctx.set(str(task_id))))
    if actor_id is not None:
        tokens.append((_actor_id_ctx, _actor_id_ctx.set(str(actor_id))))
    if actor_role is not None:
        tokens.append((_actor_role_ctx, _actor_role_ctx.set(str(actor_role))))
    try:
        yield
    finally:
        for var, tok in reversed(tokens):
            var.reset(tok)


class JsonLogFormatter(logging.Formatter):
    """Single-line JSON structured formatter enriched with incident/task/actor context."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": redact_sensitive_text(record.getMessage()),
        }
        inc_id = _incident_id_ctx.get()
        task_id = _task_id_ctx.get()
        actor_id = _actor_id_ctx.get()
        actor_role = _actor_role_ctx.get()
        if inc_id is not None:
            payload["incident_id"] = inc_id
        if task_id is not None:
            payload["task_id"] = task_id
        if actor_id is not None:
            payload["actor_id"] = actor_id
        if actor_role is not None:
            payload["actor_role"] = actor_role

        span = trace.get_current_span()
        span_ctx = span.get_span_context() if span is not None else None
        if span_ctx is not None and span_ctx.is_valid:
            payload["trace_id"] = f"{span_ctx.trace_id:032x}"
            payload["span_id"] = f"{span_ctx.span_id:016x}"

        if record.exc_info:
            payload["exception"] = redact_sensitive_text(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_json_logging(level: int = logging.INFO) -> None:
    root = logging.getLogger()
    root.setLevel(level)
    if not root.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter())
        root.addHandler(handler)
    else:
        for h in root.handlers:
            h.setFormatter(JsonLogFormatter())
