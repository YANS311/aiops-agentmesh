"""Reusable async HTTP clients for Tempo (traces) and Loki (structured logs).

Designed to be shared by `/api/v1/incidents/{id}/observability` and future LIVE
diagnostic probes in `app.agents.tools`, with strict timeouts and graceful degradation.
"""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

_CORE_BUSINESS_SPAN_NAMES = {
    "worker.task.execute",
    "agent.consensus.arbiter",
    "remediation.post_check",
    "outbox.relay.publish",
    "trajectory.stream.consume",
    "incident.remediation.approve",
}

_STAGE_DISPLAY_NAMES = {
    "worker.task.execute": "Worker 任务执行",
    "agent.consensus.arbiter": "多智能体共识仲裁 & Shapley 归因",
    "remediation.post_check": "独立只读后置校验 (Post-Check)",
    "outbox.relay.publish": "Outbox 异步投递至 Redis Stream",
    "trajectory.stream.consume": "Trajectory 轨迹消费与归档",
    "incident.remediation.approve": "人工 SRE 审批放行",
}


class ObservabilitySpan(BaseModel):
    span_id: str
    parent_span_id: str | None = None
    trace_id: str
    service_name: str
    name: str
    stage_name: str | None = None
    is_business_stage: bool = False
    start_time_ns: int
    duration_ms: float
    offset_ms: float = 0.0
    status: str = "OK"
    attributes: dict[str, Any] = Field(default_factory=dict)


class ObservabilityLogEntry(BaseModel):
    timestamp_ns: str
    timestamp_iso: str
    service_name: str
    level: str = "INFO"
    message: str
    trace_id: str | None = None
    span_id: str | None = None
    raw_line: str
    fields: dict[str, Any] = Field(default_factory=dict)


class TempoFetchResult(BaseModel):
    available: bool
    trace_id: str
    spans: list[ObservabilitySpan] = Field(default_factory=list)
    total_spans: int = 0
    total_duration_ms: float = 0.0
    error: str | None = None


class TempoBottleneckSpan(BaseModel):
    trace_id: str
    service_name: str
    span_name: str
    duration_ms: float
    status: str = "OK"


class TempoSearchResult(BaseModel):
    available: bool
    service_name: str
    traces_scanned: int = 0
    bottleneck_spans: list[TempoBottleneckSpan] = Field(default_factory=list)
    error: str | None = None


class LokiQueryResult(BaseModel):
    available: bool
    query: str
    entries: list[ObservabilityLogEntry] = Field(default_factory=list)
    error: str | None = None
    truncated: bool = False
    window_complete: bool = True
    query_window_start: str | None = None
    query_window_end: str | None = None


def extract_trace_id_from_traceparent(traceparent: str | None) -> str | None:
    """Parse W3C `traceparent` (`00-<32hex>-<16hex>-<flags>`) and return the 32-hex trace_id."""
    if not traceparent or not isinstance(traceparent, str):
        return None
    parts = traceparent.strip().split("-")
    if len(parts) >= 2 and len(parts[1]) == 32:
        try:
            int(parts[1], 16)
            return parts[1].lower()
        except ValueError:
            return None
    return None


def build_grafana_trace_url(grafana_public_url: str, trace_id: str) -> str:
    """Build a direct Grafana Explore URL opening the given trace_id in Tempo."""
    base = grafana_public_url.rstrip("/")
    panes = {
        "a": {
            "datasource": "tempo",
            "queries": [
                {
                    "refId": "A",
                    "datasource": {"type": "tempo", "uid": "tempo"},
                    "queryType": "traceql",
                    "query": trace_id,
                }
            ],
            "range": {"from": "now-1h", "to": "now"},
        }
    }
    encoded = quote(json.dumps(panes, separators=(",", ":")), safe="")
    return f"{base}/explore?schemaVersion=1&panes={encoded}"


def _decode_otlp_id(raw: Any) -> str:
    if not raw or not isinstance(raw, str):
        return ""
    text = raw.strip()
    # Standard OTLP-JSON uses hex; Tempo protobuf-JSON sometimes uses base64.
    if len(text) in (16, 32):
        try:
            int(text, 16)
            return text.lower()
        except ValueError:
            pass
    try:
        decoded = base64.b64decode(text, validate=True)
        if len(decoded) in (8, 16):
            return decoded.hex()
    except Exception:
        pass
    return text.lower()


def _parse_otlp_attributes(raw_attrs: list[dict[str, Any]] | None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if not raw_attrs:
        return out
    for item in raw_attrs:
        key = item.get("key")
        val_obj = item.get("value")
        if not key or not isinstance(val_obj, dict):
            continue
        if "stringValue" in val_obj:
            out[key] = val_obj["stringValue"]
        elif "boolValue" in val_obj:
            out[key] = bool(val_obj["boolValue"])
        elif "intValue" in val_obj:
            try:
                out[key] = int(val_obj["intValue"])
            except (TypeError, ValueError):
                out[key] = val_obj["intValue"]
        elif "doubleValue" in val_obj:
            out[key] = float(val_obj["doubleValue"])
    return out


def _classify_business_span(name: str, attrs: dict[str, Any]) -> tuple[bool, str | None]:
    explicit_flag = attrs.get("aiops.stage")
    explicit_name = attrs.get("aiops.stage_name")
    if explicit_flag is True or str(explicit_flag).lower() == "true":
        return True, str(explicit_name) if explicit_name else _STAGE_DISPLAY_NAMES.get(name, name)

    if name in _CORE_BUSINESS_SPAN_NAMES:
        role = attrs.get("agent.role")
        if name == "worker.task.execute" and role:
            return True, f"Agent 执行 ({role})"
        return True, _STAGE_DISPLAY_NAMES.get(name, name)

    # Keep API ingress spans for incident creation/approval and A2A outbound calls.
    if name.startswith("POST /api/v1/incidents") or name.startswith("POST /api/v1/webhooks"):
        return True, f"API 入口 ({name})"
    http_url = str(attrs.get("http.url") or attrs.get("url.full") or "")
    if "/a2a/tasks/send" in http_url or "/.well-known/agent.json" in http_url:
        return True, f"A2A 跨智能体调用 ({name})"

    return False, None


class TempoClient:
    """Async client for querying distributed traces from Grafana Tempo HTTP API."""

    def __init__(
        self,
        base_url: str = "http://tempo:3200",
        *,
        timeout_seconds: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self._transport = transport

    async def get_trace(self, trace_id: str) -> TempoFetchResult:
        url = f"{self.base_url}/api/traces/{trace_id}"
        try:
            async with httpx.AsyncClient(
                timeout=self.timeout_seconds, transport=self._transport
            ) as client:
                resp = await client.get(url, headers={"Accept": "application/json"})
            if resp.status_code == 404:
                return TempoFetchResult(
                    available=True,
                    trace_id=trace_id,
                    spans=[],
                    total_spans=0,
                    total_duration_ms=0.0,
                    error="Trace not yet indexed in Tempo",
                )
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            logger.debug("TempoClient.get_trace degraded for %s: %s", trace_id, exc)
            return TempoFetchResult(
                available=False,
                trace_id=trace_id,
                error=f"Tempo unreachable: {exc}",
            )

        spans = self._parse_otlp_batches(payload, trace_id)
        if not spans:
            return TempoFetchResult(
                available=True,
                trace_id=trace_id,
                spans=[],
                total_spans=0,
                total_duration_ms=0.0,
            )

        min_start = min(s.start_time_ns for s in spans)
        max_end = max(s.start_time_ns + int(s.duration_ms * 1_000_000) for s in spans)
        total_duration_ms = round(max(0.0, (max_end - min_start) / 1_000_000.0), 2)
        for sp in spans:
            sp.offset_ms = round(max(0.0, (sp.start_time_ns - min_start) / 1_000_000.0), 2)
        spans.sort(key=lambda s: (s.start_time_ns, -s.duration_ms))

        return TempoFetchResult(
            available=True,
            trace_id=trace_id,
            spans=spans,
            total_spans=len(spans),
            total_duration_ms=total_duration_ms,
        )

    async def search_slow_or_error_traces(
        self,
        service_name: str,
        *,
        min_duration_ms: int = 500,
        limit: int = 5,
    ) -> TempoSearchResult:
        """Search Tempo `/api/search` for slow or error traces and extract top bottleneck spans."""
        url = f"{self.base_url}/api/search"
        params: dict[str, str] = {
            "limit": str(limit),
            "minDuration": f"{max(0, int(min_duration_ms))}ms",
        }
        if service_name and service_name.strip():
            params["tags"] = f"service.name={service_name.strip()}"

        try:
            async with httpx.AsyncClient(
                timeout=self.timeout_seconds, transport=self._transport
            ) as client:
                resp = await client.get(url, params=params, headers={"Accept": "application/json"})
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            logger.debug("TempoClient.search_slow_or_error_traces degraded: %s", exc)
            return TempoSearchResult(
                available=False,
                service_name=service_name,
                error=f"Tempo search unreachable: {exc}",
            )

        raw_traces = payload.get("traces") or []
        bottlenecks: list[TempoBottleneckSpan] = []

        for item in raw_traces[:limit]:
            tid = str(item.get("traceID") or item.get("traceId") or "").strip()
            if not tid:
                continue
            detail = await self.get_trace(tid)
            if detail.available and detail.spans:
                top_span = max(
                    detail.spans,
                    key=lambda s: (1 if s.status == "ERROR" else 0, s.duration_ms),
                )
                bottlenecks.append(
                    TempoBottleneckSpan(
                        trace_id=tid,
                        service_name=top_span.service_name,
                        span_name=top_span.stage_name or top_span.name,
                        duration_ms=top_span.duration_ms,
                        status=top_span.status,
                    )
                )
            else:
                bottlenecks.append(
                    TempoBottleneckSpan(
                        trace_id=tid,
                        service_name=str(item.get("rootServiceName") or service_name),
                        span_name=str(item.get("rootTraceName") or "root"),
                        duration_ms=float(item.get("durationMs") or 0.0),
                        status="OK",
                    )
                )

        bottlenecks.sort(key=lambda b: b.duration_ms, reverse=True)
        return TempoSearchResult(
            available=True,
            service_name=service_name,
            traces_scanned=len(raw_traces),
            bottleneck_spans=bottlenecks[:limit],
        )

    @staticmethod
    def _parse_otlp_batches(payload: dict[str, Any], default_trace_id: str) -> list[ObservabilitySpan]:
        batches = payload.get("batches") or payload.get("resourceSpans") or []
        parsed: list[ObservabilitySpan] = []

        for batch in batches:
            res_attrs = _parse_otlp_attributes((batch.get("resource") or {}).get("attributes"))
            service_name = str(res_attrs.get("service.name", "unknown-service"))
            scope_list = batch.get("scopeSpans") or batch.get("instrumentationLibrarySpans") or []
            for scope in scope_list:
                for raw in scope.get("spans") or []:
                    span_id = _decode_otlp_id(raw.get("spanId"))
                    if not span_id:
                        continue
                    parent_raw = _decode_otlp_id(raw.get("parentSpanId"))
                    parent_span_id = parent_raw or None
                    tid = _decode_otlp_id(raw.get("traceId")) or default_trace_id
                    start_ns = int(raw.get("startTimeUnixNano") or 0)
                    end_ns = int(raw.get("endTimeUnixNano") or start_ns)
                    duration_ms = round(max(0.0, (end_ns - start_ns) / 1_000_000.0), 2)
                    name = str(raw.get("name") or "unnamed-span")
                    attrs = _parse_otlp_attributes(raw.get("attributes"))
                    status_obj = raw.get("status") or {}
                    status_code = str(status_obj.get("code") or "OK")
                    is_biz, stage_name = _classify_business_span(name, attrs)

                    parsed.append(
                        ObservabilitySpan(
                            span_id=span_id,
                            parent_span_id=parent_span_id,
                            trace_id=tid,
                            service_name=service_name,
                            name=name,
                            stage_name=stage_name,
                            is_business_stage=is_biz,
                            start_time_ns=start_ns,
                            duration_ms=duration_ms,
                            status="ERROR" if "ERROR" in status_code.upper() else "OK",
                            attributes=attrs,
                        )
                    )
        return parsed


class LokiClient:
    """Async client for executing LogQL range queries against Grafana Loki HTTP API."""

    def __init__(
        self,
        base_url: str = "http://loki:3100",
        *,
        timeout_seconds: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self._transport = transport

    async def query_range(
        self,
        logql: str,
        *,
        start_ns: int | None = None,
        end_ns: int | None = None,
        limit: int = 100,
        direction: str = "forward",
    ) -> LokiQueryResult:
        now_ns = time.time_ns()
        resolved_end = end_ns if end_ns is not None else now_ns
        resolved_start = start_ns if start_ns is not None else (resolved_end - 3_600 * 1_000_000_000)

        url = f"{self.base_url}/loki/api/v1/query_range"
        params = {
            "query": logql,
            "start": str(resolved_start),
            "end": str(resolved_end),
            "limit": str(limit),
            "direction": direction,
        }
        try:
            async with httpx.AsyncClient(
                timeout=self.timeout_seconds, transport=self._transport
            ) as client:
                resp = await client.get(url, params=params, headers={"Accept": "application/json"})
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            logger.debug("LokiClient.query_range degraded for query=%s: %s", logql, exc)
            return LokiQueryResult(
                available=False,
                query=logql,
                entries=[],
                error=f"Loki unreachable: {exc}",
            )

        entries = self._parse_streams(payload)
        return LokiQueryResult(available=True, query=logql, entries=entries)

    async def query_by_trace_id(
        self,
        trace_id: str,
        *,
        service_name: str | None = None,
        limit: int = 100,
    ) -> LokiQueryResult:
        selector = f'service_name="{service_name}"' if service_name else 'service_name=~".+"'
        logql = f'{{{selector}}} |= "{trace_id}"'
        return await self.query_range(logql, limit=limit)

    async def query_error_logs(
        self,
        service_name: str,
        *,
        window_minutes: int = 15,
        limit: int = 20,
    ) -> LokiQueryResult:
        """Query ERROR / exception logs for a service within the recent time window."""
        safe_svc = service_name.strip().replace('"', "")
        selector = f'service_name="{safe_svc}"' if safe_svc else 'service_name=~".+"'
        logql = f'{{{selector}}} |~ "(?i)(error|exception|timeout|failed|critical)"'
        now_ns = time.time_ns()
        start_ns = now_ns - max(1, int(window_minutes)) * 60 * 1_000_000_000
        return await self.query_range(
            logql,
            start_ns=start_ns,
            end_ns=now_ns,
            limit=limit,
            direction="backward",
        )

    async def query_error_logs_in_window(
        self,
        service_name: str,
        *,
        start_iso: str,
        end_iso: str,
        limit: int = 200,
    ) -> LokiQueryResult:
        """Bounded read-only Loki query strictly scoped to [start_iso, end_iso] and service_name,
        with explicit truncation detection (queries limit + 1).
        """
        safe_svc = service_name.strip().replace('"', "")
        if not safe_svc:
            return LokiQueryResult(
                available=False,
                query="",
                entries=[],
                error="service_name is required for bounded window log query",
                window_complete=False,
                query_window_start=start_iso,
                query_window_end=end_iso,
            )
        try:
            start_dt = datetime.fromisoformat(str(start_iso).strip().replace("Z", "+00:00"))
            end_dt = datetime.fromisoformat(str(end_iso).strip().replace("Z", "+00:00"))
        except ValueError as exc:
            return LokiQueryResult(
                available=False,
                query="",
                entries=[],
                error=f"Invalid window bounds: {exc}",
                window_complete=False,
                query_window_start=start_iso,
                query_window_end=end_iso,
            )
        if (
            start_dt.tzinfo is None
            or end_dt.tzinfo is None
            or start_dt.astimezone(timezone.utc) > end_dt.astimezone(timezone.utc)
        ):
            return LokiQueryResult(
                available=False,
                query="",
                entries=[],
                error="Window bounds must be timezone-aware with start <= end",
                window_complete=False,
                query_window_start=start_iso,
                query_window_end=end_iso,
            )

        start_utc = start_dt.astimezone(timezone.utc)
        end_utc = end_dt.astimezone(timezone.utc)
        start_ns = int(start_utc.timestamp()) * 1_000_000_000 + start_utc.microsecond * 1_000
        end_ns = int(end_utc.timestamp()) * 1_000_000_000 + end_utc.microsecond * 1_000
        logql = f'{{service_name="{safe_svc}"}} |~ "(?i)(error|exception|timeout|failed|critical|cache|stampede|hotkey|origin)"'
        eff_limit = max(1, int(limit))
        res = await self.query_range(
            logql,
            start_ns=start_ns,
            end_ns=end_ns,
            limit=eff_limit + 1,
            direction="forward",
        )
        if not res.available:
            return LokiQueryResult(
                available=False,
                query=res.query,
                entries=[],
                error=res.error,
                truncated=False,
                window_complete=False,
                query_window_start=start_iso,
                query_window_end=end_iso,
            )
        is_truncated = len(res.entries) > eff_limit
        return LokiQueryResult(
            available=True,
            query=res.query,
            entries=res.entries[:eff_limit],
            error=None,
            truncated=is_truncated,
            window_complete=not is_truncated,
            query_window_start=start_iso,
            query_window_end=end_iso,
        )

    @staticmethod
    def _parse_streams(payload: dict[str, Any]) -> list[ObservabilityLogEntry]:
        results = (payload.get("data") or {}).get("result") or []
        entries: list[ObservabilityLogEntry] = []

        for stream_item in results:
            labels = stream_item.get("stream") or {}
            default_svc = str(labels.get("service_name") or labels.get("service") or "unknown")
            for pair in stream_item.get("values") or []:
                if not isinstance(pair, list) or len(pair) < 2:
                    continue
                ts_ns, raw_line = str(pair[0]), str(pair[1])
                fields: dict[str, Any] = {}
                level = str(labels.get("detected_level") or "INFO").upper()
                message = raw_line
                trace_id = labels.get("trace_id")
                span_id = labels.get("span_id")
                ts_iso = ""

                try:
                    parsed = json.loads(raw_line)
                    if isinstance(parsed, dict):
                        fields = parsed
                        level = str(parsed.get("level") or level).upper()
                        message = str(parsed.get("msg") or parsed.get("message") or raw_line)
                        trace_id = parsed.get("trace_id") or trace_id
                        span_id = parsed.get("span_id") or span_id
                        ts_iso = str(parsed.get("ts") or "")
                except json.JSONDecodeError:
                    pass

                if not ts_iso:
                    try:
                        ns_val = int(ts_ns)
                        sec_int, rem_ns = divmod(ns_val, 1_000_000_000)
                        ts_iso = datetime.fromtimestamp(sec_int, tz=timezone.utc).replace(
                            microsecond=rem_ns // 1_000
                        ).isoformat()
                    except (ValueError, OverflowError, OSError):
                        ts_iso = ts_ns

                entries.append(
                    ObservabilityLogEntry(
                        timestamp_ns=ts_ns,
                        timestamp_iso=ts_iso,
                        service_name=default_svc,
                        level=level,
                        message=message,
                        trace_id=str(trace_id) if trace_id else None,
                        span_id=str(span_id) if span_id else None,
                        raw_line=raw_line,
                        fields=fields,
                    )
                )

        entries.sort(key=lambda e: e.timestamp_ns)
        return entries
