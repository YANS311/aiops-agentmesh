import type {
  A2APeerDiscoverResponse,
  A2APeerOut,
  ActorInfo,
  GuidanceConnectionOut,
  HealthResponse,
  IncidentDetail,
  IncidentObservability,
  IncidentSummary,
  NLParseResponse,
  PaginatedResponse,
  SkillOut,
  TraceEvent,
} from './types';

export const ROLE_TOKENS = {
  VIEWER: 'viewer-demo-token',
  SRE_APPROVER: 'sre-approver-demo-token',
} as const;

const STORAGE_VIEWER_KEY = 'aiops_viewer_api_token';
const STORAGE_APPROVER_KEY = 'aiops_approver_api_token';

export interface StoredRoleTokens {
  VIEWER: string;
  SRE_APPROVER: string;
}

export function loadStoredRoleTokens(): StoredRoleTokens {
  if (typeof window === 'undefined') {
    return { VIEWER: ROLE_TOKENS.VIEWER, SRE_APPROVER: ROLE_TOKENS.SRE_APPROVER };
  }
  const v = window.localStorage.getItem(STORAGE_VIEWER_KEY)?.trim() ?? '';
  const a = window.localStorage.getItem(STORAGE_APPROVER_KEY)?.trim() ?? '';
  return {
    VIEWER: v || ROLE_TOKENS.VIEWER,
    SRE_APPROVER: a || ROLE_TOKENS.SRE_APPROVER,
  };
}

export function hasCustomRoleTokens(): boolean {
  if (typeof window === 'undefined') return false;
  return Boolean(
    window.localStorage.getItem(STORAGE_VIEWER_KEY)?.trim() ||
      window.localStorage.getItem(STORAGE_APPROVER_KEY)?.trim()
  );
}

export function saveStoredRoleTokens(viewerToken: string, approverToken: string): StoredRoleTokens {
  if (typeof window !== 'undefined') {
    if (viewerToken.trim()) {
      window.localStorage.setItem(STORAGE_VIEWER_KEY, viewerToken.trim());
    } else {
      window.localStorage.removeItem(STORAGE_VIEWER_KEY);
    }
    if (approverToken.trim()) {
      window.localStorage.setItem(STORAGE_APPROVER_KEY, approverToken.trim());
    } else {
      window.localStorage.removeItem(STORAGE_APPROVER_KEY);
    }
  }
  return loadStoredRoleTokens();
}

export function clearStoredRoleTokens(): StoredRoleTokens {
  if (typeof window !== 'undefined') {
    window.localStorage.removeItem(STORAGE_VIEWER_KEY);
    window.localStorage.removeItem(STORAGE_APPROVER_KEY);
  }
  return loadStoredRoleTokens();
}

async function parseJsonOrThrow<T>(resp: Response): Promise<T> {
  if (!resp.ok) {
    if (resp.status === 401) {
      throw new Error('当前未登录或 Token 无效（401），请在页面顶栏点击「认证配置」输入有效访问令牌后刷新。');
    }
    const text = await resp.text();
    throw new Error(`HTTP ${resp.status}: ${text}`);
  }
  return resp.json() as Promise<T>;
}

function authHeaders(token: string, jsonContent = true): Record<string, string> {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
  };
  if (jsonContent) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}

export async function fetchHealth(): Promise<HealthResponse> {
  const resp = await fetch('/api/v1/health');
  return parseJsonOrThrow<HealthResponse>(resp);
}

export async function fetchCurrentActor(token: string): Promise<ActorInfo> {
  const resp = await fetch('/api/v1/auth/me', {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<ActorInfo>(resp);
}

export async function fetchSkills(token: string): Promise<SkillOut[]> {
  const resp = await fetch('/api/v1/skills', {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<SkillOut[]>(resp);
}

export async function fetchIncidents(token: string): Promise<IncidentSummary[]> {
  const resp = await fetch('/api/v1/incidents', {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<IncidentSummary[]>(resp);
}

export interface FetchIncidentsPagedParams {
  page?: number;
  page_size?: number;
  status?: string;
  q?: string;
  sort_by?: 'created_at' | 'updated_at' | 'severity' | 'status';
  sort_order?: 'asc' | 'desc';
}

export async function fetchIncidentsPaged(
  token: string,
  params: FetchIncidentsPagedParams = {}
): Promise<PaginatedResponse<IncidentSummary>> {
  const qs = new URLSearchParams();
  qs.set('page', String(params.page ?? 1));
  qs.set('page_size', String(params.page_size ?? 10));
  if (params.status) qs.set('status', params.status);
  if (params.q) qs.set('q', params.q);
  if (params.sort_by) qs.set('sort_by', params.sort_by);
  if (params.sort_order) qs.set('sort_order', params.sort_order);
  const resp = await fetch(`/api/v1/incidents/paged?${qs.toString()}`, {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<PaginatedResponse<IncidentSummary>>(resp);
}

export interface FetchTracesPagedParams {
  page?: number;
  page_size?: number;
  incident_id?: string;
  event_type?: string;
  q?: string;
  sort_order?: 'asc' | 'desc';
}

export async function fetchTracesPaged(
  token: string,
  params: FetchTracesPagedParams = {}
): Promise<PaginatedResponse<TraceEvent>> {
  const qs = new URLSearchParams();
  qs.set('page', String(params.page ?? 1));
  qs.set('page_size', String(params.page_size ?? 20));
  if (params.incident_id) qs.set('incident_id', params.incident_id);
  if (params.event_type) qs.set('event_type', params.event_type);
  if (params.q) qs.set('q', params.q);
  if (params.sort_order) qs.set('sort_order', params.sort_order);
  const resp = await fetch(`/api/v1/traces/paged?${qs.toString()}`, {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<PaginatedResponse<TraceEvent>>(resp);
}

export async function fetchIncidentDetail(
  incidentId: string,
  token: string
): Promise<IncidentDetail> {
  const resp = await fetch(`/api/v1/incidents/${incidentId}`, {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<IncidentDetail>(resp);
}

export interface SubscribeIncidentEventsOptions {
  fetchFn?: typeof fetch;
  maxRetries?: number;
  baseRetryDelayMs?: number;
  pollIntervalMs?: number;
  initialLastEventId?: number;
}

const TERMINAL_INCIDENT_STATUSES = new Set([
  'RESOLVED',
  'FAILED',
  'REJECTED',
  'NEEDS_HUMAN_REVIEW',
]);

function abortableSleep(ms: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false);
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve(true);
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      resolve(false);
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

export function subscribeIncidentEvents(
  incidentId: string,
  token: string,
  onTrace: (ev: TraceEvent) => void | Promise<void>,
  onComplete: () => void,
  onError?: (err: Error) => void,
  options?: SubscribeIncidentEventsOptions
): () => void {
  const controller = new AbortController();
  const fetchImpl = options?.fetchFn ?? fetch;
  const maxRetries = options?.maxRetries ?? 3;
  const baseRetryDelayMs = options?.baseRetryDelayMs ?? 1000;
  const pollIntervalMs = options?.pollIntervalMs ?? 2500;

  let lastEventId = options?.initialLastEventId ?? 0;
  const seenIds = new Set<number>();
  let completed = false;
  let errorNotified = false;

  // Strict consume-then-commit semantics:
  // receive -> parse -> validate -> await onTrace(ev) -> commit seenIds & lastEventId.
  // NOTE: At-least-once delivery; consumers must handle idempotent replay if throwing mid-processing.
  const emitTrace = async (ev: TraceEvent, frameId?: number | null): Promise<void> => {
    if (controller.signal.aborted) return;
    if (!ev || typeof ev !== 'object') {
      throw new Error('Invalid TraceEvent payload: expected object');
    }
    if (typeof ev.id !== 'number' || !Number.isInteger(ev.id) || ev.id <= 0) {
      throw new Error(`Invalid TraceEvent id: ${String((ev as { id?: unknown }).id)}`);
    }
    if (frameId != null && frameId !== ev.id) {
      throw new Error(`SSE frame id (${frameId}) does not match payload id (${ev.id})`);
    }
    if (typeof ev.incident_id !== 'string' || ev.incident_id !== incidentId) {
      throw new Error(
        `TraceEvent incident_id (${String(ev.incident_id)}) does not match subscribed incident (${incidentId})`
      );
    }
    if (seenIds.has(ev.id)) {
      return;
    }

    await onTrace(ev);

    if (controller.signal.aborted) return;
    seenIds.add(ev.id);
    if (ev.id > lastEventId) {
      lastEventId = ev.id;
    }
  };

  const emitComplete = () => {
    if (controller.signal.aborted || completed) return;
    completed = true;
    onComplete();
  };

  const processFrame = async (frame: string): Promise<boolean> => {
    let eventName = 'message';
    let frameId: number | null = null;
    const dataLines: string[] = [];
    for (const rawLine of frame.split('\n')) {
      if (!rawLine || rawLine.startsWith(':')) continue;
      if (rawLine.startsWith('id:')) {
        const rawId = rawLine.slice(3).trim();
        const parsedId = Number(rawId);
        if (!Number.isInteger(parsedId) || parsedId <= 0) {
          throw new Error(`Invalid SSE frame id: ${rawId}`);
        }
        frameId = parsedId;
      } else if (rawLine.startsWith('event:')) {
        eventName = rawLine.slice(6).trim();
      } else if (rawLine.startsWith('data:')) {
        dataLines.push(rawLine.slice(5).trim());
      }
      // lastEventId MUST NOT advance here; only inside emitTrace() after onTrace() succeeds.
    }

    if (dataLines.length > 0) {
      const payloadStr = dataLines.join('\n');
      if (eventName === 'trace') {
        const parsed = JSON.parse(payloadStr) as TraceEvent;
        await emitTrace(parsed, frameId);
      } else if (eventName === 'complete') {
        emitComplete();
        return true;
      }
    }
    return false;
  };

  const fetchIncrementalTraces = async (): Promise<boolean> => {
    const tracesUrl = `/api/v1/incidents/${incidentId}/traces?after_id=${lastEventId}`;
    const tracesResp = await fetchImpl(tracesUrl, {
      headers: authHeaders(token, false),
      signal: controller.signal,
    });
    if (!tracesResp.ok) {
      return false;
    }
    const batch = (await tracesResp.json()) as unknown;
    if (!Array.isArray(batch)) {
      return false;
    }
    const sorted = (batch as TraceEvent[]).slice().sort((a, b) => (a?.id ?? 0) - (b?.id ?? 0));
    for (const ev of sorted) {
      await emitTrace(ev);
    }
    return true;
  };

  const runRestPollingFallback = async () => {
    while (!controller.signal.aborted && !completed) {
      try {
        const tracesOk = await fetchIncrementalTraces();
        if (tracesOk) {
          const detailResp = await fetchImpl(`/api/v1/incidents/${incidentId}`, {
            headers: authHeaders(token, false),
            signal: controller.signal,
          });
          if (detailResp.ok) {
            const detail = (await detailResp.json()) as { status?: string };
            if (detail?.status && TERMINAL_INCIDENT_STATUSES.has(detail.status)) {
              // Run one final incremental trace backfill AFTER observing terminal status
              // so events written between the first trace query and terminal transition are never missed.
              const finalBackfillOk = await fetchIncrementalTraces();
              if (finalBackfillOk) {
                emitComplete();
                return;
              }
            }
          }
        }
      } catch {
        if (controller.signal.aborted) return;
      }

      const ok = await abortableSleep(pollIntervalMs, controller.signal);
      if (!ok) return;
    }
  };

  (async () => {
    let attempt = 0;
    let lastError: Error = new Error('SSE stream disconnected');

    while (!controller.signal.aborted && !completed && attempt <= maxRetries) {
      attempt += 1;
      try {
        const qs = lastEventId > 0 ? `?after_id=${lastEventId}` : '';
        const headers: Record<string, string> = {
          Authorization: `Bearer ${token}`,
          Accept: 'text/event-stream',
        };
        if (lastEventId > 0) {
          headers['Last-Event-ID'] = String(lastEventId);
        }

        const resp = await fetchImpl(`/api/v1/incidents/${incidentId}/events${qs}`, {
          headers,
          signal: controller.signal,
        });
        if (!resp.ok || !resp.body) {
          throw new Error(`SSE HTTP ${resp.status}`);
        }

        const reader = resp.body.getReader();
        const decoder = new TextDecoder('utf-8');
        let buffer = '';
        let pendingCR = false;

        try {
          while (!controller.signal.aborted) {
            const { value, done } = await reader.read();
            if (value) {
              let chunk = decoder.decode(value, { stream: !done });
              if (pendingCR) {
                chunk = '\r' + chunk;
                pendingCR = false;
              }
              if (!done && chunk.endsWith('\r')) {
                pendingCR = true;
                chunk = chunk.slice(0, -1);
              }
              // Normalize CRLF and lone CR line endings per WHATWG SSE specification
              buffer += chunk.replace(/\r\n/g, '\n').replace(/\r/g, '\n');
            } else if (done && pendingCR) {
              pendingCR = false;
              buffer += '\n';
            }

            let boundary = buffer.indexOf('\n\n');
            while (boundary !== -1) {
              const frame = buffer.slice(0, boundary);
              buffer = buffer.slice(boundary + 2);
              if (await processFrame(frame)) {
                return;
              }
              boundary = buffer.indexOf('\n\n');
            }

            if (done) {
              // Per WHATWG SSE spec, any trailing bytes without a blank-line frame delimiter
              // represent a truncated/incomplete frame and MUST be discarded without advancing lastEventId.
              if (!completed) {
                throw new Error('SSE stream closed prematurely before complete event');
              }
              return;
            }
          }
        } finally {
          try {
            await reader.cancel();
          } catch {
            // Ignore stream cancellation errors during cleanup
          }
          try {
            reader.releaseLock();
          } catch {
            // Ignore lock release errors
          }
        }
      } catch (err) {
        if (controller.signal.aborted || completed) return;
        lastError = err instanceof Error ? err : new Error(String(err));
        if (attempt <= maxRetries) {
          const delayMs = baseRetryDelayMs * Math.min(2 ** (attempt - 1), 8);
          const ok = await abortableSleep(delayMs, controller.signal);
          if (!ok) return;
        }
      }
    }

    if (controller.signal.aborted || completed) return;
    if (onError && !errorNotified) {
      errorNotified = true;
      onError(lastError);
    }
    await runRestPollingFallback();
  })();

  return () => controller.abort();
}

export async function injectFault(faultType: string, token: string): Promise<IncidentSummary> {
  const resp = await fetch('/api/v1/incidents/inject', {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify({ fault_type: faultType }),
  });
  return parseJsonOrThrow<IncidentSummary>(resp);
}

export async function approveIncident(
  incidentId: string,
  operator: string,
  token: string,
  comment?: string
): Promise<IncidentDetail> {
  const resp = await fetch(`/api/v1/incidents/${incidentId}/approve`, {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify({ operator, comment }),
  });
  return parseJsonOrThrow<IncidentDetail>(resp);
}

export async function rejectIncident(
  incidentId: string,
  operator: string,
  token: string,
  comment?: string
): Promise<IncidentDetail> {
  const resp = await fetch(`/api/v1/incidents/${incidentId}/reject`, {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify({ operator, comment }),
  });
  return parseJsonOrThrow<IncidentDetail>(resp);
}

export async function fetchA2APeers(token: string): Promise<A2APeerOut[]> {
  const resp = await fetch('/api/v1/a2a/peers', {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<A2APeerOut[]>(resp);
}

export async function discoverA2APeer(
  baseUrl: string,
  token: string
): Promise<A2APeerDiscoverResponse> {
  const resp = await fetch('/api/v1/a2a/peers/discover', {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify({ base_url: baseUrl }),
  });
  return parseJsonOrThrow<A2APeerDiscoverResponse>(resp);
}

export async function registerA2APeer(
  baseUrl: string,
  token: string
): Promise<A2APeerOut> {
  const resp = await fetch('/api/v1/a2a/peers', {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify({ base_url: baseUrl, enabled: true }),
  });
  return parseJsonOrThrow<A2APeerOut>(resp);
}

export async function deleteA2APeer(peerId: string, token: string): Promise<void> {
  const resp = await fetch(`/api/v1/a2a/peers/${peerId}`, {
    method: 'DELETE',
    headers: authHeaders(token, false),
  });
  await parseJsonOrThrow<{ status: string }>(resp);
}

export async function parseNLIntent(query: string, token: string): Promise<NLParseResponse> {
  const resp = await fetch('/api/v1/incidents/nl/parse', {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify({ query }),
  });
  return parseJsonOrThrow<NLParseResponse>(resp);
}

export async function confirmNLIntent(
  draft: NLParseResponse,
  token: string
): Promise<IncidentSummary> {
  const resp = await fetch('/api/v1/incidents/nl/confirm', {
    method: 'POST',
    headers: authHeaders(token),
    body: JSON.stringify(draft),
  });
  return parseJsonOrThrow<IncidentSummary>(resp);
}

export async function fetchIncidentObservability(
  incidentId: string,
  token: string,
  includeLowLevel = false
): Promise<IncidentObservability> {
  const qs = includeLowLevel ? '?include_low_level=true' : '';
  const resp = await fetch(`/api/v1/incidents/${incidentId}/observability${qs}`, {
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<IncidentObservability>(resp);
}

export async function testGuidanceConnection(token: string): Promise<GuidanceConnectionOut> {
  const resp = await fetch('/api/v1/a2a/guidance/test-connection', {
    method: 'POST',
    headers: authHeaders(token, false),
  });
  return parseJsonOrThrow<GuidanceConnectionOut>(resp);
}
