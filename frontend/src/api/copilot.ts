import type { IncidentDetail, IncidentSummary, TraceEvent } from '../types';

export interface CopilotRunbookMeta {
  skill_id: string;
  fault_type: string;
  title: string;
  default_service: string;
  default_severity: string;
  read_only_tools: string[];
}

export interface CopilotCapabilities {
  mode: string;
  authorized_services: string[];
  read_only_tools: string[];
  runbooks: CopilotRunbookMeta[];
  safety_policy: {
    direct_high_risk_write_allowed: boolean;
    approval_required_for_remediation: boolean;
    enable_live_remediation: boolean;
    enable_fault_injection: boolean;
  };
}

export interface CopilotMessage {
  id: number;
  conversation_id: string;
  role: 'user' | 'assistant' | string;
  message_type:
    | 'query'
    | 'clarification'
    | 'plan'
    | 'refusal'
    | 'error'
    | 'diagnosis_update'
    | 'approval_required'
    | string;
  content: string;
  incident_id?: string | null;
  metadata_json: Record<string, unknown>;
  created_at: string;
}

export interface CopilotConversationSummary {
  id: string;
  owner_actor_id: string;
  owner_role: string;
  title: string;
  status: string;
  active_incident_id?: string | null;
  created_at: string;
  updated_at: string;
}

export interface CopilotConversationDetail extends CopilotConversationSummary {
  pending_context: Record<string, unknown>;
  messages: CopilotMessage[];
  incident?: IncidentDetail | null;
  conversation_version?: number;
  latest_message_id?: number;
  latest_trace_id?: number;
}

export interface CopilotTurnResponse {
  conversation: CopilotConversationSummary;
  user_message: CopilotMessage;
  assistant_message: CopilotMessage;
  incident?: IncidentSummary | null;
  operation_id?: string | null;
  operation_status?: string;
  idempotent_replay?: boolean;
}

function copilotHeaders(token: string, jsonContent = false): Record<string, string> {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
  };
  if (jsonContent) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}

async function parseCopilotResponse<T>(resp: Response): Promise<T> {
  if (!resp.ok) {
    let message = `HTTP ${resp.status}`;
    try {
      const body = (await resp.json()) as { detail?: { message?: string; code?: string } | string };
      if (typeof body.detail === 'string') {
        message = body.detail;
      } else if (body.detail?.message) {
        message = `${body.detail.code ? `[${body.detail.code}] ` : ''}${body.detail.message}`;
      }
    } catch {
      const text = await resp.text();
      if (text) message = `${message}: ${text}`;
    }
    if (resp.status === 401) {
      throw new Error('当前未登录或 Token 无效（401），请在页面顶栏点击「认证配置」输入有效访问令牌后重试。');
    }
    if (resp.status === 403) {
      throw new Error(`权限不足（403）：${message}`);
    }
    throw new Error(message);
  }
  return resp.json() as Promise<T>;
}

export async function fetchCopilotCapabilities(
  token: string,
  signal?: AbortSignal
): Promise<CopilotCapabilities> {
  const resp = await fetch('/api/v1/copilot/capabilities', {
    headers: copilotHeaders(token),
    signal,
  });
  return parseCopilotResponse<CopilotCapabilities>(resp);
}

export async function listCopilotConversations(
  token: string,
  signal?: AbortSignal
): Promise<CopilotConversationSummary[]> {
  const resp = await fetch('/api/v1/copilot/conversations', {
    headers: copilotHeaders(token),
    signal,
  });
  return parseCopilotResponse<CopilotConversationSummary[]>(resp);
}

export async function createCopilotConversation(
  token: string,
  title?: string,
  signal?: AbortSignal,
  idempotencyKey?: string
): Promise<CopilotConversationSummary> {
  const headers = copilotHeaders(token, true);
  if (idempotencyKey) {
    headers['Idempotency-Key'] = idempotencyKey;
  }
  const resp = await fetch('/api/v1/copilot/conversations', {
    method: 'POST',
    headers,
    body: JSON.stringify({ title: title ?? null, idempotency_key: idempotencyKey ?? null }),
    signal,
  });
  return parseCopilotResponse<CopilotConversationSummary>(resp);
}

export async function getCopilotConversation(
  conversationId: string,
  token: string,
  signal?: AbortSignal
): Promise<CopilotConversationDetail> {
  const resp = await fetch(`/api/v1/copilot/conversations/${encodeURIComponent(conversationId)}`, {
    headers: copilotHeaders(token),
    signal,
  });
  return parseCopilotResponse<CopilotConversationDetail>(resp);
}

export async function sendCopilotMessage(
  conversationId: string,
  content: string,
  token: string,
  signal?: AbortSignal,
  operationId?: string
): Promise<CopilotTurnResponse> {
  const headers = copilotHeaders(token, true);
  if (operationId) {
    headers['Idempotency-Key'] = operationId;
  }
  const resp = await fetch(
    `/api/v1/copilot/conversations/${encodeURIComponent(conversationId)}/messages`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify({ content, operation_id: operationId ?? null }),
      signal,
    }
  );
  return parseCopilotResponse<CopilotTurnResponse>(resp);
}

export async function syncCopilotConversation(
  conversationId: string,
  token: string,
  signal?: AbortSignal
): Promise<CopilotConversationDetail> {
  const resp = await fetch(
    `/api/v1/copilot/conversations/${encodeURIComponent(conversationId)}/sync`,
    {
      method: 'POST',
      headers: copilotHeaders(token),
      signal,
    }
  );
  return parseCopilotResponse<CopilotConversationDetail>(resp);
}

export async function fetchCopilotIncidentTraces(
  incidentId: string,
  token: string,
  afterId = 0,
  signal?: AbortSignal
): Promise<TraceEvent[]> {
  const resp = await fetch(
    `/api/v1/incidents/${encodeURIComponent(incidentId)}/traces?after_id=${afterId}`,
    {
      headers: copilotHeaders(token),
      signal,
    }
  );
  return parseCopilotResponse<TraceEvent[]>(resp);
}
