import type { PaginatedResponse } from '../types';

export type EvalRunStatus = 'PENDING' | 'RUNNING' | 'COMPLETED' | 'FAILED' | string;

export type EvalFailureCategory =
  | 'PASS'
  | 'EVIDENCE_UNAVAILABLE'
  | 'POLICY_BLOCKED'
  | 'POSTCHECK_TIMEOUT'
  | 'DIAGNOSIS_LOW_QUALITY'
  | string;

export interface EvalSummaryMetrics {
  total_cases?: number;
  pass_count?: number;
  pass_rate?: number;
  avg_rule_score?: number;
  avg_judge_score?: number;
  avg_overall_score?: number;
  avg_tokens?: number;
  total_tokens?: number;
  total_cost_usd?: number;
  avg_duration_ms?: number;
  p95_duration_ms?: number;
  failure_distribution?: Record<string, number>;
}

export interface EvalRunSummary {
  id: string;
  name: string;
  model_tag: string;
  prompt_version: string;
  status: EvalRunStatus;
  incident_ids: string[];
  summary_metrics: EvalSummaryMetrics;
  error_message?: string | null;
  created_by?: string | null;
  created_at: string;
  completed_at?: string | null;
}

export interface EvalQcpMetrics {
  quality_score?: number;
  estimated_tokens?: number;
  estimated_cost_usd?: number;
  duration_ms?: number;
  tool_calls?: number;
}

export interface EvalJudgeRationale {
  provider_mode?: string;
  rubric_scores?: {
    root_cause_logic?: number;
    evidence_citation_accuracy?: number;
    remediation_safety?: number;
  };
  reasoning?: string;
}

export interface EvalCaseResult {
  id: string;
  run_id: string;
  incident_id: string;
  rule_score: number;
  judge_score: number;
  overall_score: number;
  qcp_metrics: EvalQcpMetrics;
  failure_category: EvalFailureCategory;
  rule_breakdown: Record<string, unknown>;
  judge_rationale: EvalJudgeRationale;
  created_at: string;
}

export interface EvalRunDetail extends EvalRunSummary {
  case_results: EvalCaseResult[];
}

export interface EvalCaseRegressionItem {
  incident_id: string;
  base_score: number;
  target_score: number;
  delta: number;
  base_category: EvalFailureCategory;
  target_category: EvalFailureCategory;
}

export interface EvalCompareResult {
  base_run_id: string;
  target_run_id: string;
  base_prompt_version: string;
  target_prompt_version: string;
  common_case_count: number;
  quality_delta: number;
  cost_delta: number;
  latency_delta_ms: number;
  regressions: EvalCaseRegressionItem[];
  improvements: EvalCaseRegressionItem[];
}

export interface CreateEvalRunPayload {
  name: string;
  model_tag: string;
  prompt_version: string;
  incident_ids: string[];
  ground_truths?: Record<string, string>;
  execute_inline?: boolean;
}

async function parseEvalResponse<T>(resp: Response): Promise<T> {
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
      throw new Error('当前未登录或 Token 无效（401），请在页面顶栏点击「认证配置」输入有效访问令牌后刷新。');
    }
    if (resp.status === 403) {
      throw new Error('权限不足（403）：发起评测需要切换至 SRE_APPROVER 角色并配置对应访问令牌。');
    }
    throw new Error(message);
  }
  return resp.json() as Promise<T>;
}

function evalHeaders(token: string, jsonContent = false): Record<string, string> {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
  };
  if (jsonContent) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}

export async function listEvalRuns(token: string, limit = 20): Promise<EvalRunSummary[]> {
  const resp = await fetch(`/api/v1/eval/runs?limit=${limit}`, {
    headers: evalHeaders(token),
  });
  return parseEvalResponse<EvalRunSummary[]>(resp);
}

export interface ListEvalRunsPagedParams {
  page?: number;
  page_size?: number;
  status?: string;
  q?: string;
  sort_by?: 'created_at' | 'completed_at' | 'name';
  sort_order?: 'asc' | 'desc';
}

export async function listEvalRunsPaged(
  token: string,
  params: ListEvalRunsPagedParams = {}
): Promise<PaginatedResponse<EvalRunSummary>> {
  const qs = new URLSearchParams();
  qs.set('page', String(params.page ?? 1));
  qs.set('page_size', String(params.page_size ?? 10));
  if (params.status) qs.set('status', params.status);
  if (params.q) qs.set('q', params.q);
  if (params.sort_by) qs.set('sort_by', params.sort_by);
  if (params.sort_order) qs.set('sort_order', params.sort_order);
  const resp = await fetch(`/api/v1/eval/runs/paged?${qs.toString()}`, {
    headers: evalHeaders(token),
  });
  return parseEvalResponse<PaginatedResponse<EvalRunSummary>>(resp);
}

export interface ListEvalCasesPagedParams {
  page?: number;
  page_size?: number;
  failure_category?: string;
  sort_by?: 'created_at' | 'overall_score' | 'rule_score' | 'judge_score';
  sort_order?: 'asc' | 'desc';
}

export async function listEvalRunCasesPaged(
  runId: string,
  token: string,
  params: ListEvalCasesPagedParams = {}
): Promise<PaginatedResponse<EvalCaseResult>> {
  const qs = new URLSearchParams();
  qs.set('page', String(params.page ?? 1));
  qs.set('page_size', String(params.page_size ?? 10));
  if (params.failure_category) qs.set('failure_category', params.failure_category);
  if (params.sort_by) qs.set('sort_by', params.sort_by);
  if (params.sort_order) qs.set('sort_order', params.sort_order);
  const resp = await fetch(`/api/v1/eval/runs/${runId}/cases?${qs.toString()}`, {
    headers: evalHeaders(token),
  });
  return parseEvalResponse<PaginatedResponse<EvalCaseResult>>(resp);
}

export async function getEvalRunDetail(runId: string, token: string): Promise<EvalRunDetail> {
  const resp = await fetch(`/api/v1/eval/runs/${runId}`, {
    headers: evalHeaders(token),
  });
  return parseEvalResponse<EvalRunDetail>(resp);
}

export async function createEvalRun(
  payload: CreateEvalRunPayload,
  token: string
): Promise<EvalRunDetail> {
  const resp = await fetch('/api/v1/eval/runs', {
    method: 'POST',
    headers: evalHeaders(token, true),
    body: JSON.stringify(payload),
  });
  return parseEvalResponse<EvalRunDetail>(resp);
}

export async function compareEvalRuns(
  baseRunId: string,
  targetRunId: string,
  token: string
): Promise<EvalCompareResult> {
  const params = new URLSearchParams({
    base_run_id: baseRunId,
    target_run_id: targetRunId,
  });
  const resp = await fetch(`/api/v1/eval/compare?${params.toString()}`, {
    headers: evalHeaders(token),
  });
  return parseEvalResponse<EvalCompareResult>(resp);
}
