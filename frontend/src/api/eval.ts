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
      throw new Error(`未认证 (401)：请确认控制台已携带有效 Bearer Token。(${message})`);
    }
    if (resp.status === 403) {
      throw new Error(`权限不足 (403)：发起评测需要切换至 SRE_APPROVER 角色。(${message})`);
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
