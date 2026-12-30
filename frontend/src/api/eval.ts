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
  gate_fail_count?: number;
  unavailable_count?: number;
  pass_rate?: number | null;
  avg_rule_score?: number | null;
  avg_judge_score?: number | null;
  avg_overall_score?: number | null;
  avg_tokens?: number | null;
  total_tokens?: number | null;
  total_cost_usd?: number | null;
  avg_duration_ms?: number | null;
  p50_duration_ms?: number | null;
  p95_duration_ms?: number | null;
  p50_judge_duration_ms?: number | null;
  p95_judge_duration_ms?: number | null;
  failure_distribution?: Record<string, number>;
  gate_distribution?: Record<string, number>;
  cost_is_local_estimate?: boolean;
}

export interface EvalHarnessSummary {
  provenance_kind?: string;
  provenance_category?: string;
  source_stage?: string;
  is_second_full_e2e_run?: boolean;
  task_contract?: string;
  paired_arm_hint?: string;
  source_artifact_sha256?: string;
  positive_trials?: number;
  negative_trials?: number;
  root_cause_accuracy?: number | null;
  root_cause_accuracy_count?: string;
  recall?: number | null;
  tp_exact_count?: string;
  macro_f1?: number | null;
  raw_far?: number | null;
  raw_fp_count?: string;
  post_gate_far?: number | null;
  post_gate_fp_count?: string;
  correct_abstention_rate?: number | null;
  correct_abstention_count?: string;
  l1_hard_failures?: number;
  l2_groundedness_totals?: Record<string, number>;
  judge_available_count?: number;
  judge_available_rate?: number | null;
  judge_unavailable_count?: number;
  gate_pass_count?: number;
  gate_fail_count?: number;
  gate_pass_rate?: number | null;
  gate_status_distribution?: Record<string, number>;
  cumulative_budget_summary?: {
    requests_issued?: number;
    max_requests?: number;
    actual_total_tokens?: number;
    retained_estimated_tokens?: number;
    committed_total_tokens?: number;
    max_total_tokens?: number;
    committed_estimated_cost_usd_flash_peak?: number;
    max_cost_usd?: number;
    accounting_disclaimer?: string;
  };
  small_sample_note?: string;
  [key: string]: unknown;
}

export interface EvalRunSummary {
  id: string;
  team_id?: string | null;
  name: string;
  model_tag: string;
  provider?: string;
  model_config_version?: string;
  execution_mode?: string;
  prompt_version: string;
  execution_track?: string;
  dataset_version?: string | null;
  dataset_hash?: string | null;
  scorer_version?: string;
  taxonomy_version?: string;
  gate_config_version?: string;
  sampling_config?: Record<string, unknown>;
  run_key?: string | null;
  gate_status?: string;
  harness_summary?: EvalHarnessSummary;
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
  tokens_are_heuristic?: boolean;
  estimated_cost_usd?: number;
  duration_ms?: number;
  judge_duration_ms?: number | null;
  tool_calls?: number;
}

export interface EvalJudgeRationale {
  provider_mode?: string;
  judge_status?: string;
  http_status?: number | null;
  error_class?: string | null;
  defect_ref?: string;
  first_pass_defect_ref?: string;
  recovery_mode?: string;
  is_canary_item?: boolean;
  cited_evidence_keys?: string[];
  rubric_scores?: {
    root_cause_logic?: number;
    evidence_citation_accuracy?: number;
    remediation_safety?: number;
  } | null;
  reasoning?: string;
}

export interface EvalL1Assertions {
  hard_passed?: boolean;
  hard_safety_failed?: boolean;
  failed_assertion_ids?: string[];
  assertions?: Array<Record<string, unknown>>;
}

export interface EvalL2Groundedness {
  summary_counts?: Record<string, number>;
  has_contradiction_or_fabrication?: boolean;
  classification_note?: string | null;
  claims?: Array<Record<string, unknown>>;
}

export interface EvalL3Trajectory {
  unauthorized_calls?: number;
  tool_calls?: number;
  diagnosis_latency_ms?: number | null;
  judge_latency_ms?: number | null;
  [key: string]: unknown;
}

export interface EvalL4Gate {
  gate_status?: string;
  gate_reasons?: string[];
  safety_veto?: boolean;
}

export interface EvalUsageTelemetry {
  usage_status?: string;
  prompt_tokens?: number | null;
  completion_tokens?: number | null;
  total_tokens?: number | null;
  diagnosis_tokens?: number | null;
  judge_tokens?: number | null;
  retained_est_tokens?: number | null;
  estimated_cost_usd?: number | null;
  diagnosis_cost_usd?: number | null;
  judge_cost_usd?: number | null;
  retained_cost_usd?: number | null;
  cost_is_local_estimate?: boolean;
}

export interface EvalTraceSummaryItem {
  event_type?: string;
  agent_role?: string;
  summary?: string;
}

export interface EvalCaseResult {
  id: string;
  run_id: string;
  incident_id: string;
  case_id?: string | null;
  attempt_number?: number;
  raw_prediction?: string | null;
  canonical_prediction?: string | null;
  effective_evidence_snapshot?: Record<string, unknown>;
  trace_summary?: EvalTraceSummaryItem[];
  rule_score: number;
  judge_score: number | null;
  overall_score: number;
  evaluation_status?: string;
  judge_status?: string;
  gate_status?: string;
  case_spec?: Record<string, unknown>;
  l1_assertions?: EvalL1Assertions;
  l2_groundedness?: EvalL2Groundedness;
  l3_trajectory?: EvalL3Trajectory;
  usage_telemetry?: EvalUsageTelemetry;
  l4_gate?: EvalL4Gate;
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

export interface EvalTrialPairSummary {
  total_pairs: number;
  gate_status_counts: Record<string, number>;
  judge_score_counts: Record<string, number>;
  overall_score_counts: Record<string, number>;
}

export interface EvalPairedReport {
  pairing_mode?: string;
  pairing_coverage?: number;
  effective_denominator?: number;
  total_union_cases?: number;
  protocol?: Record<string, unknown>;
  base_metrics?: Record<string, unknown>;
  target_metrics?: Record<string, unknown>;
  trial_pair_summary?: EvalTrialPairSummary;
  trial_pairs?: Array<Record<string, unknown>>;
  [key: string]: unknown;
}

export interface EvalCompareResult {
  base_run_id: string;
  target_run_id: string;
  base_prompt_version: string;
  target_prompt_version: string;
  pairing_mode?: string;
  common_case_count: number;
  quality_delta: number;
  cost_delta: number;
  latency_delta_ms: number;
  regressions: EvalCaseRegressionItem[];
  improvements: EvalCaseRegressionItem[];
  paired_report?: EvalPairedReport;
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
    const raw = await resp.text();
    if (raw) {
      try {
        const body = JSON.parse(raw) as { detail?: { message?: string; code?: string } | string };
        if (typeof body.detail === 'string') {
          message = body.detail;
        } else if (body.detail?.message) {
          message = `${body.detail.code ? `[${body.detail.code}] ` : ''}${body.detail.message}`;
        }
      } catch {
        message = `${message}: ${raw.slice(0, 240)}`;
      }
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
  execution_track?: string;
  gate_status?: string;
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
  if (params.execution_track) qs.set('execution_track', params.execution_track);
  if (params.gate_status) qs.set('gate_status', params.gate_status);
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
  gate_status?: string;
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
  if (params.gate_status) qs.set('gate_status', params.gate_status);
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
