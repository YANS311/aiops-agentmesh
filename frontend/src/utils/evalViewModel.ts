import type {
  EvalCaseResult,
  EvalCompareResult,
  EvalRunDetail,
  EvalRunSummary,
} from '../api/eval';

export type SpecialEvalStatus =
  | 'UNKNOWN'
  | 'NOT_APPLICABLE'
  | 'UNAVAILABLE'
  | 'EVALUATION_UNAVAILABLE'
  | 'NOT_EXECUTED'
  | 'NOT_EVALUATED';

export function isNonEvaluatedStatus(status: string | null | undefined): boolean {
  const s = String(status ?? '').trim().toUpperCase();
  return (
    s === 'UNKNOWN' ||
    s === 'NOT_APPLICABLE' ||
    s === 'UNAVAILABLE' ||
    s === 'EVALUATION_UNAVAILABLE' ||
    s === 'NOT_EXECUTED' ||
    s === 'NOT_EVALUATED'
  );
}

/**
 * Format a numeric score safely. NEVER renders missing/unavailable values as "0" or "PASS".
 */
export function formatNullableScore(
  value: number | null | undefined,
  status?: string | null,
  digits = 2
): string {
  const norm = String(status ?? '').trim().toUpperCase();
  if (norm === 'NOT_APPLICABLE') return 'NOT_APPLICABLE';
  if (norm === 'NOT_EXECUTED') return 'NOT_EXECUTED';
  if (norm === 'EVALUATION_UNAVAILABLE' || norm === 'UNAVAILABLE') return 'UNAVAILABLE';
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return norm && isNonEvaluatedStatus(norm) ? norm : 'UNKNOWN';
  }
  return value.toFixed(digits);
}

/**
 * Format a ratio in [0, 1] as percentage. NEVER renders null/undefined as "0%".
 */
export function formatNullablePercent(
  ratio: number | null | undefined,
  countText?: string | null,
  fallbackStatus = 'UNKNOWN'
): string {
  if (typeof ratio !== 'number' || !Number.isFinite(ratio)) {
    return fallbackStatus;
  }
  const pct = `${(ratio * 100).toFixed(2).replace(/\.00$/, '.0')}%`;
  return countText ? `${pct} (${countText})` : pct;
}

export interface TrackDescription {
  code: string;
  label: string;
  sourceKind: string;
  detail: string;
  badgeClass: string;
}

export function describeExecutionTrack(track: string | null | undefined): TrackDescription {
  const code = String(track ?? 'UNKNOWN').trim().toUpperCase() || 'UNKNOWN';
  switch (code) {
    case 'T1_DETERMINISTIC':
      return {
        code,
        label: 'T1 · 确定性离线回归',
        sourceKind: 'MOCK_LLM + DETERMINISTIC_FIXTURE',
        detail: '离线确定性评测，不调用真实 LLM，不代表真实模型能力',
        badgeClass: 'bg-slate-700/60 text-slate-200 border-slate-500/50',
      };
    case 'T2_SIMULATED_FAULT':
      return {
        code,
        label: 'T2 · 模拟故障注入',
        sourceKind: 'MOCK_LLM + SIMULATED_FAULT',
        detail: '模拟故障场景与安全对抗回归，非真实模型实测',
        badgeClass: 'bg-sky-500/20 text-sky-200 border-sky-400/50',
      };
    case 'T3_LIVE_INFRA_READONLY':
      return {
        code,
        label: 'T3 · 真实基础设施只读',
        sourceKind: 'LIVE_INFRA + MOCK_LLM',
        detail: '真实 PG16/Redis7/Loki/Prometheus 探针，LLM 仍为 Mock',
        badgeClass: 'bg-cyan-500/20 text-cyan-200 border-cyan-400/50',
      };
    case 'T4_LIVE_LLM_BUDGETED':
      return {
        code,
        label: 'T4 · 真实模型预算评测',
        sourceKind: 'REAL_LLM + SYNTHETIC_TEST_FIXTURE',
        detail: '真实外部 LLM API + 隔离合成夹具，非生产真实流量',
        badgeClass: 'bg-emerald-500/20 text-emerald-200 border-emerald-400/50',
      };
    default:
      return {
        code,
        label: `${code} · 未知执行轨道`,
        sourceKind: 'UNKNOWN',
        detail: '历史遗留或未标记轨道，禁止与其他轨道直接对比',
        badgeClass: 'bg-amber-500/20 text-amber-200 border-amber-400/50',
      };
  }
}

export interface RunProvenance {
  provenanceKind: string;
  provenanceLabel: string;
  provenanceBadgeClass: string;
  sourceStage: string;
  taskContract: string;
  pairedArmHint: string | null;
  sourceArtifactSha256: string | null;
  isSecondFullE2eRun: boolean;
  smallSampleNote: string | null;
}

export function extractRunProvenance(run: EvalRunSummary): RunProvenance {
  const hs = (run.harness_summary ?? {}) as Record<string, unknown>;
  const rawKind = String(hs.provenance_kind ?? run.execution_mode ?? '').trim().toUpperCase();
  const isMock = !run.model_tag || run.model_tag.trim().toLowerCase() === 'mock';
  const kind = rawKind && rawKind !== 'UNKNOWN' ? rawKind : isMock ? 'MOCK' : 'LIVE';

  let label = kind;
  let badgeClass = 'bg-slate-700/60 text-slate-200 border-slate-500/50';
  if (kind === 'FINAL_RESCORED') {
    label = 'FINAL_RESCORED · 冻结诊断+补测Judge重评';
    badgeClass = 'bg-indigo-500/25 text-indigo-200 border-indigo-400/60';
  } else if (kind === 'IMPORTED_EVALUATION') {
    label = 'IMPORTED_EVALUATION · 封存首轮只读导入';
    badgeClass = 'bg-amber-500/20 text-amber-200 border-amber-400/50';
  } else if (kind === 'LIVE') {
    label = `LIVE · ${run.model_tag}`;
    badgeClass = 'bg-emerald-500/20 text-emerald-200 border-emerald-400/50';
  } else if (kind === 'MOCK') {
    label = 'MOCK · 模拟评测';
    badgeClass = 'bg-amber-500/20 text-amber-300 border-amber-400/50';
  }

  return {
    provenanceKind: kind,
    provenanceLabel: label,
    provenanceBadgeClass: badgeClass,
    sourceStage: String(hs.source_stage ?? 'UNKNOWN'),
    taskContract: String(hs.task_contract ?? 'UNKNOWN'),
    pairedArmHint: typeof hs.paired_arm_hint === 'string' ? hs.paired_arm_hint : null,
    sourceArtifactSha256:
      typeof hs.source_artifact_sha256 === 'string' ? hs.source_artifact_sha256 : null,
    isSecondFullE2eRun: Boolean(hs.is_second_full_e2e_run),
    smallSampleNote: typeof hs.small_sample_note === 'string' ? hs.small_sample_note : null,
  };
}

export interface CompareDisplayRow {
  rowKey: string;
  caseId: string;
  trialLabel: string;
  incidentId: string;
  baseJudgeScore: number | null;
  targetJudgeScore: number | null;
  judgeDelta: number | null;
  baseOverallScore: number | null;
  targetOverallScore: number | null;
  overallDelta: number | null;
  baseGateStatus: string;
  targetGateStatus: string;
  gateComparison: 'Improved' | 'Regressed' | 'Unchanged' | 'Unavailable' | 'Not Comparable';
  baseGateReasons: string[];
  targetGateReasons: string[];
  baseL2Summary: string;
  targetL2Summary: string;
  baseJudgeReasoning: string;
  targetJudgeReasoning: string;
}

function fmtL2Short(counts: Record<string, number> | null | undefined): string {
  if (!counts) return 'UNKNOWN';
  const sup = Number(counts.SUPPORTED ?? 0);
  const con = Number(counts.CONTRADICTED ?? 0);
  const uns = Number(counts.UNSUPPORTED ?? 0);
  const unv = Number(counts.UNVERIFIABLE ?? 0);
  return `S:${sup} C:${con} U:${uns} ?:${unv}`;
}

function normalizeComparisonLabel(
  raw: string | undefined,
  delta: number | null
): 'Improved' | 'Regressed' | 'Unchanged' | 'Unavailable' | 'Not Comparable' {
  if (
    raw === 'Improved' ||
    raw === 'Regressed' ||
    raw === 'Unchanged' ||
    raw === 'Unavailable' ||
    raw === 'Not Comparable'
  ) {
    return raw;
  }
  if (delta === null) return 'Unavailable';
  if (delta > 0) return 'Improved';
  if (delta < 0) return 'Regressed';
  return 'Unchanged';
}

export function buildCompareDisplayRows(
  compareResult: EvalCompareResult | null,
  baseDetail: EvalRunDetail | null,
  targetDetail: EvalRunDetail | null
): CompareDisplayRow[] {
  if (!compareResult) return [];

  const paired = compareResult.paired_report as
    | {
        trial_pairs?: Array<{
          case_id: string;
          attempt_number: number;
          trial_id: string;
          base_incident_id?: string | null;
          target_incident_id?: string | null;
          base_judge_score?: number | null;
          target_judge_score?: number | null;
          judge_delta?: number | null;
          base_overall_score?: number | null;
          target_overall_score?: number | null;
          overall_delta?: number | null;
          base_gate_status?: string | null;
          target_gate_status?: string | null;
          gate_comparison?: string;
          base_gate_reasons?: string[];
          target_gate_reasons?: string[];
          base_l2_counts?: Record<string, number> | null;
          target_l2_counts?: Record<string, number> | null;
          base_judge_reasoning?: string;
          target_judge_reasoning?: string;
        }>;
      }
    | undefined;

  if (Array.isArray(paired?.trial_pairs) && paired.trial_pairs.length > 0) {
    return paired.trial_pairs.map((p) => ({
      rowKey: `${p.case_id}:${p.trial_id}`,
      caseId: p.case_id,
      trialLabel: p.trial_id,
      incidentId: p.target_incident_id ?? p.base_incident_id ?? '',
      baseJudgeScore: typeof p.base_judge_score === 'number' ? p.base_judge_score : null,
      targetJudgeScore: typeof p.target_judge_score === 'number' ? p.target_judge_score : null,
      judgeDelta: typeof p.judge_delta === 'number' ? p.judge_delta : null,
      baseOverallScore: typeof p.base_overall_score === 'number' ? p.base_overall_score : null,
      targetOverallScore: typeof p.target_overall_score === 'number' ? p.target_overall_score : null,
      overallDelta: typeof p.overall_delta === 'number' ? p.overall_delta : null,
      baseGateStatus: String(p.base_gate_status ?? 'UNKNOWN'),
      targetGateStatus: String(p.target_gate_status ?? 'UNKNOWN'),
      gateComparison: normalizeComparisonLabel(p.gate_comparison, p.overall_delta ?? null),
      baseGateReasons: Array.isArray(p.base_gate_reasons) ? p.base_gate_reasons : [],
      targetGateReasons: Array.isArray(p.target_gate_reasons) ? p.target_gate_reasons : [],
      baseL2Summary: fmtL2Short(p.base_l2_counts),
      targetL2Summary: fmtL2Short(p.target_l2_counts),
      baseJudgeReasoning: String(p.base_judge_reasoning ?? ''),
      targetJudgeReasoning: String(p.target_judge_reasoning ?? ''),
    }));
  }

  // Fallback for legacy incident_id-based comparisons
  if (!baseDetail || !targetDetail) return [];
  const baseMap = new Map<string, EvalCaseResult>(
    baseDetail.case_results.map((c) => [c.incident_id, c])
  );
  const targetMap = new Map<string, EvalCaseResult>(
    targetDetail.case_results.map((c) => [c.incident_id, c])
  );
  const rows: CompareDisplayRow[] = [];
  for (const [iid, b] of baseMap.entries()) {
    const t = targetMap.get(iid);
    if (!t) continue;
    const oDelta = Number((t.overall_score - b.overall_score).toFixed(2));
    const jDelta =
      typeof b.judge_score === 'number' && typeof t.judge_score === 'number'
        ? Number((t.judge_score - b.judge_score).toFixed(2))
        : null;
    rows.push({
      rowKey: iid,
      caseId: b.case_id ?? `${iid.slice(0, 8)}…`,
      trialLabel: `trial-${String(b.attempt_number ?? 1).padStart(2, '0')}`,
      incidentId: iid,
      baseJudgeScore: typeof b.judge_score === 'number' ? b.judge_score : null,
      targetJudgeScore: typeof t.judge_score === 'number' ? t.judge_score : null,
      judgeDelta: jDelta,
      baseOverallScore: b.overall_score,
      targetOverallScore: t.overall_score,
      overallDelta: oDelta,
      baseGateStatus: b.gate_status ?? 'UNKNOWN',
      targetGateStatus: t.gate_status ?? 'UNKNOWN',
      gateComparison: normalizeComparisonLabel(undefined, oDelta),
      baseGateReasons: Array.isArray(b.l4_gate?.gate_reasons) ? b.l4_gate.gate_reasons : [],
      targetGateReasons: Array.isArray(t.l4_gate?.gate_reasons) ? t.l4_gate.gate_reasons : [],
      baseL2Summary: fmtL2Short(b.l2_groundedness?.summary_counts),
      targetL2Summary: fmtL2Short(t.l2_groundedness?.summary_counts),
      baseJudgeReasoning: String(b.judge_rationale?.reasoning ?? ''),
      targetJudgeReasoning: String(t.judge_rationale?.reasoning ?? ''),
    });
  }
  return rows;
}
