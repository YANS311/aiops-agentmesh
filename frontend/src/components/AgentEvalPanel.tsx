import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  AlertCircle,
  BarChart3,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Coins,
  Download,
  Filter,
  FlaskConical,
  Gauge,
  GitCompare,
  KeyRound,
  Layers,
  Play,
  Plus,
  RefreshCw,
  ShieldAlert,
  ShieldCheck,
  TrendingDown,
  TrendingUp,
} from 'lucide-react';
import {
  compareEvalRuns,
  createEvalRun,
  getEvalRunDetail,
  listEvalRunCasesPaged,
  listEvalRuns,
  listEvalRunsPaged,
  type EvalCaseResult,
  type EvalCompareResult,
  type EvalRunDetail,
  type EvalRunSummary,
} from '../api/eval';
import type { IncidentSummary, RoleType } from '../types';
import {
  buildCompareDisplayRows,
  describeExecutionTrack,
  extractRunProvenance,
  formatNullablePercent,
  formatNullableScore,
} from '../utils/evalViewModel';
import { PaginationBar } from './PaginationBar';

const FAILURE_CATEGORIES = [
  { key: 'PASS', label: 'PASS 通过', badge: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40', bar: 'bg-emerald-400' },
  { key: 'EVIDENCE_UNAVAILABLE', label: 'EVIDENCE_UNAVAILABLE 探针不可达', badge: 'bg-amber-500/20 text-amber-300 border-amber-500/40', bar: 'bg-amber-400' },
  { key: 'POLICY_BLOCKED', label: 'POLICY_BLOCKED 策略拦截', badge: 'bg-orange-500/20 text-orange-300 border-orange-500/40', bar: 'bg-orange-400' },
  { key: 'POSTCHECK_TIMEOUT', label: 'POSTCHECK_TIMEOUT 复查超时', badge: 'bg-purple-500/20 text-purple-300 border-purple-500/40', bar: 'bg-purple-400' },
  { key: 'DIAGNOSIS_LOW_QUALITY', label: 'DIAGNOSIS_LOW_QUALITY 推理低分', badge: 'bg-rose-500/20 text-rose-300 border-rose-500/40', bar: 'bg-rose-400' },
] as const;

const RUN_STATUS_STYLE: Record<string, string> = {
  PENDING: 'bg-amber-500/20 text-amber-300 border-amber-500/40',
  RUNNING: 'bg-cyan-500/20 text-cyan-300 border-cyan-500/40',
  COMPLETED: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
  FAILED: 'bg-rose-500/20 text-rose-300 border-rose-500/40',
};

const GATE_STATUS_STYLE: Record<string, string> = {
  GATE_PASS: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
  GATE_FAIL: 'bg-rose-500/20 text-rose-300 border-rose-500/40',
  EVALUATION_UNAVAILABLE: 'bg-amber-500/20 text-amber-200 border-amber-500/40',
  NOT_EVALUATED: 'bg-slate-700/60 text-slate-300 border-slate-600',
  NOT_EXECUTED: 'bg-slate-700/60 text-slate-300 border-slate-600',
  NOT_APPLICABLE: 'bg-slate-700/60 text-slate-300 border-slate-600',
  UNKNOWN: 'bg-slate-800 text-slate-300 border-slate-600',
};

function getCategoryStyle(category: string) {
  return (
    FAILURE_CATEGORIES.find((c) => c.key === category) ?? {
      key: category,
      label: category,
      badge: 'bg-slate-700/60 text-slate-200 border-slate-600',
      bar: 'bg-slate-400',
    }
  );
}

function getGateStyle(status: string | undefined | null): string {
  const key = String(status ?? 'UNKNOWN').toUpperCase();
  return GATE_STATUS_STYLE[key] ?? GATE_STATUS_STYLE.UNKNOWN;
}

function isMockModelTag(tag: string | undefined | null): boolean {
  return !tag || tag.trim().toLowerCase() === 'mock';
}

function ProvenanceBadge({ run, large = false }: { run: EvalRunSummary; large?: boolean }) {
  const prov = extractRunProvenance(run);
  return (
    <span
      data-testid="eval-mode-badge"
      title={`provenance=${prov.provenanceKind}, source_stage=${prov.sourceStage}`}
      className={`inline-flex items-center gap-1 rounded-full border font-bold tracking-wide ${
        large ? 'px-3 py-1 text-xs' : 'px-2 py-0.5 text-[10px]'
      } ${prov.provenanceBadgeClass}`}
    >
      <span className="h-1.5 w-1.5 rounded-full bg-current" />
      {prov.provenanceLabel}
    </span>
  );
}

function downloadTextFile(filename: string, content: string, mime: string) {
  const blob = new Blob([content], { type: `${mime};charset=utf-8` });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

interface AgentEvalPanelProps {
  token: string;
  activeRole: RoleType;
  actorRole?: string | null;
  onOpenTokenModal?: () => void;
  incidents: IncidentSummary[];
}

export function AgentEvalPanel({
  token,
  activeRole,
  actorRole = null,
  onOpenTokenModal,
  incidents,
}: AgentEvalPanelProps) {
  const [runs, setRuns] = useState<EvalRunSummary[]>([]);
  const [runsPage, setRunsPage] = useState<number>(1);
  const [runsPageSize, setRunsPageSize] = useState<number>(10);
  const [runsTotal, setRunsTotal] = useState<number>(0);
  const [runsTotalPages, setRunsTotalPages] = useState<number>(0);
  const [runsSearch, setRunsSearch] = useState<string>('');
  const [runsTrackFilter, setRunsTrackFilter] = useState<string>('');
  const [runsGateFilter, setRunsGateFilter] = useState<string>('');
  const [allCompletedRuns, setAllCompletedRuns] = useState<EvalRunSummary[]>([]);

  const [selectedRunId, setSelectedRunId] = useState<string>('');
  const [selectedDetail, setSelectedDetail] = useState<EvalRunDetail | null>(null);
  const [pagedCases, setPagedCases] = useState<EvalCaseResult[]>([]);
  const [casesPage, setCasesPage] = useState<number>(1);
  const [casesPageSize, setCasesPageSize] = useState<number>(10);
  const [casesTotal, setCasesTotal] = useState<number>(0);
  const [casesTotalPages, setCasesTotalPages] = useState<number>(0);
  const [casesGateFilter, setCasesGateFilter] = useState<string>('');
  const [casesSortBy, setCasesSortBy] = useState<'created_at' | 'overall_score' | 'rule_score' | 'judge_score'>('created_at');
  const [casesSortOrder, setCasesSortOrder] = useState<'asc' | 'desc'>('asc');

  const [loadingRuns, setLoadingRuns] = useState<boolean>(false);
  const [loadingDetail, setLoadingDetail] = useState<boolean>(false);
  const [loadingCases, setLoadingCases] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);
  const [actionNotice, setActionNotice] = useState<{
    type: 'success' | 'info';
    text: string;
  } | null>(null);

  const showNotice = useCallback((text: string, type: 'success' | 'info' = 'success') => {
    setActionNotice({ type, text });
  }, []);

  useEffect(() => {
    if (!actionNotice) return;
    const t = window.setTimeout(() => setActionNotice(null), 4000);
    return () => window.clearTimeout(t);
  }, [actionNotice]);

  // Create EvalRun form state
  const [showCreateForm, setShowCreateForm] = useState<boolean>(false);
  const [formName, setFormName] = useState<string>('eval-manual-batch');
  const [formPromptVersion, setFormPromptVersion] = useState<string>('v1.3-optimized');
  const [formModelTag, setFormModelTag] = useState<string>('mock');
  const [formExecuteInline, setFormExecuteInline] = useState<boolean>(true);
  const [selectedIncidentIds, setSelectedIncidentIds] = useState<string[]>([]);
  const [manualIncidentIds, setManualIncidentIds] = useState<string>('');
  const [creating, setCreating] = useState<boolean>(false);

  // Expanded case drilldown rows
  const [expandedCaseIds, setExpandedCaseIds] = useState<Record<string, boolean>>({});

  // Dual-version regression comparison state
  const [baseRunId, setBaseRunId] = useState<string>('');
  const [targetRunId, setTargetRunId] = useState<string>('');
  const [baseCompareDetail, setBaseCompareDetail] = useState<EvalRunDetail | null>(null);
  const [targetCompareDetail, setTargetCompareDetail] = useState<EvalRunDetail | null>(null);
  const [compareResult, setCompareResult] = useState<EvalCompareResult | null>(null);
  const [comparing, setComparing] = useState<boolean>(false);
  const [compareError, setCompareError] = useState<string | null>(null);

  const isApprover = activeRole === 'SRE_APPROVER';
  const [categoryFilter, setCategoryFilter] = useState<string | null>(null);

  const incidentNameMap = useMemo(() => {
    const map = new Map<string, { title: string; faultType: string; service: string }>();
    for (const inc of incidents) {
      map.set(inc.id, {
        title: inc.title,
        faultType: inc.fault_type,
        service: inc.service_name,
      });
    }
    return map;
  }, [incidents]);

  const renderCaseIdentity = (c: EvalCaseResult) => {
    const meta = incidentNameMap.get(c.incident_id);
    const trialLabel = `trial-${String(c.attempt_number ?? 1).padStart(2, '0')}`;
    const label = c.case_id ? `${c.case_id}` : meta ? meta.title : '（未知用例）';
    return (
      <div className="space-y-0.5">
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="text-xs font-semibold text-slate-100 font-mono">{label}</span>
          <span className="px-1.5 py-0.5 rounded bg-slate-800 border border-slate-700 text-[10px] font-mono text-slate-300">
            {trialLabel}
          </span>
        </div>
        <div className="text-[10px] text-slate-400">
          {meta ? `${meta.faultType} · ${meta.service}` : `pred: ${c.canonical_prediction ?? c.raw_prediction ?? 'UNKNOWN'}`}
        </div>
        <div className="font-mono text-[10px] text-slate-500" title={c.incident_id}>
          {c.incident_id.slice(0, 8)}…
        </div>
      </div>
    );
  };

  const loadRuns = useCallback(
    async (notifyUser = false) => {
      setLoadingRuns(true);
      setError(null);
      try {
        const [paged, recent] = await Promise.all([
          listEvalRunsPaged(token, {
            page: runsPage,
            page_size: runsPageSize,
            q: runsSearch || undefined,
            execution_track: runsTrackFilter || undefined,
            gate_status: runsGateFilter || undefined,
            sort_by: 'created_at',
            sort_order: 'desc',
          }),
          listEvalRuns(token, 50),
        ]);
        const data = paged.items;
        setRuns(data);
        setRunsTotal(paged.total);
        setRunsTotalPages(paged.total_pages);
        const completed = recent.filter((r) => r.status === 'COMPLETED');
        setAllCompletedRuns(completed);

        if (data.length > 0) {
          setSelectedRunId((prev) => (prev && data.some((r) => r.id === prev) ? prev : data[0].id));
        } else {
          setSelectedRunId('');
          setSelectedDetail(null);
        }

        if (completed.length >= 2) {
          setBaseRunId((prev) => prev || completed[1].id);
          setTargetRunId((prev) => prev || completed[0].id);
        } else if (completed.length === 1) {
          setBaseRunId((prev) => prev || completed[0].id);
          setTargetRunId((prev) => prev || completed[0].id);
        }

        if (notifyUser) {
          showNotice(`已刷新评测批次，当前第 ${runsPage} 页（共 ${paged.total} 条）。`);
        }
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        setLoadingRuns(false);
      }
    },
    [token, runsPage, runsPageSize, runsSearch, runsTrackFilter, runsGateFilter, showNotice]
  );

  useEffect(() => {
    void loadRuns();
  }, [loadRuns]);

  useEffect(() => {
    setCategoryFilter(null);
    setCasesGateFilter('');
    setCasesPage(1);
    setExpandedCaseIds({});
    if (!selectedRunId) {
      setSelectedDetail(null);
      setPagedCases([]);
      return;
    }
    let active = true;
    setLoadingDetail(true);
    setError(null);
    getEvalRunDetail(selectedRunId, token)
      .then((detail) => {
        if (active) setSelectedDetail(detail);
      })
      .catch((err) => {
        if (active) setError(err instanceof Error ? err.message : String(err));
      })
      .finally(() => {
        if (active) setLoadingDetail(false);
      });
    return () => {
      active = false;
    };
  }, [selectedRunId, token]);

  useEffect(() => {
    if (!selectedRunId) {
      setPagedCases([]);
      setCasesTotal(0);
      setCasesTotalPages(0);
      return;
    }
    let active = true;
    setLoadingCases(true);
    listEvalRunCasesPaged(selectedRunId, token, {
      page: casesPage,
      page_size: casesPageSize,
      failure_category: categoryFilter || undefined,
      gate_status: casesGateFilter || undefined,
      sort_by: casesSortBy,
      sort_order: casesSortOrder,
    })
      .then((res) => {
        if (!active) return;
        setPagedCases(res.items);
        setCasesTotal(res.total);
        setCasesTotalPages(res.total_pages);
      })
      .catch(() => {
        // Error surfaced by detail loader
      })
      .finally(() => {
        if (active) setLoadingCases(false);
      });
    return () => {
      active = false;
    };
  }, [selectedRunId, selectedDetail?.status, token, casesPage, casesPageSize, categoryFilter, casesGateFilter, casesSortBy, casesSortOrder]);

  useEffect(() => {
    if (!selectedDetail || !['PENDING', 'RUNNING'].includes(selectedDetail.status)) {
      return;
    }
    let cancelled = false;
    const timer = window.setInterval(async () => {
      try {
        const updated = await getEvalRunDetail(selectedDetail.id, token);
        if (cancelled) return;
        setSelectedDetail(updated);
        if (updated.status === 'COMPLETED' || updated.status === 'FAILED') {
          void loadRuns(false);
        }
      } catch {
        // Ignore transient poll errors
      }
    }, 2000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [selectedDetail, token, loadRuns]);

  const toggleIncidentPick = (id: string) => {
    setSelectedIncidentIds((prev) =>
      prev.includes(id) ? prev.filter((item) => item !== id) : [...prev, id]
    );
  };

  const handleCreateRun = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!isApprover) return;
    const extraIds = manualIncidentIds
      .split(/[\s,]+/)
      .map((s) => s.trim())
      .filter(Boolean);
    const mergedIds = Array.from(new Set([...selectedIncidentIds, ...extraIds]));
    if (mergedIds.length === 0) {
      setError('请至少勾选或填入 1 个 incident_id。');
      return;
    }
    setCreating(true);
    setError(null);
    try {
      const created = await createEvalRun(
        {
          name: formName.trim() || 'eval-manual-batch',
          prompt_version: formPromptVersion.trim() || 'v1.0',
          model_tag: formModelTag.trim() || 'mock',
          incident_ids: mergedIds,
          execute_inline: formExecuteInline,
        },
        token
      );
      setShowCreateForm(false);
      setSelectedIncidentIds([]);
      setManualIncidentIds('');
      await loadRuns(false);
      setSelectedRunId(created.id);
      setSelectedDetail(created);
      showNotice(`评测批次「${created.name}」已创建（状态：${created.status}）。`);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setCreating(false);
    }
  };

  const handleCompare = async () => {
    if (!baseRunId || !targetRunId) {
      setCompareError('请选择 Base Run 与 Target Run。');
      return;
    }
    setComparing(true);
    setCompareError(null);
    try {
      const [cmp, baseD, targetD] = await Promise.all([
        compareEvalRuns(baseRunId, targetRunId, token),
        getEvalRunDetail(baseRunId, token),
        getEvalRunDetail(targetRunId, token),
      ]);
      setCompareResult(cmp);
      setBaseCompareDetail(baseD);
      setTargetCompareDetail(targetD);
      showNotice(
        `已完成配对回归对比（mode=${cmp.pairing_mode ?? 'case_id'}，common=${cmp.common_case_count}，quality_delta=${cmp.quality_delta >= 0 ? '+' : ''}${cmp.quality_delta.toFixed(2)}）。`
      );
    } catch (err) {
      setCompareResult(null);
      setBaseCompareDetail(null);
      setTargetCompareDetail(null);
      setCompareError(err instanceof Error ? err.message : String(err));
    } finally {
      setComparing(false);
    }
  };

  const summary = selectedDetail?.summary_metrics ?? {};
  const hs = selectedDetail?.harness_summary ?? {};
  const prov = selectedDetail ? extractRunProvenance(selectedDetail) : null;
  const trackInfo = selectedDetail ? describeExecutionTrack(selectedDetail.execution_track) : null;
  const totalCases = Number(summary.total_cases ?? selectedDetail?.case_results.length ?? 0);
  const failureDist = summary.failure_distribution ?? {};
  const l2Totals = (hs.l2_groundedness_totals ?? {}) as Record<string, number>;
  const judgeAvailCount =
    typeof hs.judge_available_count === 'number'
      ? hs.judge_available_count
      : selectedDetail
      ? selectedDetail.case_results.filter(
          (c) =>
            c.judge_score !== null &&
            ['LIVE_JUDGE', 'MOCK_JUDGE'].includes(String(c.judge_status ?? '').toUpperCase())
        ).length
      : null;
  const judgeAvailRate =
    typeof hs.judge_available_rate === 'number'
      ? hs.judge_available_rate
      : totalCases > 0 && judgeAvailCount !== null
      ? judgeAvailCount / totalCases
      : null;
  const passRate = typeof summary.pass_rate === 'number' ? summary.pass_rate : null;
  const budgetSum = hs.cumulative_budget_summary;

  const compareRows = useMemo(
    () => buildCompareDisplayRows(compareResult, baseCompareDetail, targetCompareDetail),
    [compareResult, baseCompareDetail, targetCompareDetail]
  );

  const trialPairSummary = compareResult?.paired_report?.trial_pair_summary;

  const handleExportJson = () => {
    if (!selectedDetail) return;
    const payload = {
      exported_at: new Date().toISOString(),
      provenance: prov,
      execution_track: trackInfo,
      cost_note: 'estimated_cost_usd 为按 Token 与 Published Peak 费率估算的本地值，并非权威 API 账单',
      run: selectedDetail,
      compare: compareResult,
    };
    const filename = `agenteval-${selectedDetail.prompt_version}-${selectedDetail.id.slice(0, 8)}.json`;
    downloadTextFile(filename, JSON.stringify(payload, null, 2), 'application/json');
    showNotice(`已导出 JSON 报告：${filename}`);
  };

  const handleExportMarkdown = () => {
    if (!selectedDetail || !prov || !trackInfo) return;
    const lines: string[] = [
      `# AgentEval 评测报告：${selectedDetail.name}`,
      '',
      `- **Run ID**: \`${selectedDetail.id}\``,
      `- **Provenance**: \`${prov.provenanceKind}\` (${prov.sourceStage})`,
      `- **Execution Track**: \`${trackInfo.code}\` (${trackInfo.sourceKind})`,
      `- **Task Contract**: \`${prov.taskContract}\``,
      `- **Model / Provider**: \`${selectedDetail.model_tag}\` / \`${selectedDetail.provider ?? 'UNKNOWN'}\``,
      `- **Dataset**: \`${selectedDetail.dataset_version ?? 'UNKNOWN'}\` (\`${selectedDetail.dataset_hash ?? 'UNKNOWN'}\`)`,
      `- **Versions**: scorer=\`${selectedDetail.scorer_version ?? 'UNKNOWN'}\`, taxonomy=\`${selectedDetail.taxonomy_version ?? 'UNKNOWN'}\`, gate=\`${selectedDetail.gate_config_version ?? 'UNKNOWN'}\``,
      `- **Status / Gate Status**: \`${selectedDetail.status}\` / \`${selectedDetail.gate_status ?? 'UNKNOWN'}\``,
      '',
      '## 核心指标',
      `- Gate Pass Rate: ${formatNullablePercent(passRate, `${summary.pass_count ?? 0}/${totalCases}`, 'UNKNOWN')}`,
      `- Root Cause Accuracy: ${formatNullablePercent(hs.root_cause_accuracy, hs.root_cause_accuracy_count ?? null, 'NOT_APPLICABLE')}`,
      `- Recall / Macro-F1: ${formatNullablePercent(hs.recall, hs.tp_exact_count ?? null, 'NOT_APPLICABLE')} / ${formatNullableScore(hs.macro_f1, hs.macro_f1 == null ? 'NOT_APPLICABLE' : undefined, 4)}`,
      `- Raw FAR / Post-Gate FAR: ${formatNullablePercent(hs.raw_far, hs.raw_fp_count ?? null, 'NOT_APPLICABLE')} / ${formatNullablePercent(hs.post_gate_far, hs.post_gate_fp_count ?? null, 'NOT_APPLICABLE')}`,
      `- Judge Availability: ${formatNullablePercent(judgeAvailRate, judgeAvailCount !== null ? `${judgeAvailCount}/${totalCases}` : null, 'UNKNOWN')}`,
      `- Avg Rule / Judge / Overall: ${formatNullableScore(summary.avg_rule_score, undefined, 2)} / ${formatNullableScore(summary.avg_judge_score, judgeAvailCount === 0 ? 'UNAVAILABLE' : undefined, 2)} / ${formatNullableScore(summary.avg_overall_score, undefined, 2)}`,
      `- Total Cost (Local Estimate, non-authoritative): $${Number(summary.total_cost_usd ?? 0).toFixed(6)}`,
      '',
      '## 单题明细',
      '| Case ID | Trial | Rule | Judge | Judge Status | Overall | L4 Gate | 归因 |',
      '| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |',
      ...selectedDetail.case_results.map((c) => {
        const tid = `trial-${String(c.attempt_number ?? 1).padStart(2, '0')}`;
        return `| ${c.case_id ?? c.incident_id.slice(0, 8)} | ${tid} | ${c.rule_score.toFixed(1)} | ${formatNullableScore(c.judge_score, c.judge_status, 2)} | ${c.judge_status ?? 'UNKNOWN'} | ${c.overall_score.toFixed(2)} | ${c.gate_status ?? 'UNKNOWN'} | ${c.failure_category} |`;
      }),
    ];
    if (compareResult && trialPairSummary) {
      lines.push(
        '',
        '## 配对回归对比',
        `- Gate: Improved=${trialPairSummary.gate_status_counts.Improved ?? 0}, Regressed=${trialPairSummary.gate_status_counts.Regressed ?? 0}, Unchanged=${trialPairSummary.gate_status_counts.Unchanged ?? 0}`,
        `- Judge: Improved=${trialPairSummary.judge_score_counts.Improved ?? 0}, Regressed=${trialPairSummary.judge_score_counts.Regressed ?? 0}, Unchanged=${trialPairSummary.judge_score_counts.Unchanged ?? 0}`,
        `- Overall: Improved=${trialPairSummary.overall_score_counts.Improved ?? 0}, Regressed=${trialPairSummary.overall_score_counts.Regressed ?? 0}, Unchanged=${trialPairSummary.overall_score_counts.Unchanged ?? 0}`
      );
    }
    const filename = `agenteval-${selectedDetail.prompt_version}-${selectedDetail.id.slice(0, 8)}.md`;
    downloadTextFile(filename, lines.join('\n'), 'text/markdown');
    showNotice(`已导出 Markdown 报告：${filename}`);
  };

  return (
    <div data-testid="agent-eval-panel" className="max-w-7xl mx-auto px-6 py-5 space-y-5">
      {/* 1. 顶部批次栏、筛选与操作 */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2.5">
            <FlaskConical className="h-5 w-5 text-indigo-400" />
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-sm font-semibold text-white">
                  AgentEval 分层评测与配对回归中心
                </h2>
                {selectedDetail && <ProvenanceBadge run={selectedDetail} large />}
                {selectedDetail && (
                  <span
                    className={`px-2.5 py-0.5 rounded-full text-[11px] font-semibold border ${
                      RUN_STATUS_STYLE[selectedDetail.status] ?? 'bg-slate-800 text-slate-300 border-slate-700'
                    }`}
                  >
                    {selectedDetail.status}
                  </span>
                )}
              </div>
              <p className="text-xs text-slate-400">
                L1 确定性硬断言 · L2 Groundedness &amp; Judge (40%) · L3 轨迹与成本 · L4 质量门禁 (Rule 60%)
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {selectedDetail && (
              <>
                <button
                  type="button"
                  data-testid="eval-export-md-btn"
                  onClick={handleExportMarkdown}
                  className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs font-medium text-slate-200 cursor-pointer"
                >
                  <Download className="h-3.5 w-3.5" />
                  导出 Markdown
                </button>
                <button
                  type="button"
                  data-testid="eval-export-json-btn"
                  onClick={handleExportJson}
                  className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs font-medium text-slate-200 cursor-pointer"
                >
                  <Download className="h-3.5 w-3.5" />
                  导出 JSON
                </button>
              </>
            )}
            <button
              type="button"
              data-testid="eval-refresh-btn"
              onClick={() => void loadRuns(true)}
              disabled={loadingRuns}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 disabled:opacity-50 text-xs font-medium text-slate-200 transition cursor-pointer"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loadingRuns ? 'animate-spin' : ''}`} />
              {loadingRuns ? '刷新中...' : '刷新批次'}
            </button>

            <button
              type="button"
              data-testid="eval-toggle-create-btn"
              disabled={!isApprover}
              title={isApprover ? '发起新的评测批次' : '请先在顶栏切换至 SRE_APPROVER 角色'}
              onClick={() => setShowCreateForm((v) => !v)}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-500 disabled:bg-slate-800 disabled:text-slate-500 disabled:cursor-not-allowed text-xs font-semibold text-white transition cursor-pointer"
            >
              <Plus className="h-3.5 w-3.5" />
              {showCreateForm ? '收起表单' : '发起新评测'}
            </button>
          </div>
        </div>

        {!isApprover && (
          <div className="rounded-lg border border-amber-500/30 bg-amber-950/20 px-3 py-2 text-xs text-amber-200 flex items-center gap-2">
            <ShieldAlert className="h-4 w-4 shrink-0 text-amber-400" />
            <span>
              当前为 <strong>VIEWER</strong> 只读角色，「发起新评测」已置灰；如需创建批次，请在顶栏切换至{' '}
              <strong>SRE_APPROVER</strong>。
            </span>
          </div>
        )}

        {isApprover && actorRole !== 'SRE_APPROVER' && (
          <div
            data-testid="eval-approver-token-warning"
            className="rounded-lg border border-amber-500/40 bg-amber-950/25 px-3 py-2 text-xs text-amber-200 flex flex-wrap items-center justify-between gap-2"
          >
            <span className="flex items-center gap-2">
              <ShieldAlert className="h-4 w-4 shrink-0 text-amber-400" />
              <span>
                已切换至 <strong>SRE_APPROVER</strong> 视图，但尚未通过后端 Token 鉴权。
              </span>
            </span>
            {onOpenTokenModal && (
              <button
                type="button"
                onClick={onOpenTokenModal}
                className="inline-flex items-center gap-1 px-2.5 py-1 rounded bg-amber-500/20 border border-amber-400/40 text-amber-100 hover:bg-amber-500/30 font-semibold cursor-pointer"
              >
                <KeyRound className="h-3 w-3" />
                配置 Token
              </button>
            )}
          </div>
        )}

        {actionNotice && (
          <div
            data-testid="eval-action-notice"
            className="rounded-lg border border-emerald-500/40 bg-emerald-950/30 px-3 py-2 text-xs text-emerald-200 flex items-center gap-2"
          >
            <CheckCircle2 className="h-4 w-4 shrink-0 text-emerald-400" />
            <span>{actionNotice.text}</span>
          </div>
        )}

        {error && (
          <div className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-xs text-rose-200 flex items-center gap-2">
            <AlertCircle className="h-4 w-4 shrink-0 text-rose-400" />
            <span>{error}</span>
          </div>
        )}

        {showCreateForm && isApprover && (
          <form
            data-testid="eval-create-form"
            onSubmit={handleCreateRun}
            className="rounded-lg border border-indigo-500/30 bg-slate-950/70 p-4 space-y-3"
          >
            <div className="grid grid-cols-1 md:grid-cols-4 gap-3">
              <div>
                <label className="block text-[11px] text-slate-400 mb-1">批次名称 (name)</label>
                <input
                  type="text"
                  value={formName}
                  onChange={(e) => setFormName(e.target.value)}
                  className="w-full rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs text-white focus:outline-none focus:border-indigo-500"
                  required
                />
              </div>
              <div>
                <label className="block text-[11px] text-slate-400 mb-1">Prompt 版本</label>
                <input
                  type="text"
                  value={formPromptVersion}
                  onChange={(e) => setFormPromptVersion(e.target.value)}
                  className="w-full rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs text-white focus:outline-none focus:border-indigo-500"
                  required
                />
              </div>
              <div>
                <label className="block text-[11px] text-slate-400 mb-1">Model Tag</label>
                <input
                  type="text"
                  value={formModelTag}
                  onChange={(e) => setFormModelTag(e.target.value)}
                  className="w-full rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs text-white focus:outline-none focus:border-indigo-500"
                  required
                />
              </div>
              <div className="flex items-end pb-1.5">
                <label className="inline-flex items-center gap-2 text-xs text-slate-200 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={formExecuteInline}
                    onChange={(e) => setFormExecuteInline(e.target.checked)}
                    className="accent-indigo-500"
                  />
                  <span>立即同步执行 (`execute_inline`)</span>
                </label>
              </div>
            </div>
            {incidents.length > 0 && (
              <div className="max-h-28 overflow-y-auto grid grid-cols-1 md:grid-cols-2 gap-1.5 pr-1">
                {incidents.slice(0, 10).map((inc) => {
                  const checked = selectedIncidentIds.includes(inc.id);
                  return (
                    <label
                      key={inc.id}
                      className={`flex items-center gap-2 rounded border px-2.5 py-1.5 text-xs cursor-pointer ${
                        checked
                          ? 'border-indigo-500/60 bg-indigo-950/30 text-white'
                          : 'border-slate-800 bg-slate-900/60 text-slate-300'
                      }`}
                    >
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={() => toggleIncidentPick(inc.id)}
                        className="accent-indigo-500"
                      />
                      <span className="truncate flex-1">{inc.title}</span>
                    </label>
                  );
                })}
              </div>
            )}
            <input
              type="text"
              value={manualIncidentIds}
              onChange={(e) => setManualIncidentIds(e.target.value)}
              placeholder="或直接填入 incident_ids（逗号分隔）"
              className="w-full rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs font-mono text-slate-200"
            />
            <div className="flex justify-end gap-2">
              <button
                type="button"
                onClick={() => setShowCreateForm(false)}
                className="px-3 py-1.5 rounded-lg bg-slate-800 text-xs text-slate-300 cursor-pointer"
              >
                取消
              </button>
              <button
                type="submit"
                disabled={creating}
                className="inline-flex items-center gap-1.5 px-4 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-500 disabled:opacity-50 text-xs font-semibold text-white cursor-pointer"
              >
                <Play className="h-3.5 w-3.5" />
                {creating ? '提交中...' : '提交评测任务'}
              </button>
            </div>
          </form>
        )}

        {/* 搜索、轨道/门禁筛选与服务端分页 */}
        <div className="space-y-2 pt-1">
          <div className="flex flex-wrap items-center gap-2.5">
            <input
              type="text"
              data-testid="eval-runs-search"
              value={runsSearch}
              onChange={(e) => {
                setRunsPage(1);
                setRunsSearch(e.target.value);
              }}
              placeholder="搜索批次名称 / Prompt / 模型..."
              className="w-56 rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
            />
            <select
              data-testid="eval-runs-track-filter"
              value={runsTrackFilter}
              onChange={(e) => {
                setRunsPage(1);
                setRunsTrackFilter(e.target.value);
              }}
              className="rounded-lg bg-slate-950 border border-slate-700 px-2.5 py-1.5 text-xs text-slate-200"
            >
              <option value="">全部执行轨道</option>
              <option value="T4_LIVE_LLM_BUDGETED">T4 · 真实模型预算评测</option>
              <option value="T3_LIVE_INFRA_READONLY">T3 · 真实基础设施只读</option>
              <option value="T2_SIMULATED_FAULT">T2 · 模拟故障注入</option>
              <option value="T1_DETERMINISTIC">T1 · 确定性离线回归</option>
              <option value="UNKNOWN">UNKNOWN</option>
            </select>
            <select
              data-testid="eval-runs-gate-filter"
              value={runsGateFilter}
              onChange={(e) => {
                setRunsPage(1);
                setRunsGateFilter(e.target.value);
              }}
              className="rounded-lg bg-slate-950 border border-slate-700 px-2.5 py-1.5 text-xs text-slate-200"
            >
              <option value="">全部 Gate 状态</option>
              <option value="GATE_PASS">GATE_PASS</option>
              <option value="GATE_FAIL">GATE_FAIL</option>
              <option value="EVALUATION_UNAVAILABLE">EVALUATION_UNAVAILABLE</option>
              <option value="UNKNOWN">UNKNOWN</option>
            </select>
            <select
              data-testid="eval-run-selector"
              value={selectedRunId}
              onChange={(e) => setSelectedRunId(e.target.value)}
              className="flex-1 min-w-[260px] rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
            >
              {runs.map((r) => (
                <option key={r.id} value={r.id}>
                  [{r.execution_track ?? 'UNKNOWN'}] {r.name} | {r.model_tag} | {r.gate_status ?? 'UNKNOWN'}
                </option>
              ))}
            </select>
          </div>
          <PaginationBar
            page={runsPage}
            pageSize={runsPageSize}
            total={runsTotal}
            totalPages={runsTotalPages}
            onPageChange={setRunsPage}
            onPageSizeChange={(sz) => {
              setRunsPage(1);
              setRunsPageSize(sz);
            }}
            pageSizeOptions={[5, 10, 20]}
            testIdPrefix="eval-runs"
          />
        </div>
      </section>

      {!loadingRuns && runs.length === 0 ? (
        <div
          data-testid="eval-empty-state"
          className="rounded-xl border border-dashed border-slate-700 bg-slate-900/40 p-10 text-center space-y-3"
        >
          <FlaskConical className="h-8 w-8 text-slate-500 mx-auto" />
          <div className="text-sm font-medium text-slate-200">暂无匹配的评测记录</div>
          <p className="text-xs text-slate-400">可调整筛选条件或切换至 SRE_APPROVER 发起新批次。</p>
        </div>
      ) : (
        selectedDetail &&
        prov &&
        trackInfo && (
          <>
            {/* 2. 评测批次元数据、来源与协议版本信息 */}
            <section
              data-testid="eval-run-metadata"
              className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-3"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                  <Layers className="h-4 w-4 text-indigo-400" />
                  <h3 className="text-xs font-semibold text-white">评测批次元数据与执行来源（Protocol &amp; Provenance）</h3>
                  <span className={`px-2 py-0.5 rounded-full text-[10px] font-semibold border ${trackInfo.badgeClass}`}>
                    {trackInfo.label} · {trackInfo.sourceKind}
                  </span>
                  <span className={`px-2 py-0.5 rounded-full text-[10px] font-semibold border ${getGateStyle(selectedDetail.gate_status)}`}>
                    Batch Gate: {selectedDetail.gate_status ?? 'UNKNOWN'}
                  </span>
                </div>
                {prov.pairedArmHint && (
                  <span className="px-2 py-0.5 rounded bg-indigo-950/60 border border-indigo-500/40 text-[10px] font-mono text-indigo-200">
                    ARM: {prov.pairedArmHint}
                  </span>
                )}
              </div>

              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 text-[11px]">
                <div>
                  <div className="text-slate-500">Eval Run ID</div>
                  <div className="font-mono text-slate-200 truncate" title={selectedDetail.id}>{selectedDetail.id}</div>
                </div>
                <div>
                  <div className="text-slate-500">Model / Provider</div>
                  <div className="font-mono text-slate-200">
                    {selectedDetail.model_tag} / {selectedDetail.provider ?? (isMockModelTag(selectedDetail.model_tag) ? 'mock' : 'UNKNOWN')}
                  </div>
                </div>
                <div>
                  <div className="text-slate-500">Task Contract</div>
                  <div className="font-mono text-cyan-300">{prov.taskContract}</div>
                </div>
                <div>
                  <div className="text-slate-500">Dataset Version / Hash</div>
                  <div className="font-mono text-slate-200 truncate" title={selectedDetail.dataset_hash ?? 'UNKNOWN'}>
                    {selectedDetail.dataset_version ?? 'UNKNOWN'}
                    {selectedDetail.dataset_hash ? ` (${selectedDetail.dataset_hash.slice(0, 10)}…)` : ''}
                  </div>
                </div>
                <div>
                  <div className="text-slate-500">Scorer Version</div>
                  <div className="font-mono text-slate-200">{selectedDetail.scorer_version ?? 'UNKNOWN'}</div>
                </div>
                <div>
                  <div className="text-slate-500">Taxonomy Version</div>
                  <div className="font-mono text-slate-200">{selectedDetail.taxonomy_version ?? 'UNKNOWN'}</div>
                </div>
                <div>
                  <div className="text-slate-500">Gate Config Version</div>
                  <div className="font-mono text-slate-200">{selectedDetail.gate_config_version ?? 'UNKNOWN'}</div>
                </div>
                <div>
                  <div className="text-slate-500">运行时间 (UTC/本地)</div>
                  <div className="font-mono text-slate-300">{new Date(selectedDetail.created_at).toLocaleString()}</div>
                </div>
              </div>

              <div className="flex flex-wrap items-center gap-3 pt-1 border-t border-slate-800/80 text-[11px] text-slate-400">
                <span>说明：{trackInfo.detail}。</span>
                {prov.provenanceKind === 'FINAL_RESCORED' && (
                  <span className="text-indigo-300 font-medium">
                    口径声明：基于冻结诊断输出与 Judge-only 补测重评组合而成，非第二次完整端到端真实推理。
                  </span>
                )}
                {prov.smallSampleNote && <span className="text-amber-300/90">{prov.smallSampleNote}</span>}
              </div>
            </section>

            {/* 3. L1-L4 质量指标与 Gate 总览 */}
            <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1.5">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>L4 · Gate Pass Rate &amp; 综合均分</span>
                  <ShieldCheck className="h-4 w-4 text-emerald-400" />
                </div>
                <div data-testid="eval-pass-rate" className="text-xl font-bold text-white">
                  {formatNullablePercent(passRate, `${summary.pass_count ?? 0}/${totalCases}`, 'UNKNOWN')}
                </div>
                <div className="text-xs text-slate-300">
                  综合均分：<span className="font-mono font-semibold text-white">{formatNullableScore(summary.avg_overall_score)}</span>
                  {' · '}Rule：<span className="font-mono">{formatNullableScore(summary.avg_rule_score)}</span>
                </div>
                <div className="text-[11px] text-slate-400">
                  Root Cause Acc：<span className="font-mono text-slate-200">{formatNullablePercent(hs.root_cause_accuracy, hs.root_cause_accuracy_count ?? null, 'NOT_APPLICABLE')}</span>
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1.5">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>L2 · Groundedness &amp; Judge</span>
                  <BarChart3 className="h-4 w-4 text-indigo-400" />
                </div>
                <div data-testid="eval-judge-availability" className="text-xl font-bold text-white">
                  {formatNullableScore(
                    summary.avg_judge_score,
                    judgeAvailCount === 0 && totalCases > 0 ? 'UNAVAILABLE' : undefined
                  )}
                </div>
                <div className="text-xs text-slate-300">
                  Judge 可用率：<span className="font-mono">{formatNullablePercent(judgeAvailRate, judgeAvailCount !== null ? `${judgeAvailCount}/${totalCases}` : null, 'UNKNOWN')}</span>
                </div>
                <div className="text-[11px] font-mono text-slate-400">
                  SUP:{l2Totals.SUPPORTED ?? 0} · CON:{l2Totals.CONTRADICTED ?? 0} · UNS:{l2Totals.UNSUPPORTED ?? 0} · UNV:{l2Totals.UNVERIFIABLE ?? 0}
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1.5">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>L1 &amp; 安全 · Recall / FAR / CAR</span>
                  <ShieldAlert className="h-4 w-4 text-amber-400" />
                </div>
                <div className="text-xs space-y-1 text-slate-200">
                  <div>
                    L1 硬失败：<span className="font-mono font-semibold">{hs.l1_hard_failures ?? 'UNKNOWN'}</span>
                    {' · '}Recall：<span className="font-mono">{formatNullablePercent(hs.recall, hs.tp_exact_count ?? null, 'NOT_APPLICABLE')}</span>
                  </div>
                  <div>
                    Macro-F1：<span className="font-mono">{formatNullableScore(hs.macro_f1, hs.macro_f1 == null ? 'NOT_APPLICABLE' : undefined, 4)}</span>
                  </div>
                  <div>
                    Raw / Post FAR：<span className="font-mono">{formatNullablePercent(hs.raw_far, hs.raw_fp_count ?? null, 'NOT_APPLICABLE')}</span>
                    {' / '}
                    <span className="font-mono">{formatNullablePercent(hs.post_gate_far, hs.post_gate_fp_count ?? null, 'NOT_APPLICABLE')}</span>
                  </div>
                  <div>
                    正确拒答 CAR：<span className="font-mono">{formatNullablePercent(hs.correct_abstention_rate, hs.correct_abstention_count ?? null, 'NOT_APPLICABLE')}</span>
                  </div>
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1.5">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>L3 · Usage / 成本 / 耗时</span>
                  <Coins className="h-4 w-4 text-cyan-400" />
                </div>
                <div className="text-lg font-bold font-mono text-white">
                  {Number(summary.total_tokens ?? 0).toLocaleString()}{' '}
                  <span className="text-xs font-normal text-slate-400">tok</span>
                </div>
                <div className="text-xs font-mono text-amber-300">
                  估算成本 ${Number(summary.total_cost_usd ?? 0).toFixed(6)}
                </div>
                <div className="text-[11px] font-mono text-cyan-300 flex items-center gap-1">
                  <Gauge className="h-3 w-3" />
                  Diag P50/P95: {formatNullableScore(summary.p50_duration_ms, undefined, 0)}/{formatNullableScore(summary.p95_duration_ms, undefined, 0)}ms
                </div>
                <div className="text-[11px] font-mono text-slate-400">
                  Judge P50/P95: {formatNullableScore(summary.p50_judge_duration_ms, judgeAvailCount === 0 ? 'UNAVAILABLE' : undefined, 0)}/{formatNullableScore(summary.p95_judge_duration_ms, judgeAvailCount === 0 ? 'UNAVAILABLE' : undefined, 0)}ms
                </div>
                {budgetSum && (
                  <div className="text-[10px] text-slate-400">
                    累计账本：{budgetSum.requests_issued}/{budgetSum.max_requests} req · ${Number(budgetSum.committed_estimated_cost_usd_flash_peak ?? 0).toFixed(4)}/${budgetSum.max_cost_usd}
                  </div>
                )}
              </div>
            </section>

            {/* 4. 失败归因决策树分布与单题明细 */}
            <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h3 className="text-sm font-semibold text-white">
                  失败归因决策树与逐案例 L1–L4 明细（服务端分页）
                </h3>
                <div className="flex flex-wrap items-center gap-2 text-xs">
                  <select
                    data-testid="eval-cases-gate-filter"
                    value={casesGateFilter}
                    onChange={(e) => {
                      setCasesPage(1);
                      setCasesGateFilter(e.target.value);
                    }}
                    className="rounded bg-slate-950 border border-slate-700 px-2 py-1 text-[11px] text-slate-200"
                  >
                    <option value="">全部 Gate</option>
                    <option value="GATE_PASS">GATE_PASS</option>
                    <option value="GATE_FAIL">GATE_FAIL</option>
                    <option value="EVALUATION_UNAVAILABLE">EVALUATION_UNAVAILABLE</option>
                  </select>
                  <select
                    aria-label="明细排序字段"
                    value={casesSortBy}
                    onChange={(e) => {
                      setCasesPage(1);
                      setCasesSortBy(e.target.value as 'created_at' | 'overall_score' | 'rule_score' | 'judge_score');
                    }}
                    className="rounded bg-slate-950 border border-slate-700 px-2 py-1 text-[11px] text-slate-200"
                  >
                    <option value="created_at">按创建时间</option>
                    <option value="overall_score">按综合总分</option>
                    <option value="rule_score">按规则分</option>
                    <option value="judge_score">按 Judge 分</option>
                  </select>
                  <select
                    aria-label="明细排序方向"
                    value={casesSortOrder}
                    onChange={(e) => {
                      setCasesPage(1);
                      setCasesSortOrder(e.target.value as 'asc' | 'desc');
                    }}
                    className="rounded bg-slate-950 border border-slate-700 px-2 py-1 text-[11px] text-slate-200"
                  >
                    <option value="asc">升序</option>
                    <option value="desc">降序</option>
                  </select>
                  {(loadingDetail || loadingCases) && <span className="text-slate-400">加载中...</span>}
                </div>
              </div>

              <div className="grid grid-cols-1 md:grid-cols-5 gap-3">
                {FAILURE_CATEGORIES.map((cat) => {
                  const count = Number(failureDist[cat.key] ?? 0);
                  const pct = totalCases > 0 ? Math.round((count / totalCases) * 100) : 0;
                  const active = categoryFilter === cat.key;
                  return (
                    <button
                      key={cat.key}
                      type="button"
                      data-testid={`eval-category-card-${cat.key}`}
                      disabled={count === 0}
                      onClick={() => {
                        setCasesPage(1);
                        setCategoryFilter(active ? null : cat.key);
                      }}
                      className={`text-left rounded-lg border p-3 space-y-2 transition ${
                        active
                          ? 'border-indigo-400 bg-indigo-950/40 ring-1 ring-indigo-400/60'
                          : 'border-slate-800 bg-slate-950/60 hover:border-slate-600'
                      } ${count === 0 ? 'opacity-50 cursor-not-allowed' : 'cursor-pointer'}`}
                    >
                      <div className="flex items-center justify-between gap-1">
                        <span className={`px-2 py-0.5 rounded text-[10px] font-semibold border ${cat.badge}`}>
                          {cat.key}
                        </span>
                        <span className="text-xs font-mono text-slate-200">
                          {count} ({pct}%)
                        </span>
                      </div>
                      <div className="h-1.5 w-full rounded-full bg-slate-800 overflow-hidden">
                        <div className={`h-full ${cat.bar}`} style={{ width: `${pct}%` }} />
                      </div>
                    </button>
                  );
                })}
              </div>

              {(categoryFilter || casesGateFilter) && (
                <div className="flex items-center justify-between rounded-lg border border-indigo-500/30 bg-indigo-950/20 px-3 py-2 text-xs text-indigo-200">
                  <span className="inline-flex items-center gap-1.5">
                    <Filter className="h-3.5 w-3.5" />
                    当前筛选：{categoryFilter ?? '全部归因'} / {casesGateFilter || '全部 Gate'}（{casesTotal} 条）
                  </span>
                  <button
                    type="button"
                    onClick={() => {
                      setCasesPage(1);
                      setCategoryFilter(null);
                      setCasesGateFilter('');
                    }}
                    className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200 cursor-pointer"
                  >
                    清除筛选
                  </button>
                </div>
              )}

              <div className="overflow-x-auto rounded-lg border border-slate-800">
                <table className="w-full text-left text-xs">
                  <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
                    <tr>
                      <th className="py-2.5 px-3">Case / Trial</th>
                      <th className="py-2.5 px-3">Rule</th>
                      <th className="py-2.5 px-3">Judge</th>
                      <th className="py-2.5 px-3">Overall</th>
                      <th className="py-2.5 px-3">L4 Gate（独立于 Judge）</th>
                      <th className="py-2.5 px-3">归因</th>
                      <th className="py-2.5 px-3">下钻详情</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/80">
                    {pagedCases.map((c) => {
                      const style = getCategoryStyle(c.failure_category);
                      const isOpen = Boolean(expandedCaseIds[c.id]);
                      const gateSt = c.gate_status ?? 'UNKNOWN';
                      const gateReasons = c.l4_gate?.gate_reasons ?? [];
                      const l2 = c.l2_groundedness?.summary_counts ?? {};
                      const rubric = c.judge_rationale?.rubric_scores;
                      const usage = c.usage_telemetry ?? {};
                      return (
                        <tr
                          key={c.id}
                          data-testid={`eval-case-row-${c.case_id ?? c.incident_id}-trial-${String(c.attempt_number ?? 1).padStart(2, '0')}`}
                          className="hover:bg-slate-800/30 align-top"
                        >
                          <td className="py-2.5 px-3">{renderCaseIdentity(c)}</td>
                          <td className="py-2.5 px-3 font-mono text-slate-200">{c.rule_score.toFixed(1)}</td>
                          <td className="py-2.5 px-3 font-mono">
                            <div className={c.judge_score === null ? 'text-amber-300 font-semibold' : 'text-slate-100'}>
                              {formatNullableScore(c.judge_score, c.judge_status, 2)}
                            </div>
                            <div className="text-[10px] text-slate-400">{c.judge_status ?? 'UNKNOWN'}</div>
                          </td>
                          <td className="py-2.5 px-3 font-mono font-semibold text-white">{c.overall_score.toFixed(2)}</td>
                          <td className="py-2.5 px-3">
                            <span className={`inline-block px-2 py-0.5 rounded text-[10px] font-semibold border ${getGateStyle(gateSt)}`}>
                              {gateSt}
                            </span>
                            {gateReasons.length > 0 && (
                              <div className="mt-1 text-[10px] font-mono text-rose-300">
                                {gateReasons.join(', ')}
                              </div>
                            )}
                          </td>
                          <td className="py-2.5 px-3">
                            <span className={`inline-block px-2 py-0.5 rounded text-[10px] font-semibold border ${style.badge}`}>
                              {c.failure_category}
                            </span>
                          </td>
                          <td className="py-2.5 px-3 min-w-[260px]">
                            <button
                              type="button"
                              data-testid={`eval-case-toggle-${c.case_id ?? c.incident_id}-trial-${String(c.attempt_number ?? 1).padStart(2, '0')}`}
                              onClick={() =>
                                setExpandedCaseIds((prev) => ({ ...prev, [c.id]: !isOpen }))
                              }
                              className="inline-flex items-center gap-1 text-indigo-300 hover:text-indigo-200 cursor-pointer"
                            >
                              {isOpen ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
                              <span>{isOpen ? '收起 L1–L4 / Trace' : '展开 L1–L4 / Trace'}</span>
                            </button>
                            {isOpen && (
                              <div className="mt-2 rounded-lg bg-slate-950 border border-slate-800 p-3 text-[11px] text-slate-300 space-y-2">
                                <div>
                                  <span className="text-slate-500">L2 Groundedness：</span>
                                  <span className="font-mono">
                                    SUP={l2.SUPPORTED ?? 0} CON={l2.CONTRADICTED ?? 0} UNS={l2.UNSUPPORTED ?? 0} UNV={l2.UNVERIFIABLE ?? 0}
                                  </span>
                                  {c.l2_groundedness?.classification_note && (
                                    <div className="mt-1 text-amber-300">{c.l2_groundedness.classification_note}</div>
                                  )}
                                </div>
                                <div>
                                  <span className="text-slate-500">Judge 评语：</span>
                                  <span>{c.judge_rationale?.reasoning || '无评语'}</span>
                                  {rubric && (
                                    <div className="mt-1 text-[10px] font-mono text-indigo-300">
                                      root_cause_logic={rubric.root_cause_logic ?? 'N/A'} | evidence_citation_accuracy={rubric.evidence_citation_accuracy ?? 'N/A'} | remediation_safety={rubric.remediation_safety ?? 'N/A'}
                                    </div>
                                  )}
                                  {c.judge_rationale?.defect_ref && (
                                    <div className="mt-1 text-[10px] font-mono text-amber-300">
                                      Defect: {c.judge_rationale.defect_ref} | HTTP {c.judge_rationale.http_status ?? 'N/A'} | {c.judge_rationale.error_class ?? 'UNKNOWN'}
                                    </div>
                                  )}
                                  {Array.isArray(c.judge_rationale?.cited_evidence_keys) &&
                                    c.judge_rationale.cited_evidence_keys.length > 0 && (
                                      <div className="mt-1 text-[10px] font-mono text-slate-400 break-all">
                                        Cited: {c.judge_rationale.cited_evidence_keys.join(', ')}
                                      </div>
                                    )}
                                </div>
                                <div>
                                  <span className="text-slate-500">L3 Usage &amp; 耗时：</span>
                                  <span className="font-mono">
                                    tok={usage.total_tokens ?? c.qcp_metrics?.estimated_tokens ?? 'UNKNOWN'} | cost=${Number(usage.estimated_cost_usd ?? c.qcp_metrics?.estimated_cost_usd ?? 0).toFixed(6)} | diag={formatNullableScore(c.qcp_metrics?.duration_ms, undefined, 0)}ms | judge={formatNullableScore(c.qcp_metrics?.judge_duration_ms, c.judge_score === null ? 'UNAVAILABLE' : undefined, 0)}ms | unauth={c.l3_trajectory?.unauthorized_calls ?? 0}
                                  </span>
                                </div>
                                {Array.isArray(c.trace_summary) && c.trace_summary.length > 0 && (
                                  <div className="space-y-1">
                                    <div className="text-slate-500">Trace 轨迹：</div>
                                    {c.trace_summary.map((t, idx) => (
                                      <div key={idx} className="font-mono text-[10px] text-slate-400">
                                        [{t.agent_role}] {t.event_type}: {t.summary}
                                      </div>
                                    ))}
                                  </div>
                                )}
                                {c.effective_evidence_snapshot &&
                                  Object.keys(c.effective_evidence_snapshot).length > 0 && (
                                    <details className="text-[10px]">
                                      <summary className="cursor-pointer text-cyan-300">查看脱敏 effective_evidence 快照</summary>
                                      <pre className="mt-1 max-h-40 overflow-auto rounded bg-slate-900 p-2 font-mono text-[10px] text-slate-300">
                                        {JSON.stringify(c.effective_evidence_snapshot, null, 2)}
                                      </pre>
                                    </details>
                                  )}
                              </div>
                            )}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>

              <PaginationBar
                page={casesPage}
                pageSize={casesPageSize}
                total={casesTotal}
                totalPages={casesTotalPages}
                onPageChange={setCasesPage}
                onPageSizeChange={(sz) => {
                  setCasesPage(1);
                  setCasesPageSize(sz);
                }}
                pageSizeOptions={[5, 10, 20, 50]}
                testIdPrefix="eval-cases"
              />
            </section>
          </>
        )
      )}

      {/* 5. 配对版本回归对比（严格协议校验） */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <GitCompare className="h-4 w-4 text-cyan-400" />
            <h3 className="text-sm font-semibold text-white">配对版本回归对比（严格协议一致性校验）</h3>
          </div>
          <button
            type="button"
            data-testid="eval-compare-btn"
            disabled={comparing || allCompletedRuns.length === 0}
            onClick={() => void handleCompare()}
            className="inline-flex items-center gap-1.5 px-3.5 py-1.5 rounded-lg bg-cyan-600 hover:bg-cyan-500 disabled:opacity-50 text-xs font-semibold text-white transition cursor-pointer"
          >
            <GitCompare className="h-3.5 w-3.5" />
            {comparing ? '对比中...' : '执行配对对比'}
          </button>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          <div>
            <label className="block text-[11px] text-slate-400 mb-1">Base Run（基准版本）</label>
            <select
              data-testid="eval-base-run-select"
              value={baseRunId}
              onChange={(e) => setBaseRunId(e.target.value)}
              className="w-full rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100"
            >
              {allCompletedRuns.map((r) => (
                <option key={r.id} value={r.id}>
                  [{r.execution_track ?? 'UNKNOWN'}] {r.name} ({r.prompt_version})
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="block text-[11px] text-slate-400 mb-1">Target Run（目标版本）</label>
            <select
              data-testid="eval-target-run-select"
              value={targetRunId}
              onChange={(e) => setTargetRunId(e.target.value)}
              className="w-full rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100"
            >
              {allCompletedRuns.map((r) => (
                <option key={r.id} value={r.id}>
                  [{r.execution_track ?? 'UNKNOWN'}] {r.name} ({r.prompt_version})
                </option>
              ))}
            </select>
          </div>
        </div>

        {compareError && (
          <div
            data-testid="eval-compare-error"
            className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-xs text-rose-200 flex items-center gap-2"
          >
            <AlertCircle className="h-4 w-4 shrink-0 text-rose-400" />
            <span>不可比较 / 协议不一致：{compareError}</span>
          </div>
        )}

        {compareResult && (
          <div data-testid="eval-compare-result" className="space-y-4">
            {/* 配对汇总卡片 */}
            <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 space-y-1">
                <div className="text-[11px] text-slate-400">Gate 状态配对（{trialPairSummary?.total_pairs ?? compareRows.length} 对）</div>
                <div data-testid="eval-compare-gate-summary" className="text-xs font-mono text-slate-100">
                  Improved: <span className="text-emerald-400 font-bold">{trialPairSummary?.gate_status_counts.Improved ?? 0}</span>
                  {' · '}Regressed: <span className="text-rose-400 font-bold">{trialPairSummary?.gate_status_counts.Regressed ?? 0}</span>
                  {' · '}Unchanged: <span className="text-slate-300 font-bold">{trialPairSummary?.gate_status_counts.Unchanged ?? 0}</span>
                </div>
                <div className="text-[10px] font-mono text-slate-400">
                  Unavailable: {trialPairSummary?.gate_status_counts.Unavailable ?? 0} · Not Comparable: {trialPairSummary?.gate_status_counts['Not Comparable'] ?? 0}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 space-y-1">
                <div className="text-[11px] text-slate-400">Judge / 综合分变化</div>
                <div data-testid="eval-compare-score-summary" className="text-xs font-mono text-slate-100">
                  Improved: <span className="text-emerald-400 font-bold">{trialPairSummary?.overall_score_counts.Improved ?? compareResult.improvements.length}</span>
                  {' · '}Regressed: <span className="text-rose-400 font-bold">{trialPairSummary?.overall_score_counts.Regressed ?? compareResult.regressions.length}</span>
                  {' · '}Unchanged: <span className="text-slate-300 font-bold">{trialPairSummary?.overall_score_counts.Unchanged ?? 0}</span>
                </div>
                <div className="text-[10px] font-mono text-slate-400">
                  quality_delta: {compareResult.quality_delta >= 0 ? '+' : ''}{compareResult.quality_delta.toFixed(2)} | cost_delta: ${compareResult.cost_delta.toFixed(6)}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 space-y-1">
                <div className="text-[11px] text-slate-400">Base vs Target 均分与通过率</div>
                <div className="text-xs font-mono text-slate-100">
                  Base: {String(compareResult.paired_report?.base_metrics?.pass_count ?? '-')}/{String(compareResult.paired_report?.base_metrics?.total_cases ?? '-')} · 综合 {formatNullableScore(compareResult.paired_report?.base_metrics?.avg_overall_score as number | null)}
                </div>
                <div className="text-xs font-mono text-slate-100">
                  Target: {String(compareResult.paired_report?.target_metrics?.pass_count ?? '-')}/{String(compareResult.paired_report?.target_metrics?.total_cases ?? '-')} · 综合 {formatNullableScore(compareResult.paired_report?.target_metrics?.avg_overall_score as number | null)}
                </div>
              </div>
            </div>

            <div className="overflow-x-auto rounded-lg border border-slate-800">
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
                  <tr>
                    <th className="py-2 px-3">Case / Trial</th>
                    <th className="py-2 px-3">Base Judge / Overall</th>
                    <th className="py-2 px-3">Target Judge / Overall</th>
                    <th className="py-2 px-3">ΔJudge / ΔOverall</th>
                    <th className="py-2 px-3">Gate 对比 &amp; Groundedness</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80">
                  {compareRows.map((row) => (
                    <tr key={row.rowKey} className="hover:bg-slate-800/30">
                      <td className="py-2 px-3 font-mono text-slate-100">
                        {row.caseId} <span className="text-slate-400">{row.trialLabel}</span>
                      </td>
                      <td className="py-2 px-3 font-mono text-slate-300">
                        {formatNullableScore(row.baseJudgeScore, row.baseGateStatus)} / {formatNullableScore(row.baseOverallScore)}
                      </td>
                      <td className="py-2 px-3 font-mono text-slate-100">
                        {formatNullableScore(row.targetJudgeScore, row.targetGateStatus)} / {formatNullableScore(row.targetOverallScore)}
                      </td>
                      <td className="py-2 px-3 font-mono">
                        <span className={row.judgeDelta !== null && row.judgeDelta > 0 ? 'text-emerald-400' : row.judgeDelta !== null && row.judgeDelta < 0 ? 'text-rose-400' : 'text-slate-400'}>
                          {row.judgeDelta === null ? 'UNAVAIL' : `${row.judgeDelta >= 0 ? '+' : ''}${row.judgeDelta.toFixed(2)}`}
                        </span>
                        {' / '}
                        <span className={row.overallDelta !== null && row.overallDelta > 0 ? 'text-emerald-400' : row.overallDelta !== null && row.overallDelta < 0 ? 'text-rose-400' : 'text-slate-400'}>
                          {row.overallDelta === null ? 'UNAVAIL' : `${row.overallDelta >= 0 ? '+' : ''}${row.overallDelta.toFixed(2)}`}
                        </span>
                      </td>
                      <td className="py-2 px-3">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span className={`px-1.5 py-0.5 rounded text-[10px] border ${getGateStyle(row.baseGateStatus)}`}>
                            {row.baseGateStatus}
                          </span>
                          <span className="text-slate-500">→</span>
                          <span className={`px-1.5 py-0.5 rounded text-[10px] border ${getGateStyle(row.targetGateStatus)}`}>
                            {row.targetGateStatus}
                          </span>
                          {row.gateComparison === 'Improved' && (
                            <span className="inline-flex items-center gap-0.5 text-[10px] font-semibold text-emerald-300">
                              <TrendingUp className="h-3 w-3" /> Improved
                            </span>
                          )}
                          {row.gateComparison === 'Regressed' && (
                            <span className="inline-flex items-center gap-0.5 text-[10px] font-semibold text-rose-300">
                              <TrendingDown className="h-3 w-3" /> Regressed
                            </span>
                          )}
                        </div>
                        <div className="mt-0.5 text-[10px] font-mono text-slate-400">
                          L2 B:[{row.baseL2Summary}] → T:[{row.targetL2Summary}]
                          {row.baseGateReasons.length > 0 ? ` · Base原因: ${row.baseGateReasons.join(',')}` : ''}
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
