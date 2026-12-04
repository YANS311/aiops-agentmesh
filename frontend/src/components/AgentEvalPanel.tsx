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
  Play,
  Plus,
  RefreshCw,
  ShieldAlert,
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

function isMockModelTag(tag: string | undefined | null): boolean {
  return !tag || tag.trim().toLowerCase() === 'mock';
}

function ModeBadge({ modelTag, large = false }: { modelTag: string; large?: boolean }) {
  const mock = isMockModelTag(modelTag);
  return (
    <span
      data-testid="eval-mode-badge"
      title={
        mock
          ? 'MOCK：确定性模拟评分（LLM_PROVIDER=mock），不消耗真实 Token'
          : 'LIVE：由真实 LLM 作为 Judge 评分'
      }
      className={`inline-flex items-center gap-1 rounded-full border font-bold tracking-wide ${
        large ? 'px-3 py-1 text-xs' : 'px-2 py-0.5 text-[10px]'
      } ${
        mock
          ? 'bg-amber-500/20 text-amber-300 border-amber-400/50'
          : 'bg-emerald-500/20 text-emerald-300 border-emerald-400/50'
      }`}
    >
      <span className={`h-1.5 w-1.5 rounded-full ${mock ? 'bg-amber-400' : 'bg-emerald-400'}`} />
      {mock ? 'MOCK 模拟评测' : `LIVE · ${modelTag}`}
    </span>
  );
}

function passRateTone(rate: number): { text: string; hint: string } {
  if (rate >= 0.8) return { text: 'text-emerald-300', hint: '' };
  if (rate >= 0.5) return { text: 'text-amber-300', hint: '' };
  if (rate > 0) return { text: 'text-orange-400', hint: '' };
  return { text: 'text-rose-400', hint: '无任何用例通过，需关注' };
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
  const [allCompletedRuns, setAllCompletedRuns] = useState<EvalRunSummary[]>([]);

  const [selectedRunId, setSelectedRunId] = useState<string>('');
  const [selectedDetail, setSelectedDetail] = useState<EvalRunDetail | null>(null);
  const [pagedCases, setPagedCases] = useState<EvalCaseResult[]>([]);
  const [casesPage, setCasesPage] = useState<number>(1);
  const [casesPageSize, setCasesPageSize] = useState<number>(10);
  const [casesTotal, setCasesTotal] = useState<number>(0);
  const [casesTotalPages, setCasesTotalPages] = useState<number>(0);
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

  // Expanded case rationale rows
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

  // Failure-category click filter for the case-result table
  const [categoryFilter, setCategoryFilter] = useState<string | null>(null);

  // incident_id -> human readable case name (title + fault_type) to avoid raw UUIDs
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

  const renderCaseName = (incidentId: string) => {
    const meta = incidentNameMap.get(incidentId);
    return (
      <div className="space-y-0.5">
        <div className="text-xs font-medium text-slate-100">
          {meta ? meta.title : '（故障单不在当前列表）'}
        </div>
        <div className="text-[10px] text-slate-400">
          {meta ? `${meta.faultType} · ${meta.service}` : 'fault_type 未知'}
        </div>
        <div className="font-mono text-[10px] text-slate-500" title={incidentId}>
          {incidentId.slice(0, 8)}…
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
        } else if (recent.length === 0) {
          setSelectedRunId('');
          setSelectedDetail(null);
        }

        if (completed.length >= 2) {
          setTargetRunId((prev) => prev || completed[0].id);
          setBaseRunId((prev) => prev || completed[1].id);
        } else if (completed.length === 1) {
          setTargetRunId((prev) => prev || completed[0].id);
          setBaseRunId((prev) => prev || completed[0].id);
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
    [token, runsPage, runsPageSize, runsSearch, showNotice]
  );

  useEffect(() => {
    void loadRuns();
  }, [loadRuns]);

  useEffect(() => {
    setCategoryFilter(null);
    setCasesPage(1);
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

  // Server-side paginated case results for the selected EvalRun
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
  }, [selectedRunId, selectedDetail?.status, token, casesPage, casesPageSize, categoryFilter, casesSortBy, casesSortOrder]);

  // REST polling fallback when an EvalRun is still PENDING or RUNNING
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
          showNotice(
            updated.status === 'COMPLETED'
              ? `评测批次「${updated.name}」已异步执行完成。`
              : `评测批次「${updated.name}」执行失败。`,
            updated.status === 'COMPLETED' ? 'success' : 'info'
          );
        }
      } catch {
        // Ignore transient poll errors
      }
    }, 2000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [selectedDetail, token, loadRuns, showNotice]);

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
      showNotice(
        created.status === 'COMPLETED'
          ? `评测批次「${created.name}」已创建并完成评分（${created.case_results.length} 条用例）。`
          : `评测批次「${created.name}」已创建（状态：${created.status}），正在后台异步执行...`
      );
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
        `已完成回归对比（共 ${cmp.common_case_count} 条交集用例，quality_delta=${cmp.quality_delta >= 0 ? '+' : ''}${cmp.quality_delta.toFixed(2)}）。`
      );
    } catch (err) {
      setCompareResult(null);
      setCompareError(err instanceof Error ? err.message : String(err));
    } finally {
      setComparing(false);
    }
  };

  const summary = selectedDetail?.summary_metrics ?? {};
  const totalCases = Number(summary.total_cases ?? selectedDetail?.case_results.length ?? 0);
  const failureDist = summary.failure_distribution ?? {};
  const passRateValue = Number(summary.pass_rate ?? 0);
  const passTone = passRateTone(passRateValue);

  const visibleCases = pagedCases;

  // Per-metric Delta rows for dual-version comparison (target - base)
  const metricDeltaRows = useMemo(() => {
    if (!baseCompareDetail || !targetCompareDetail) return [];
    const b = baseCompareDetail.summary_metrics ?? {};
    const t = targetCompareDetail.summary_metrics ?? {};
    const defs: Array<{
      key: string;
      label: string;
      base: number;
      target: number;
      higherIsBetter: boolean | null;
      fmt: (n: number) => string;
    }> = [
      { key: 'overall', label: '综合均分 (overall)', base: Number(b.avg_overall_score ?? 0), target: Number(t.avg_overall_score ?? 0), higherIsBetter: true, fmt: (n) => n.toFixed(2) },
      { key: 'rule', label: '规则分 (rule, 60%)', base: Number(b.avg_rule_score ?? 0), target: Number(t.avg_rule_score ?? 0), higherIsBetter: true, fmt: (n) => n.toFixed(2) },
      { key: 'judge', label: 'Judge 分 (judge, 40%)', base: Number(b.avg_judge_score ?? 0), target: Number(t.avg_judge_score ?? 0), higherIsBetter: true, fmt: (n) => n.toFixed(2) },
      { key: 'pass', label: '通过率 (pass_rate)', base: Number(b.pass_rate ?? 0) * 100, target: Number(t.pass_rate ?? 0) * 100, higherIsBetter: true, fmt: (n) => `${n.toFixed(1)}%` },
      { key: 'tokens', label: '平均 Token（估算）', base: Number(b.avg_tokens ?? 0), target: Number(t.avg_tokens ?? 0), higherIsBetter: false, fmt: (n) => n.toFixed(1) },
      { key: 'cost', label: '总成本（模拟估算 USD）', base: Number(b.total_cost_usd ?? 0), target: Number(t.total_cost_usd ?? 0), higherIsBetter: false, fmt: (n) => `$${n.toFixed(6)}` },
      { key: 'p95', label: 'P95 耗时 (ms)', base: Number(b.p95_duration_ms ?? 0), target: Number(t.p95_duration_ms ?? 0), higherIsBetter: false, fmt: (n) => n.toFixed(1) },
    ];
    return defs.map((d) => {
      const delta = d.target - d.base;
      const eps = 1e-9;
      let tone: 'good' | 'bad' | 'flat' = 'flat';
      if (Math.abs(delta) > eps && d.higherIsBetter !== null) {
        tone = (delta > 0) === d.higherIsBetter ? 'good' : 'bad';
      }
      return { ...d, delta, tone };
    });
  }, [baseCompareDetail, targetCompareDetail]);

  const handleExportJson = () => {
    if (!selectedDetail) return;
    const payload = {
      exported_at: new Date().toISOString(),
      evidence_mode: isMockModelTag(selectedDetail.model_tag) ? 'MOCK' : 'LIVE',
      cost_note: 'estimated_cost_usd 为按 Token 估算的模拟成本，并非真实 API 账单',
      run: selectedDetail,
      compare: compareResult,
    };
    const filename = `agenteval-${selectedDetail.prompt_version}-${selectedDetail.id.slice(0, 8)}.json`;
    downloadTextFile(filename, JSON.stringify(payload, null, 2), 'application/json');
    showNotice(`已导出 JSON 报告：${filename}`);
  };

  const handleExportMarkdown = () => {
    if (!selectedDetail) return;
    const s = selectedDetail.summary_metrics ?? {};
    const mode = isMockModelTag(selectedDetail.model_tag) ? 'MOCK 模拟评测' : `LIVE (${selectedDetail.model_tag})`;
    const lines: string[] = [
      `# AgentEval 评测报告：${selectedDetail.name}`,
      '',
      `- **评测模式**: ${mode}`,
      `- **Prompt 版本**: ${selectedDetail.prompt_version}`,
      `- **Run ID**: ${selectedDetail.id}`,
      `- **状态**: ${selectedDetail.status}`,
      `- **导出时间**: ${new Date().toISOString()}`,
      '',
      '## QCP 指标',
      `- 综合均分: ${Number(s.avg_overall_score ?? 0).toFixed(2)}`,
      `- 规则分 / Judge 分: ${Number(s.avg_rule_score ?? 0).toFixed(2)} / ${Number(s.avg_judge_score ?? 0).toFixed(2)}`,
      `- 通过率: ${(Number(s.pass_rate ?? 0) * 100).toFixed(1)}%`,
      `- 平均 Token（估算）: ${Number(s.avg_tokens ?? 0).toFixed(1)}`,
      `- 总成本（模拟估算，非真实 API 账单）: $${Number(s.total_cost_usd ?? 0).toFixed(6)}`,
      `- P95 耗时: ${Number(s.p95_duration_ms ?? 0).toFixed(1)} ms`,
      '',
      '## 失败归因分布',
      '| 归因 | 数量 |',
      '| :--- | :---: |',
      ...FAILURE_CATEGORIES.map((c) => `| ${c.key} | ${Number(failureDist[c.key] ?? 0)} |`),
      '',
      '## 单题明细',
      '| 故障名称 | fault_type | Incident ID | Rule | Judge | Overall | 归因 |',
      '| :--- | :--- | :--- | :---: | :---: | :---: | :--- |',
      ...selectedDetail.case_results.map((c) => {
        const meta = incidentNameMap.get(c.incident_id);
        return `| ${meta?.title ?? '-'} | ${meta?.faultType ?? '-'} | ${c.incident_id} | ${c.rule_score.toFixed(1)} | ${c.judge_score.toFixed(1)} | ${c.overall_score.toFixed(2)} | ${c.failure_category} |`;
      }),
    ];
    if (compareResult) {
      lines.push(
        '',
        '## 版本回归对比',
        `- ${compareResult.base_prompt_version} -> ${compareResult.target_prompt_version}`,
        `- quality_delta: ${compareResult.quality_delta >= 0 ? '+' : ''}${compareResult.quality_delta.toFixed(2)}`,
        `- cost_delta（模拟估算）: ${compareResult.cost_delta.toFixed(6)}`,
        `- latency_delta_ms: ${compareResult.latency_delta_ms.toFixed(2)}`,
        `- Improvements: ${compareResult.improvements.length} | Regressions: ${compareResult.regressions.length}`
      );
    }
    const filename = `agenteval-${selectedDetail.prompt_version}-${selectedDetail.id.slice(0, 8)}.md`;
    downloadTextFile(filename, lines.join('\n'), 'text/markdown');
    showNotice(`已导出 Markdown 报告：${filename}`);
  };

  const compareRows = useMemo(() => {
    if (!compareResult || !baseCompareDetail || !targetCompareDetail) return [];
    const baseMap = new Map<string, EvalCaseResult>(
      baseCompareDetail.case_results.map((c) => [c.incident_id, c])
    );
    const targetMap = new Map<string, EvalCaseResult>(
      targetCompareDetail.case_results.map((c) => [c.incident_id, c])
    );
    const rows: Array<{
      incidentId: string;
      baseScore: number;
      targetScore: number;
      delta: number;
      baseCategory: string;
      targetCategory: string;
      status: 'IMPROVED' | 'REGRESSION' | 'UNCHANGED';
    }> = [];
    for (const [iid, b] of baseMap.entries()) {
      const t = targetMap.get(iid);
      if (!t) continue;
      const delta = Number((t.overall_score - b.overall_score).toFixed(2));
      rows.push({
        incidentId: iid,
        baseScore: b.overall_score,
        targetScore: t.overall_score,
        delta,
        baseCategory: b.failure_category,
        targetCategory: t.failure_category,
        status: delta > 0 ? 'IMPROVED' : delta < 0 ? 'REGRESSION' : 'UNCHANGED',
      });
    }
    return rows;
  }, [compareResult, baseCompareDetail, targetCompareDetail]);

  const completedRuns = allCompletedRuns;

  return (
    <div data-testid="agent-eval-panel" className="max-w-7xl mx-auto px-6 py-5 space-y-5">
      {/* 1. 顶部批次栏与发起评测操作 */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2.5">
            <FlaskConical className="h-5 w-5 text-indigo-400" />
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-sm font-semibold text-white">
                  AgentEval 混合评分与版本回归对比中心
                </h2>
                {selectedDetail && <ModeBadge modelTag={selectedDetail.model_tag} large />}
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
                Rule Scorer (60%) + LLM-as-a-Judge (40%) · QCP 指标 · 失败归因决策树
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
                已切换至 <strong>SRE_APPROVER</strong> 视图，但尚未通过后端{' '}
                <strong>SRE_APPROVER_API_TOKEN</strong> 鉴权，提交评测将返回 401。
              </span>
            </span>
            {onOpenTokenModal && (
              <button
                type="button"
                onClick={onOpenTokenModal}
                className="inline-flex items-center gap-1 px-2.5 py-1 rounded bg-amber-500/20 border border-amber-400/40 text-amber-100 hover:bg-amber-500/30 font-semibold cursor-pointer"
              >
                <KeyRound className="h-3 w-3" />
                配置 SRE_APPROVER Token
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

        {/* 折叠表单：发起新评测 */}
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
              <div>
                <div className="text-[11px] text-slate-400 mb-1.5">
                  从已有故障单勾选（已选 {selectedIncidentIds.length} 项）：
                </div>
                <div className="max-h-32 overflow-y-auto grid grid-cols-1 md:grid-cols-2 gap-1.5 pr-1">
                  {incidents.slice(0, 12).map((inc) => {
                    const checked = selectedIncidentIds.includes(inc.id);
                    return (
                      <label
                        key={inc.id}
                        className={`flex items-center gap-2 rounded border px-2.5 py-1.5 text-xs cursor-pointer transition ${
                          checked
                            ? 'border-indigo-500/60 bg-indigo-950/30 text-white'
                            : 'border-slate-800 bg-slate-900/60 text-slate-300 hover:border-slate-700'
                        }`}
                      >
                        <input
                          type="checkbox"
                          checked={checked}
                          onChange={() => toggleIncidentPick(inc.id)}
                          className="accent-indigo-500"
                        />
                        <span className="truncate flex-1">{inc.title}</span>
                        <span className="text-[10px] font-mono text-slate-400">{inc.status}</span>
                      </label>
                    );
                  })}
                </div>
              </div>
            )}

            <div>
              <label className="block text-[11px] text-slate-400 mb-1">
                或直接填入 `incident_ids`（逗号或换行分隔）
              </label>
              <input
                type="text"
                value={manualIncidentIds}
                onChange={(e) => setManualIncidentIds(e.target.value)}
                placeholder="例如: 68caaee6-96ca-43a6-a436-a71c1a8b17a7, ..."
                className="w-full rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs font-mono text-slate-200 focus:outline-none focus:border-indigo-500"
              />
            </div>

            <div className="flex justify-end gap-2">
              <button
                type="button"
                onClick={() => setShowCreateForm(false)}
                className="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-300 cursor-pointer"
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

        {/* 批次筛选与服务端分页 */}
        {(runs.length > 0 || runsSearch) && (
          <div className="space-y-2 pt-1">
            <div className="flex flex-wrap items-center gap-3">
              <input
                type="text"
                data-testid="eval-runs-search"
                value={runsSearch}
                onChange={(e) => {
                  setRunsPage(1);
                  setRunsSearch(e.target.value);
                }}
                placeholder="搜索批次名称 / Prompt 版本 / 模型..."
                className="w-60 rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
              />
              <label className="text-xs font-medium text-slate-400">当前评测批次：</label>
              <select
                data-testid="eval-run-selector"
                value={selectedRunId}
                onChange={(e) => setSelectedRunId(e.target.value)}
                className="flex-1 min-w-[260px] rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
              >
                {runs.map((r) => (
                  <option key={r.id} value={r.id}>
                    [{isMockModelTag(r.model_tag) ? 'MOCK' : 'LIVE'}] {r.name} | {r.prompt_version} | {r.model_tag} | {r.status} |{' '}
                    {new Date(r.created_at).toLocaleString()}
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
        )}
      </section>

      {/* 空状态引导 */}
      {!loadingRuns && runs.length === 0 ? (
        <div
          data-testid="eval-empty-state"
          className="rounded-xl border border-dashed border-slate-700 bg-slate-900/40 p-10 text-center space-y-3"
        >
          <FlaskConical className="h-8 w-8 text-slate-500 mx-auto" />
          <div className="text-sm font-medium text-slate-200">暂无历史评测记录</div>
          <p className="text-xs text-slate-400 max-w-xl mx-auto">
            如需发起评测，请在顶栏切换至 <strong>SRE_APPROVER</strong> 角色并点击右上角「发起新评测」。
          </p>
        </div>
      ) : (
        selectedDetail && (
          <>
            {/* 2. QCP 核心指标卡片区 */}
            <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>Quality · 综合均分 &amp; 通过率</span>
                  <BarChart3 className="h-4 w-4 text-emerald-400" />
                </div>
                <div className="text-2xl font-bold text-white">
                  {Number(summary.avg_overall_score ?? 0).toFixed(2)}
                </div>
                <div
                  data-testid="eval-pass-rate"
                  className={`text-xs font-semibold ${passTone.text}`}
                >
                  通过率 {(passRateValue * 100).toFixed(1)}% ({summary.pass_count ?? 0}/{totalCases})
                  {passTone.hint ? ` · ${passTone.hint}` : ''}
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>Rule (60%) vs Judge (40%)</span>
                  <FlaskConical className="h-4 w-4 text-indigo-400" />
                </div>
                <div className="text-2xl font-bold text-white">
                  {Number(summary.avg_rule_score ?? 0).toFixed(1)}{' '}
                  <span className="text-slate-500 text-base font-normal">/</span>{' '}
                  {Number(summary.avg_judge_score ?? 0).toFixed(1)}
                </div>
                <div className="text-xs text-slate-400">
                  模型：<span className="text-slate-200">{selectedDetail.model_tag}</span> · Prompt：
                  <span className="text-indigo-300">{selectedDetail.prompt_version}</span>
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>Cost · 平均 Token &amp; 估算成本</span>
                  <Coins className="h-4 w-4 text-amber-400" />
                </div>
                <div className="text-2xl font-bold text-white">
                  {Math.round(Number(summary.avg_tokens ?? 0)).toLocaleString()}{' '}
                  <span className="text-xs font-normal text-slate-400">tok/case（估算）</span>
                </div>
                <div className="text-xs text-amber-300 font-mono">
                  模拟估算成本 ${Number(summary.total_cost_usd ?? 0).toFixed(6)}
                </div>
                <div className="text-[10px] text-slate-500">
                  按 Token 数估算，非真实 API 账单
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-1">
                <div className="flex items-center justify-between text-xs text-slate-400">
                  <span>Performance · 平均 / P95 耗时</span>
                  <Gauge className="h-4 w-4 text-cyan-400" />
                </div>
                <div className="text-2xl font-bold text-white">
                  {Number(summary.p95_duration_ms ?? 0).toFixed(1)}{' '}
                  <span className="text-xs font-normal text-slate-400">ms (P95)</span>
                </div>
                <div className="text-xs text-cyan-300">
                  平均耗时 {Number(summary.avg_duration_ms ?? 0).toFixed(1)} ms
                </div>
              </div>
            </section>

            {/* 3. 失败归因决策树分布与单题明细 */}
            <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h3 className="text-sm font-semibold text-white">
                  失败归因决策树分布与单题明细（服务端分页）
                </h3>
                <div className="flex items-center gap-2 text-xs">
                  <select
                    aria-label="明细排序字段"
                    value={casesSortBy}
                    onChange={(e) => {
                      setCasesPage(1);
                      setCasesSortBy(
                        e.target.value as 'created_at' | 'overall_score' | 'rule_score' | 'judge_score'
                      );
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
                  {(loadingDetail || loadingCases) && (
                    <span className="text-slate-400">加载明细中...</span>
                  )}
                </div>
              </div>

              {/* 5 类归因横向进度条（点击筛选下方明细） */}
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
                      title={count === 0 ? '该归因下暂无用例' : '点击筛选该归因的用例，再次点击取消'}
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

              {categoryFilter && (
                <div className="flex items-center justify-between rounded-lg border border-indigo-500/30 bg-indigo-950/20 px-3 py-2 text-xs text-indigo-200">
                  <span className="inline-flex items-center gap-1.5">
                    <Filter className="h-3.5 w-3.5" />
                    当前筛选：<strong>{categoryFilter}</strong>（{visibleCases.length}/
                    {selectedDetail.case_results.length} 条）
                  </span>
                  <button
                    type="button"
                    onClick={() => {
                      setCasesPage(1);
                      setCategoryFilter(null);
                    }}
                    className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200 cursor-pointer"
                  >
                    清除筛选
                  </button>
                </div>
              )}

              {/* eval_case_results 明细表 */}
              <div className="overflow-x-auto rounded-lg border border-slate-800">
                <table className="w-full text-left text-xs">
                  <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
                    <tr>
                      <th className="py-2.5 px-3">故障用例</th>
                      <th className="py-2.5 px-3">Rule 分</th>
                      <th className="py-2.5 px-3">Judge 分</th>
                      <th className="py-2.5 px-3">综合总分</th>
                      <th className="py-2.5 px-3">归因标签</th>
                      <th className="py-2.5 px-3">Judge 评语</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/80">
                    {visibleCases.map((c) => {
                      const style = getCategoryStyle(c.failure_category);
                      const isOpen = Boolean(expandedCaseIds[c.id]);
                      return (
                        <tr key={c.id} className="hover:bg-slate-800/30 align-top">
                          <td className="py-2.5 px-3">{renderCaseName(c.incident_id)}</td>
                          <td className="py-2.5 px-3 font-mono text-slate-200">
                            {c.rule_score.toFixed(1)}
                          </td>
                          <td className="py-2.5 px-3 font-mono text-slate-200">
                            {c.judge_score.toFixed(1)}
                          </td>
                          <td className="py-2.5 px-3 font-mono font-semibold text-white">
                            {c.overall_score.toFixed(2)}
                          </td>
                          <td className="py-2.5 px-3">
                            <span
                              className={`inline-block px-2 py-0.5 rounded text-[10px] font-semibold border ${style.badge}`}
                            >
                              {c.failure_category}
                            </span>
                          </td>
                          <td className="py-2.5 px-3">
                            <button
                              type="button"
                              onClick={() =>
                                setExpandedCaseIds((prev) => ({ ...prev, [c.id]: !isOpen }))
                              }
                              className="inline-flex items-center gap-1 text-indigo-300 hover:text-indigo-200 cursor-pointer"
                            >
                              {isOpen ? (
                                <ChevronDown className="h-3.5 w-3.5" />
                              ) : (
                                <ChevronRight className="h-3.5 w-3.5" />
                              )}
                              <span>{isOpen ? '收起评语' : '展开评语'}</span>
                            </button>
                            {isOpen && (
                              <div className="mt-2 rounded bg-slate-950 border border-slate-800 p-2.5 text-[11px] text-slate-300 space-y-1">
                                <div>{c.judge_rationale?.reasoning ?? '无评语'}</div>
                                {c.judge_rationale?.rubric_scores && (
                                  <div className="text-[10px] font-mono text-slate-400">
                                    logic={c.judge_rationale.rubric_scores.root_cause_logic ?? '-'} |
                                    evidence={c.judge_rationale.rubric_scores.evidence_citation_accuracy ?? '-'} |
                                    safety={c.judge_rationale.rubric_scores.remediation_safety ?? '-'}
                                  </div>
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

      {/* 4. 双版本回归对比区 */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <GitCompare className="h-4 w-4 text-cyan-400" />
            <h3 className="text-sm font-semibold text-white">双版本回归对比</h3>
          </div>
          <button
            type="button"
            data-testid="eval-compare-btn"
            disabled={comparing || completedRuns.length === 0}
            onClick={() => void handleCompare()}
            className="inline-flex items-center gap-1.5 px-3.5 py-1.5 rounded-lg bg-cyan-600 hover:bg-cyan-500 disabled:opacity-50 text-xs font-semibold text-white transition cursor-pointer"
          >
            <GitCompare className="h-3.5 w-3.5" />
            {comparing ? '对比中...' : '执行回归对比'}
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
              {completedRuns.map((r) => (
                <option key={r.id} value={r.id}>
                  {r.name} ({r.prompt_version} · {r.model_tag})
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
              {completedRuns.map((r) => (
                <option key={r.id} value={r.id}>
                  {r.name} ({r.prompt_version} · {r.model_tag})
                </option>
              ))}
            </select>
          </div>
        </div>

        {compareError && (
          <div className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-xs text-rose-200">
            {compareError}
          </div>
        )}

        {compareResult && (
          <div className="space-y-4">
            {/* 三项 Delta 卡片 */}
            <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                <div className="text-[11px] text-slate-400">quality_delta (质量变化)</div>
                <div
                  className={`text-xl font-bold font-mono mt-1 ${
                    compareResult.quality_delta > 0
                      ? 'text-emerald-400'
                      : compareResult.quality_delta < 0
                      ? 'text-rose-400'
                      : 'text-slate-200'
                  }`}
                >
                  {compareResult.quality_delta > 0 ? '+' : ''}
                  {compareResult.quality_delta.toFixed(2)}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                <div className="text-[11px] text-slate-400">cost_delta (模拟估算成本变化，非真实账单)</div>
                <div className="text-xl font-bold font-mono text-amber-300 mt-1">
                  {compareResult.cost_delta > 0 ? '+' : ''}
                  ${compareResult.cost_delta.toFixed(6)}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                <div className="text-[11px] text-slate-400">latency_delta_ms (耗时变化)</div>
                <div className="text-xl font-bold font-mono text-cyan-300 mt-1">
                  {compareResult.latency_delta_ms > 0 ? '+' : ''}
                  {compareResult.latency_delta_ms.toFixed(2)} ms
                </div>
              </div>
            </div>

            {/* 逐项指标 Delta 对比表 */}
            {metricDeltaRows.length > 0 && (
              <div
                data-testid="eval-metric-delta-table"
                className="overflow-x-auto rounded-lg border border-slate-800"
              >
                <div className="flex flex-wrap items-center gap-2 bg-slate-950/80 px-3 py-2 border-b border-slate-800 text-xs text-slate-300">
                  <span className="font-semibold text-white">逐项指标 Delta（Target − Base）</span>
                  {baseCompareDetail && <ModeBadge modelTag={baseCompareDetail.model_tag} />}
                  <span className="text-slate-500">vs</span>
                  {targetCompareDetail && <ModeBadge modelTag={targetCompareDetail.model_tag} />}
                </div>
                <table className="w-full text-left text-xs">
                  <thead className="bg-slate-950/60 text-slate-400 border-b border-slate-800">
                    <tr>
                      <th className="py-2 px-3">指标</th>
                      <th className="py-2 px-3">Base ({compareResult.base_prompt_version})</th>
                      <th className="py-2 px-3">Target ({compareResult.target_prompt_version})</th>
                      <th className="py-2 px-3">Delta</th>
                      <th className="py-2 px-3">结论</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/80">
                    {metricDeltaRows.map((m) => (
                      <tr key={m.key} className="hover:bg-slate-800/30">
                        <td className="py-2 px-3 text-slate-200">{m.label}</td>
                        <td className="py-2 px-3 font-mono text-slate-300">{m.fmt(m.base)}</td>
                        <td className="py-2 px-3 font-mono text-slate-100">{m.fmt(m.target)}</td>
                        <td
                          className={`py-2 px-3 font-mono font-semibold ${
                            m.tone === 'good'
                              ? 'text-emerald-400'
                              : m.tone === 'bad'
                              ? 'text-rose-400'
                              : 'text-slate-400'
                          }`}
                        >
                          {m.delta > 0 ? '+' : ''}
                          {m.key === 'cost'
                            ? m.delta.toFixed(6)
                            : m.key === 'pass'
                            ? `${m.delta.toFixed(1)}%`
                            : m.delta.toFixed(2)}
                        </td>
                        <td className="py-2 px-3">
                          {m.tone === 'good' && (
                            <span className="text-emerald-300">优化</span>
                          )}
                          {m.tone === 'bad' && <span className="text-rose-300">劣化</span>}
                          {m.tone === 'flat' && <span className="text-slate-500">持平</span>}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {/* 交集明细表 */}
            <div className="overflow-x-auto rounded-lg border border-slate-800">
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
                  <tr>
                    <th className="py-2 px-3">故障用例</th>
                    <th className="py-2 px-3">Base ({compareResult.base_prompt_version})</th>
                    <th className="py-2 px-3">Target ({compareResult.target_prompt_version})</th>
                    <th className="py-2 px-3">Delta</th>
                    <th className="py-2 px-3">回归判定</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80">
                  {compareRows.map((row) => (
                    <tr key={row.incidentId} className="hover:bg-slate-800/30">
                      <td className="py-2 px-3">{renderCaseName(row.incidentId)}</td>
                      <td className="py-2 px-3 font-mono text-slate-300">
                        {row.baseScore.toFixed(2)} ({row.baseCategory})
                      </td>
                      <td className="py-2 px-3 font-mono text-slate-100">
                        {row.targetScore.toFixed(2)} ({row.targetCategory})
                      </td>
                      <td
                        className={`py-2 px-3 font-mono font-semibold ${
                          row.delta > 0
                            ? 'text-emerald-400'
                            : row.delta < 0
                            ? 'text-rose-400'
                            : 'text-slate-400'
                        }`}
                      >
                        {row.delta > 0 ? '+' : ''}
                        {row.delta.toFixed(2)}
                      </td>
                      <td className="py-2 px-3">
                        {row.status === 'IMPROVED' && (
                          <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[10px] font-semibold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40">
                            <TrendingUp className="h-3 w-3" />
                            IMPROVED
                          </span>
                        )}
                        {row.status === 'REGRESSION' && (
                          <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[10px] font-semibold bg-rose-500/20 text-rose-300 border border-rose-500/40">
                            <TrendingDown className="h-3 w-3" />
                            REGRESSION
                          </span>
                        )}
                        {row.status === 'UNCHANGED' && (
                          <span className="px-2 py-0.5 rounded text-[10px] font-semibold bg-slate-800 text-slate-400 border border-slate-700">
                            UNCHANGED
                          </span>
                        )}
                      </td>
                    </tr>
                  ))}
                  {compareRows.length === 0 && (
                    <tr>
                      <td colSpan={5} className="py-4 text-center text-slate-400">
                        两个批次之间暂无交集 `incident_id`。
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
