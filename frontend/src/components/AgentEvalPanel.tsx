import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  AlertCircle,
  BarChart3,
  ChevronDown,
  ChevronRight,
  Coins,
  FlaskConical,
  Gauge,
  GitCompare,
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
  listEvalRuns,
  type EvalCaseResult,
  type EvalCompareResult,
  type EvalRunDetail,
  type EvalRunSummary,
} from '../api/eval';
import type { IncidentSummary, RoleType } from '../types';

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

interface AgentEvalPanelProps {
  token: string;
  activeRole: RoleType;
  incidents: IncidentSummary[];
}

export function AgentEvalPanel({ token, activeRole, incidents }: AgentEvalPanelProps) {
  const [runs, setRuns] = useState<EvalRunSummary[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string>('');
  const [selectedDetail, setSelectedDetail] = useState<EvalRunDetail | null>(null);
  const [loadingRuns, setLoadingRuns] = useState<boolean>(false);
  const [loadingDetail, setLoadingDetail] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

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

  const loadRuns = useCallback(async () => {
    setLoadingRuns(true);
    setError(null);
    try {
      const data = await listEvalRuns(token, 30);
      setRuns(data);
      if (data.length > 0) {
        setSelectedRunId((prev) => (prev && data.some((r) => r.id === prev) ? prev : data[0].id));
        const completed = data.filter((r) => r.status === 'COMPLETED');
        if (completed.length >= 2) {
          setTargetRunId((prev) => prev || completed[0].id);
          setBaseRunId((prev) => prev || completed[1].id);
        } else if (completed.length === 1) {
          setTargetRunId((prev) => prev || completed[0].id);
          setBaseRunId((prev) => prev || completed[0].id);
        }
      } else {
        setSelectedRunId('');
        setSelectedDetail(null);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoadingRuns(false);
    }
  }, [token]);

  useEffect(() => {
    void loadRuns();
  }, [loadRuns]);

  useEffect(() => {
    if (!selectedRunId) {
      setSelectedDetail(null);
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
      await loadRuns();
      setSelectedRunId(created.id);
      setSelectedDetail(created);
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

  const completedRuns = runs.filter((r) => r.status === 'COMPLETED');

  return (
    <div data-testid="agent-eval-panel" className="max-w-7xl mx-auto px-6 py-5 space-y-5">
      {/* 1. 顶部批次栏与发起评测操作 */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2.5">
            <FlaskConical className="h-5 w-5 text-indigo-400" />
            <div>
              <h2 className="text-sm font-semibold text-white">
                AgentEval 混合评分与版本回归对比中心
              </h2>
              <p className="text-xs text-slate-400">
                Rule Scorer (60%) + LLM-as-a-Judge (40%) · QCP 指标 · 失败归因决策树
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              data-testid="eval-refresh-btn"
              onClick={() => void loadRuns()}
              disabled={loadingRuns}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 disabled:opacity-50 text-xs font-medium text-slate-200 transition cursor-pointer"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loadingRuns ? 'animate-spin' : ''}`} />
              刷新批次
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
              发起新评测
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

        {/* 批次选择器 */}
        {runs.length > 0 && (
          <div className="flex flex-wrap items-center gap-3 pt-1">
            <label className="text-xs font-medium text-slate-400">当前评测批次：</label>
            <select
              data-testid="eval-run-selector"
              value={selectedRunId}
              onChange={(e) => setSelectedRunId(e.target.value)}
              className="flex-1 min-w-[260px] rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
            >
              {runs.map((r) => (
                <option key={r.id} value={r.id}>
                  {r.name} | {r.prompt_version} | {r.model_tag} | {r.status} |{' '}
                  {new Date(r.created_at).toLocaleString()}
                </option>
              ))}
            </select>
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
        )}
      </section>

      {/* 空状态引导 */}
      {!loadingRuns && runs.length === 0 ? (
        <div
          data-testid="eval-empty-state"
          className="rounded-xl border border-dashed border-slate-700 bg-slate-900/40 p-10 text-center space-y-3"
        >
          <FlaskConical className="h-8 w-8 text-slate-500 mx-auto" />
          <div className="text-sm font-medium text-slate-200">暂无历史 AgentEval 评测批次</div>
          <p className="text-xs text-slate-400 max-w-xl mx-auto">
            你可以在顶栏切换为 <strong>SRE_APPROVER</strong> 后点击右上角「发起新评测」，或在本地终端运行{' '}
            <code className="text-indigo-300 bg-slate-950 px-1.5 py-0.5 rounded">
              python scripts/run_eval_benchmark.py --report docs/EVAL_BENCHMARK_REPORT.md
            </code>{' '}
            一键生成双版本基准数据。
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
                <div className="text-xs text-emerald-300">
                  通过率 {(Number(summary.pass_rate ?? 0) * 100).toFixed(1)}% ({summary.pass_count ?? 0}/
                  {totalCases})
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
                  <span className="text-xs font-normal text-slate-400">tok/case</span>
                </div>
                <div className="text-xs text-amber-300 font-mono">
                  总估算成本 ${Number(summary.total_cost_usd ?? 0).toFixed(6)}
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
              <div className="flex items-center justify-between">
                <h3 className="text-sm font-semibold text-white">
                  失败归因决策树分布与单题明细
                </h3>
                {loadingDetail && <span className="text-xs text-slate-400">加载明细中...</span>}
              </div>

              {/* 5 类归因横向进度条 */}
              <div className="grid grid-cols-1 md:grid-cols-5 gap-3">
                {FAILURE_CATEGORIES.map((cat) => {
                  const count = Number(failureDist[cat.key] ?? 0);
                  const pct = totalCases > 0 ? Math.round((count / totalCases) * 100) : 0;
                  return (
                    <div
                      key={cat.key}
                      className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 space-y-2"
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
                    </div>
                  );
                })}
              </div>

              {/* eval_case_results 明细表 */}
              <div className="overflow-x-auto rounded-lg border border-slate-800">
                <table className="w-full text-left text-xs">
                  <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
                    <tr>
                      <th className="py-2.5 px-3">Incident ID</th>
                      <th className="py-2.5 px-3">Rule 分</th>
                      <th className="py-2.5 px-3">Judge 分</th>
                      <th className="py-2.5 px-3">综合总分</th>
                      <th className="py-2.5 px-3">归因标签</th>
                      <th className="py-2.5 px-3">Judge 评语</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/80">
                    {selectedDetail.case_results.map((c) => {
                      const style = getCategoryStyle(c.failure_category);
                      const isOpen = Boolean(expandedCaseIds[c.id]);
                      return (
                        <tr key={c.id} className="hover:bg-slate-800/30 align-top">
                          <td className="py-2.5 px-3 font-mono text-[11px] text-slate-300">
                            {c.incident_id}
                          </td>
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
            </section>
          </>
        )
      )}

      {/* 4. 双版本回归对比区 */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <GitCompare className="h-4 w-4 text-cyan-400" />
            <h3 className="text-sm font-semibold text-white">双版本回归对比（`/api/v1/eval/compare`）</h3>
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
                <div className="text-[11px] text-slate-400">cost_delta (单次成本变化)</div>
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

            {/* 交集明细表 */}
            <div className="overflow-x-auto rounded-lg border border-slate-800">
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
                  <tr>
                    <th className="py-2 px-3">Incident ID</th>
                    <th className="py-2 px-3">Base ({compareResult.base_prompt_version})</th>
                    <th className="py-2 px-3">Target ({compareResult.target_prompt_version})</th>
                    <th className="py-2 px-3">Delta</th>
                    <th className="py-2 px-3">回归判定</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80">
                  {compareRows.map((row) => (
                    <tr key={row.incidentId} className="hover:bg-slate-800/30">
                      <td className="py-2 px-3 font-mono text-[11px] text-slate-300">
                        {row.incidentId}
                      </td>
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
