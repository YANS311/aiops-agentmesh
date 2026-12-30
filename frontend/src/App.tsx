import { useCallback, useEffect, useState } from 'react';
import { NavLink, Navigate, Route, Routes, useNavigate } from 'react-router-dom';
import {
  Activity,
  AlertTriangle,
  Archive,
  BarChart3,
  Bot,
  CheckCircle2,
  Database,
  FlaskConical,
  Globe,
  KeyRound,
  Play,
  Scale,
  ShieldAlert,
  ShieldCheck,
  Terminal,
  XCircle,
} from 'lucide-react';
import {
  approveIncident,
  clearStoredRoleTokens,
  fetchA2APeers,
  fetchCurrentActor,
  fetchHealth,
  fetchIncidentDetail,
  fetchIncidents,
  fetchIncidentsPaged,
  fetchSkills,
  hasCustomRoleTokens,
  injectFault,
  loadStoredRoleTokens,
  rejectIncident,
  saveStoredRoleTokens,
  subscribeIncidentEvents,
  type StoredRoleTokens,
} from './api';
import { A2AConsolePage } from './components/A2AConsolePage';
import { AgentEvalPanel } from './components/AgentEvalPanel';
import { AuditAndObservabilityPage } from './components/AuditAndObservabilityPage';
import { CopilotPage } from './components/CopilotPage';
import { MathFormula } from './components/MathFormula';
import { ObservabilityPanel } from './components/ObservabilityPanel';
import { PaginationBar } from './components/PaginationBar';
import type {
  A2APeerOut,
  ActorInfo,
  ConsensusReport,
  HealthResponse,
  IncidentDetail,
  IncidentSummary,
  RoleType,
  ShapleyAttributionReport,
  SkillOut,
  TraceEvent,
} from './types';

const STATUS_BADGE_STYLES: Record<string, string> = {
  OPEN: 'bg-sky-500/20 text-sky-300 border-sky-500/40',
  TRIAGING: 'bg-indigo-500/20 text-indigo-300 border-indigo-500/40',
  DIAGNOSING: 'bg-cyan-500/20 text-cyan-300 border-cyan-500/40',
  NEEDS_HUMAN_REVIEW: 'bg-orange-500/20 text-orange-300 border-orange-500/50',
  PENDING_APPROVAL: 'bg-amber-500/20 text-amber-300 border-amber-500/50',
  EXECUTING_REMEDIATION: 'bg-purple-500/20 text-purple-300 border-purple-500/40',
  RESOLVED: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/50',
  REJECTED: 'bg-rose-500/20 text-rose-300 border-rose-500/40',
  FAILED: 'bg-red-500/20 text-red-300 border-red-500/50',
};

const OUTCOME_BADGE_STYLES: Record<string, { label: string; cls: string }> = {
  SIMULATED: {
    label: 'SIMULATED 模拟执行（未作用于真实生产）',
    cls: 'bg-sky-500/20 text-sky-200 border-sky-400/40',
  },
  VERIFIED: {
    label: 'VERIFIED 已后置验证',
    cls: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/50',
  },
  UNKNOWN: {
    label: 'UNKNOWN 待人工对账',
    cls: 'bg-orange-500/25 text-orange-200 border-orange-500/60',
  },
  FAILED: {
    label: 'FAILED 执行失败',
    cls: 'bg-red-500/25 text-red-200 border-red-500/60',
  },
};

const REFRESH_TRIGGER_EVENTS = new Set([
  'SKILL_MATCHED',
  'TOOL_RESULT',
  'NL_INCIDENT_CONFIRMED',
  'A2A_TASK_DELEGATED',
  'A2A_TASK_COMPLETED',
  'A2A_TASK_FAILED',
  'CONSENSUS_REACHED',
  'CONSENSUS_CONFLICT_ALERT',
  'REMEDIATION_PROPOSED',
  'APPROVAL_REQUIRED',
  'APPROVAL_GRANTED',
  'REMEDIATION_SIMULATED',
  'POST_CHECK_VERIFIED',
  'POST_CHECK_UNKNOWN_RECONCILE_REQUIRED',
  'POST_CHECK_FAILED',
  'HIGH_RISK_EXECUTED',
  'TRAJECTORY_ARCHIVED',
  'INCIDENT_RESOLVED',
  'APPROVAL_REJECTED',
  'INCIDENT_FAILED',
]);

export default function App() {
  const navigate = useNavigate();
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [skills, setSkills] = useState<SkillOut[]>([]);
  const [selectedFault, setSelectedFault] = useState<string>('db_connection_pool_exhausted');
  const [incidents, setIncidents] = useState<IncidentSummary[]>([]);
  const [pagedIncidents, setPagedIncidents] = useState<IncidentSummary[]>([]);
  const [incidentPage, setIncidentPage] = useState<number>(1);
  const [incidentPageSize, setIncidentPageSize] = useState<number>(8);
  const [incidentTotal, setIncidentTotal] = useState<number>(0);
  const [incidentTotalPages, setIncidentTotalPages] = useState<number>(0);
  const [incidentSearch, setIncidentSearch] = useState<string>('');
  const [incidentStatusFilter, setIncidentStatusFilter] = useState<string>('');
  const [incidentSortOrder, setIncidentSortOrder] = useState<'desc' | 'asc'>('desc');
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<IncidentDetail | null>(null);
  const [traces, setTraces] = useState<TraceEvent[]>([]);
  const [operatorName, setOperatorName] = useState<string>('sre-lead-01');
  const [approvalComment, setApprovalComment] = useState<string>(
    '已核对只读诊断证据，确认安全并放行执行。'
  );
  const [activeRole, setActiveRole] = useState<RoleType>(() => {
    if (typeof window === 'undefined') return 'VIEWER';
    const saved = window.sessionStorage.getItem('aiops_active_role');
    return saved === 'SRE_APPROVER' || saved === 'VIEWER' ? saved : 'VIEWER';
  });
  useEffect(() => {
    if (typeof window !== 'undefined') {
      window.sessionStorage.setItem('aiops_active_role', activeRole);
    }
  }, [activeRole]);
  const [actorInfo, setActorInfo] = useState<ActorInfo | null>(null);
  const [rbacBanner, setRbacBanner] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<boolean>(false);
  const [uiError, setUiError] = useState<string | null>(null);

  const [a2aPeers, setA2aPeers] = useState<A2APeerOut[]>([]);
  const [detailTab, setDetailTab] = useState<'overview' | 'observability'>('overview');

  // Runtime Bearer token configuration stored only in browser localStorage
  const [roleTokens, setRoleTokens] = useState<StoredRoleTokens>(() => loadStoredRoleTokens());
  const [customTokensActive, setCustomTokensActive] = useState<boolean>(() => hasCustomRoleTokens());
  const [showTokenModal, setShowTokenModal] = useState<boolean>(false);
  const [viewerTokenInput, setViewerTokenInput] = useState<string>('');
  const [approverTokenInput, setApproverTokenInput] = useState<string>('');
  const activeToken = roleTokens[activeRole];

  const openTokenModal = () => {
    setViewerTokenInput(customTokensActive ? roleTokens.VIEWER : '');
    setApproverTokenInput(customTokensActive ? roleTokens.SRE_APPROVER : '');
    setShowTokenModal(true);
  };

  const handleSaveTokens = (e: React.FormEvent) => {
    e.preventDefault();
    const updated = saveStoredRoleTokens(viewerTokenInput, approverTokenInput);
    setRoleTokens(updated);
    setCustomTokensActive(hasCustomRoleTokens());
    setUiError(null);
    setShowTokenModal(false);
  };

  const handleResetTokens = () => {
    const updated = clearStoredRoleTokens();
    setRoleTokens(updated);
    setCustomTokensActive(false);
    setViewerTokenInput('');
    setApproverTokenInput('');
    setUiError(null);
    setShowTokenModal(false);
  };

  const refreshListAndDetail = useCallback(
    async (targetId: string | null) => {
      const token = activeToken;
      try {
        const [paged, list] = await Promise.all([
          fetchIncidentsPaged(token, {
            page: incidentPage,
            page_size: incidentPageSize,
            status: incidentStatusFilter || undefined,
            q: incidentSearch || undefined,
            sort_by: 'created_at',
            sort_order: incidentSortOrder,
          }),
          fetchIncidents(token),
        ]);
        setPagedIncidents(paged.items);
        setIncidentTotal(paged.total);
        setIncidentTotalPages(paged.total_pages);
        setIncidents(list);
        if (targetId) {
          const d = await fetchIncidentDetail(targetId, token);
          setDetail(d);
        }
      } catch (err) {
        setUiError(err instanceof Error ? err.message : String(err));
      }
    },
    [activeToken, incidentPage, incidentPageSize, incidentStatusFilter, incidentSearch, incidentSortOrder]
  );

  useEffect(() => {
    let active = true;
    fetchIncidentsPaged(activeToken, {
      page: incidentPage,
      page_size: incidentPageSize,
      status: incidentStatusFilter || undefined,
      q: incidentSearch || undefined,
      sort_by: 'created_at',
      sort_order: incidentSortOrder,
    })
      .then((paged) => {
        if (!active) return;
        setPagedIncidents(paged.items);
        setIncidentTotal(paged.total);
        setIncidentTotalPages(paged.total_pages);
        if (paged.items.length > 0) {
          setSelectedId((prev) => prev ?? paged.items[0].id);
        }
      })
      .catch((err) => {
        if (active) setUiError(err instanceof Error ? err.message : String(err));
      });
    return () => {
      active = false;
    };
  }, [activeToken, incidentPage, incidentPageSize, incidentStatusFilter, incidentSearch, incidentSortOrder]);

  useEffect(() => {
    let active = true;
    void fetchHealth()
      .then((h) => {
        if (active) setHealth(h);
      })
      .catch(() => {
        // Ignore transient health check errors
      });
    const token = activeToken;
    (async () => {
      try {
        const [s, list, peers] = await Promise.all([
          fetchSkills(token),
          fetchIncidents(token),
          fetchA2APeers(token),
        ]);
        if (!active) return;
        setSkills(s);
        setIncidents(list);
        setA2aPeers(peers);
        if (list.length > 0) {
          setSelectedId((prev) => prev ?? list[0].id);
        }
      } catch (err) {
        if (active) {
          setUiError(err instanceof Error ? err.message : String(err));
        }
      }
    })();
    return () => {
      active = false;
    };
  }, [activeToken]);

  useEffect(() => {
    let active = true;
    const token = activeToken;
    void fetchCurrentActor(token)
      .then((info) => {
        if (!active) return;
        setActorInfo(info);
        setOperatorName(info.actor_id);
        setRbacBanner(null);
      })
      .catch((err) => {
        if (active) {
          setUiError(err instanceof Error ? err.message : String(err));
        }
      });
    return () => {
      active = false;
    };
  }, [activeToken]);

  useEffect(() => {
    if (!selectedId) {
      setDetail(null);
      setTraces([]);
      return;
    }

    let cancelled = false;
    let pollTimer: number | null = null;
    setTraces([]);

    const startRestFallbackPolling = () => {
      if (cancelled || pollTimer !== null) return;
      pollTimer = window.setInterval(() => {
        if (!cancelled) {
          void refreshListAndDetail(selectedId);
        }
      }, 2500);
    };

    void refreshListAndDetail(selectedId);

    const token = activeToken;
    const unsubscribe = subscribeIncidentEvents(
      selectedId,
      token,
      (parsed) => {
        if (cancelled) return;
        setTraces((prev) => {
          if (prev.some((item) => item.id === parsed.id)) {
            return prev;
          }
          return [...prev, parsed].sort((a, b) => a.id - b.id);
        });
        if (REFRESH_TRIGGER_EVENTS.has(parsed.event_type)) {
          void refreshListAndDetail(selectedId);
        }
      },
      () => {
        if (!cancelled) {
          if (pollTimer !== null) {
            window.clearInterval(pollTimer);
            pollTimer = null;
          }
          void refreshListAndDetail(selectedId);
        }
      },
      () => {
        // SSE unavailable / dropped (e.g. proxy or tunnel timeout) -> degrade gracefully to REST polling
        startRestFallbackPolling();
      }
    );

    return () => {
      cancelled = true;
      if (pollTimer !== null) {
        window.clearInterval(pollTimer);
      }
      unsubscribe();
    };
  }, [selectedId, activeToken, refreshListAndDetail]);

  const handleInjectFault = async () => {
    setBusyAction(true);
    setUiError(null);
    try {
      const created = await injectFault(selectedFault, activeToken);
      setSelectedId(created.id);
      await refreshListAndDetail(created.id);
    } catch (err) {
      setUiError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusyAction(false);
    }
  };

  const handleApprove = async () => {
    if (!selectedId) return;
    setUiError(null);
    if (activeRole !== 'SRE_APPROVER') {
      setRbacBanner(
        `权限不足（RBAC 拦截）：当前身份 ${actorInfo?.actor_id ?? 'viewer-demo-01'} (VIEWER) 无权执行高危审批，请先在顶栏切换为 SRE_APPROVER。`
      );
      return;
    }
    setRbacBanner(null);
    setBusyAction(true);
    try {
      const updated = await approveIncident(
        selectedId,
        actorInfo?.actor_id ?? operatorName,
        activeToken,
        approvalComment.trim() || undefined
      );
      setDetail(updated);
      await refreshListAndDetail(selectedId);
    } catch (err) {
      setUiError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusyAction(false);
    }
  };

  const handleReject = async () => {
    if (!selectedId) return;
    setUiError(null);
    if (activeRole !== 'SRE_APPROVER') {
      setRbacBanner(
        `权限不足（RBAC 拦截）：当前身份 ${actorInfo?.actor_id ?? 'viewer-demo-01'} (VIEWER) 无权拒绝高危审批，请先在顶栏切换为 SRE_APPROVER。`
      );
      return;
    }
    setRbacBanner(null);
    setBusyAction(true);
    try {
      const updated = await rejectIncident(
        selectedId,
        actorInfo?.actor_id ?? operatorName,
        activeToken,
        '已由人工操作员拒绝执行'
      );
      setDetail(updated);
      await refreshListAndDetail(selectedId);
    } catch (err) {
      setUiError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusyAction(false);
    }
  };

  const evidence = (detail?.blackboard?.evidence ?? {}) as Record<string, unknown>;
  const matchedSkill = (detail?.blackboard?.matched_skill ?? null) as Record<string, string> | null;
  const consensusReport = ((detail?.trajectory?.trajectory_doc?.consensus_report ??
    detail?.blackboard?.consensus_report ??
    null) as ConsensusReport | null);
  const shapleyAttribution = ((detail?.trajectory?.trajectory_doc?.shapley_attribution ??
    detail?.blackboard?.shapley_attribution ??
    null) as ShapleyAttributionReport | null);
  const executionOutcome = ((detail?.approval?.execution_result?.execution_outcome ??
    detail?.blackboard?.execution_outcome ??
    null) as string | null);

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 flex flex-col">
      {/* Top Control Bar */}
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur px-6 py-4">
        <div className="max-w-7xl mx-auto flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="h-9 w-9 rounded-lg bg-indigo-500/20 border border-indigo-400/40 flex items-center justify-center">
              <Activity className="h-5 w-5 text-indigo-400" />
            </div>
            <div>
              <h1 className="text-lg font-semibold tracking-tight text-white">
                AgentMesh AIOps 智能排障控制台
              </h1>
              <p className="text-xs text-slate-400">
                PG16 SKIP LOCKED 事务队列 • Redis Streams（Consumer Group + ACK）• Fail-Closed 人工审批门禁
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-3">
            {/* RBAC Role Switcher */}
            <div
              data-testid="rbac-role-switcher"
              className="flex items-center rounded-lg bg-slate-800 border border-slate-700 p-0.5 text-xs"
            >
              <button
                type="button"
                data-testid="role-viewer-btn"
                onClick={() => setActiveRole('VIEWER')}
                className={`px-2.5 py-1 rounded-md font-medium transition cursor-pointer ${
                  activeRole === 'VIEWER'
                    ? 'bg-amber-500/25 text-amber-200 border border-amber-400/40'
                    : 'text-slate-400 hover:text-slate-200'
                }`}
              >
                VIEWER
              </button>
              <button
                type="button"
                data-testid="role-approver-btn"
                onClick={() => setActiveRole('SRE_APPROVER')}
                className={`px-2.5 py-1 rounded-md font-medium transition cursor-pointer ${
                  activeRole === 'SRE_APPROVER'
                    ? 'bg-emerald-500/25 text-emerald-200 border border-emerald-400/40'
                    : 'text-slate-400 hover:text-slate-200'
                }`}
              >
                SRE_APPROVER
              </button>
            </div>

            <button
              type="button"
              data-testid="auth-token-config-btn"
              onClick={openTokenModal}
              className={`inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium border transition cursor-pointer ${
                customTokensActive
                  ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40 hover:bg-emerald-500/25'
                  : 'bg-slate-800 text-slate-200 border-slate-700 hover:bg-slate-700'
              }`}
              title="配置浏览器本地保存的 VIEWER / SRE_APPROVER Bearer Token"
            >
              <KeyRound className="h-3.5 w-3.5" />
              <span>{customTokensActive ? '已配置生产 Token' : '认证配置'}</span>
            </button>

            <div
              data-testid="health-badge"
              className="flex items-center gap-2 px-3 py-1.5 rounded-full text-xs font-medium bg-slate-800 border border-slate-700"
            >
              <Database className="h-3.5 w-3.5 text-emerald-400" />
              <span>
                {health
                  ? `PG16: ${health.postgres} | Redis: ${health.redis}`
                  : '正在检查基础设施...'}
              </span>
            </div>

            <select
              aria-label="故障场景预设"
              value={selectedFault}
              onChange={(e) => setSelectedFault(e.target.value)}
              className="bg-slate-800 border border-slate-700 rounded-lg px-3 py-2 text-sm text-slate-100 focus:outline-none focus:ring-2 focus:ring-indigo-500"
            >
              {skills.length > 0 ? (
                skills.map((sk) => (
                  <option key={sk.fault_type} value={sk.fault_type}>
                    [{sk.default_severity}] {sk.fault_type}
                  </option>
                ))
              ) : (
                <option value="db_connection_pool_exhausted">
                  [P0] db_connection_pool_exhausted
                </option>
              )}
            </select>

            <button
              type="button"
              data-testid="inject-fault-btn"
              onClick={handleInjectFault}
              disabled={busyAction}
              className="inline-flex items-center gap-2 px-4 py-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 disabled:opacity-50 text-sm font-medium text-white transition cursor-pointer"
            >
              <Play className="h-4 w-4" />
              注入故障告警
            </button>
          </div>
        </div>
      </header>

      {/* Sidebar + Route Content Shell */}
      <div className="flex-1 flex flex-col lg:flex-row">
        <aside
          data-testid="app-sidebar"
          className="lg:w-56 shrink-0 border-b lg:border-b-0 lg:border-r border-slate-800 bg-slate-900/50 p-3 flex lg:flex-col gap-1.5 overflow-x-auto"
        >
          <NavLink
            to="/incidents"
            data-testid="nav-incidents"
            className={({ isActive }) =>
              `inline-flex items-center gap-2.5 px-3 py-2 rounded-lg text-xs font-semibold whitespace-nowrap transition ${
                isActive
                  ? 'bg-indigo-600 text-white shadow-sm'
                  : 'text-slate-300 hover:bg-slate-800/80 hover:text-white'
              }`
            }
          >
            <Terminal className="h-4 w-4 shrink-0" />
            <span>故障排障控制台</span>
          </NavLink>
          <NavLink
            to="/copilot"
            data-testid="nav-copilot"
            className={({ isActive }) =>
              `inline-flex items-center gap-2.5 px-3 py-2 rounded-lg text-xs font-semibold whitespace-nowrap transition ${
                isActive
                  ? 'bg-indigo-600 text-white shadow-sm'
                  : 'text-slate-300 hover:bg-slate-800/80 hover:text-white'
              }`
            }
          >
            <Bot className="h-4 w-4 shrink-0" />
            <span>AI 排障 Copilot</span>
          </NavLink>
          <NavLink
            to="/eval"
            data-testid="nav-eval"
            className={({ isActive }) =>
              `inline-flex items-center gap-2.5 px-3 py-2 rounded-lg text-xs font-semibold whitespace-nowrap transition ${
                isActive
                  ? 'bg-indigo-600 text-white shadow-sm'
                  : 'text-slate-300 hover:bg-slate-800/80 hover:text-white'
              }`
            }
          >
            <FlaskConical className="h-4 w-4 shrink-0" />
            <span>AgentEval 评测中心</span>
          </NavLink>
          <NavLink
            to="/a2a"
            data-testid="nav-a2a"
            className={({ isActive }) =>
              `inline-flex items-center gap-2.5 px-3 py-2 rounded-lg text-xs font-semibold whitespace-nowrap transition ${
                isActive
                  ? 'bg-indigo-600 text-white shadow-sm'
                  : 'text-slate-300 hover:bg-slate-800/80 hover:text-white'
              }`
            }
          >
            <Globe className="h-4 w-4 shrink-0" />
            <span>A2A 协作与连通性</span>
          </NavLink>
          <NavLink
            to="/observability"
            data-testid="nav-observability"
            className={({ isActive }) =>
              `inline-flex items-center gap-2.5 px-3 py-2 rounded-lg text-xs font-semibold whitespace-nowrap transition ${
                isActive
                  ? 'bg-indigo-600 text-white shadow-sm'
                  : 'text-slate-300 hover:bg-slate-800/80 hover:text-white'
              }`
            }
          >
            <ShieldCheck className="h-4 w-4 shrink-0" />
            <span>审计轨迹与可观测</span>
          </NavLink>
        </aside>

        <div className="flex-1 min-w-0">
          {uiError && (
            <div className="max-w-7xl w-full mx-auto px-6 pt-4">
              <div
                data-testid="global-ui-error"
                className="rounded-lg border border-red-500/40 bg-red-500/10 px-4 py-3 text-sm text-red-200 flex flex-wrap items-center justify-between gap-2"
              >
                <span>{uiError}</span>
                {uiError.includes('401') && (
                  <button
                    type="button"
                    onClick={openTokenModal}
                    className="inline-flex items-center gap-1.5 px-3 py-1 rounded-md bg-amber-500/20 border border-amber-400/40 text-xs font-semibold text-amber-200 hover:bg-amber-500/30 cursor-pointer"
                  >
                    <KeyRound className="h-3.5 w-3.5" />
                    填入生产 Token
                  </button>
                )}
              </div>
            </div>
          )}

          <Routes>
            <Route path="/" element={<Navigate to="/incidents" replace />} />
            <Route
              path="/copilot"
              element={
                <CopilotPage
                  token={activeToken}
                  activeRole={activeRole}
                  actorInfo={actorInfo}
                  onOpenTokenModal={openTokenModal}
                  onSwitchRole={(role) => setActiveRole(role)}
                  onOpenIncidentForApproval={(incId) => {
                    setSelectedId(incId);
                    void refreshListAndDetail(incId);
                    navigate('/incidents');
                  }}
                />
              }
            />
            <Route
              path="/eval"
              element={
                <AgentEvalPanel
                  token={activeToken}
                  activeRole={activeRole}
                  actorRole={actorInfo?.role ?? null}
                  onOpenTokenModal={openTokenModal}
                  incidents={incidents}
                />
              }
            />
            <Route
              path="/a2a"
              element={
                <A2AConsolePage
                  token={activeToken}
                  activeRole={activeRole}
                  actorInfo={actorInfo}
                  a2aPeers={a2aPeers}
                  onPeersUpdated={setA2aPeers}
                  onIncidentCreated={(incId) => {
                    setSelectedId(incId);
                    void refreshListAndDetail(incId);
                    navigate('/incidents');
                  }}
                  onError={setUiError}
                />
              }
            />
            <Route
              path="/observability"
              element={
                <AuditAndObservabilityPage
                  token={activeToken}
                  incidents={incidents}
                  initialIncidentId={selectedId}
                />
              }
            />
            <Route
              path="/incidents"
              element={
                <>

      {/* Main Content */}
      <main className="max-w-7xl w-full mx-auto flex-1 grid grid-cols-1 lg:grid-cols-12 gap-6 p-6">
        {/* Left Incident Queue Sidebar (Server-side Paginated) */}
        <aside className="lg:col-span-4 flex flex-col gap-3">
          <div className="flex items-center justify-between">
            <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
              故障事件列表 ({incidentTotal})
            </h2>
            <select
              aria-label="故障单排序"
              value={incidentSortOrder}
              onChange={(e) => {
                setIncidentPage(1);
                setIncidentSortOrder(e.target.value as 'asc' | 'desc');
              }}
              className="rounded bg-slate-900 border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300"
            >
              <option value="desc">最新优先</option>
              <option value="asc">最早优先</option>
            </select>
          </div>

          <div className="grid grid-cols-2 gap-2">
            <input
              type="text"
              data-testid="incidents-search-input"
              value={incidentSearch}
              onChange={(e) => {
                setIncidentPage(1);
                setIncidentSearch(e.target.value);
              }}
              placeholder="搜索标题 / 服务..."
              className="rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
            />
            <select
              aria-label="故障状态筛选"
              data-testid="incidents-status-filter"
              value={incidentStatusFilter}
              onChange={(e) => {
                setIncidentPage(1);
                setIncidentStatusFilter(e.target.value);
              }}
              className="rounded-lg bg-slate-900 border border-slate-700 px-2.5 py-1.5 text-xs text-slate-200"
            >
              <option value="">全部状态</option>
              <option value="OPEN">OPEN</option>
              <option value="PENDING_APPROVAL">PENDING_APPROVAL</option>
              <option value="NEEDS_HUMAN_REVIEW">NEEDS_HUMAN_REVIEW</option>
              <option value="RESOLVED">RESOLVED</option>
              <option value="REJECTED">REJECTED</option>
              <option value="FAILED">FAILED</option>
            </select>
          </div>

          <div
            data-testid="incident-list"
            className="flex flex-col gap-2.5 max-h-[68vh] overflow-y-auto pr-1"
          >
            {pagedIncidents.length === 0 ? (
              <div className="rounded-xl border border-dashed border-slate-800 p-6 text-center text-sm text-slate-500">
                暂无匹配的故障单，可调整筛选条件或点击右上角 <strong>注入故障告警</strong>。
              </div>
            ) : (
              pagedIncidents.map((inc) => {
                const isSelected = inc.id === selectedId;
                return (
                  <button
                    key={inc.id}
                    type="button"
                    onClick={() => setSelectedId(inc.id)}
                    className={`text-left rounded-xl border p-3.5 transition cursor-pointer ${
                      isSelected
                        ? 'bg-slate-800/90 border-indigo-500/70 shadow-lg shadow-indigo-950/30'
                        : 'bg-slate-900/60 border-slate-800 hover:border-slate-700'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2 mb-1.5">
                      <span className="text-xs font-mono px-2 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700">
                        {inc.severity} • {inc.service_name}
                      </span>
                      <span
                        className={`text-[11px] font-semibold px-2 py-0.5 rounded-full border ${
                          STATUS_BADGE_STYLES[inc.status] ?? 'bg-slate-700 text-slate-200'
                        }`}
                      >
                        {inc.status}
                      </span>
                    </div>
                    <div className="text-sm font-medium text-slate-100 line-clamp-2">
                      {inc.title}
                    </div>
                  </button>
                );
              })
            )}
          </div>
          <PaginationBar
            page={incidentPage}
            pageSize={incidentPageSize}
            total={incidentTotal}
            totalPages={incidentTotalPages}
            onPageChange={setIncidentPage}
            onPageSizeChange={(sz) => {
              setIncidentPage(1);
              setIncidentPageSize(sz);
            }}
            pageSizeOptions={[5, 8, 15, 30]}
            testIdPrefix="incidents"
          />
        </aside>

        {/* Right Incident Detail Workspace */}
        <section className="lg:col-span-8 flex flex-col gap-5">
          {!detail ? (
            <div className="rounded-xl border border-slate-800 bg-slate-900/40 p-12 text-center text-slate-400">
              请从左侧选择一个故障事件，或点击右上角注入新故障告警以查看实时多智能体排障过程。
            </div>
          ) : (
            <>
              {/* Incident Summary & State Machine Header */}
              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div>
                    <div className="flex items-center gap-2 text-xs text-slate-400 mb-1">
                      <span className="font-mono">{detail.id}</span>
                      {matchedSkill && (
                        <span className="px-2 py-0.5 rounded bg-indigo-500/15 text-indigo-300 border border-indigo-500/30">
                          Runbook Skill: {matchedSkill.skill_id}
                        </span>
                      )}
                    </div>
                    <h2 className="text-xl font-semibold text-white">{detail.title}</h2>
                  </div>

                  <div className="flex flex-wrap items-center gap-2">
                    {executionOutcome && OUTCOME_BADGE_STYLES[executionOutcome] && (
                      <span
                        data-testid="execution-outcome-badge"
                        className={`px-2.5 py-1 rounded-full text-[11px] font-semibold border ${OUTCOME_BADGE_STYLES[executionOutcome].cls}`}
                      >
                        {OUTCOME_BADGE_STYLES[executionOutcome].label}
                      </span>
                    )}
                    <span
                      data-testid="incident-status-badge"
                      className={`px-3 py-1 rounded-full text-xs font-bold tracking-wide border ${
                        STATUS_BADGE_STYLES[detail.status] ?? 'bg-slate-700 text-slate-200'
                      }`}
                    >
                      {detail.status}
                    </span>
                  </div>
                </div>

                {detail.root_cause_summary && (
                  <div className="mt-4 rounded-lg bg-slate-950/70 border border-slate-800 p-3.5 text-sm text-slate-200">
                    <span className="font-semibold text-indigo-300">根因分析：</span>
                    {detail.root_cause_summary}
                  </div>
                )}

                {/* Agent Task Progress Strip */}
                <div className="mt-4 grid grid-cols-2 sm:grid-cols-5 gap-2">
                  {detail.tasks.map((t) => (
                    <div
                      key={t.id}
                      className="rounded-lg border border-slate-800 bg-slate-950/60 px-2.5 py-2"
                    >
                      <div className="text-[11px] font-semibold text-slate-300 truncate">
                        {t.agent_role}
                      </div>
                      <div className="text-[11px] text-slate-400 mt-0.5">{t.status}</div>
                    </div>
                  ))}
                </div>

                {/* Workspace Sub-Tab Switcher: Overview vs Full-Trace Observability */}
                <div className="mt-4 pt-3 border-t border-slate-800 flex items-center gap-2">
                  <button
                    type="button"
                    data-testid="tab-incident-overview"
                    onClick={() => setDetailTab('overview')}
                    className={`px-3 py-1.5 rounded-lg text-xs font-semibold transition cursor-pointer ${
                      detailTab === 'overview'
                        ? 'bg-indigo-600 text-white'
                        : 'bg-slate-800/70 text-slate-300 hover:bg-slate-800'
                    }`}
                  >
                    排障详情、共识与审批
                  </button>
                  <button
                    type="button"
                    data-testid="tab-incident-observability"
                    onClick={() => setDetailTab('observability')}
                    className={`inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-semibold transition cursor-pointer ${
                      detailTab === 'observability'
                        ? 'bg-cyan-600 text-white'
                        : 'bg-slate-800/70 text-slate-300 hover:bg-slate-800'
                    }`}
                  >
                    <Activity className="h-3.5 w-3.5" />
                    全链路追踪 &amp; 日志
                  </button>
                </div>
              </div>

              {detailTab === 'observability' ? (
                <ObservabilityPanel
                  incidentId={detail.id}
                  token={activeToken}
                  incidentStatus={detail.status}
                />
              ) : (
                <>

              {/* Human-in-the-Loop Fail-Closed Approval Gate */}
              {detail.status === 'PENDING_APPROVAL' && detail.approval?.status === 'PENDING' && (
                <div
                  data-testid="approval-card"
                  className="rounded-xl border-2 border-amber-500/60 bg-amber-950/20 p-5 shadow-lg shadow-amber-950/20"
                >
                  <div className="flex items-center gap-2.5 text-amber-300 font-semibold text-base mb-2">
                    <ShieldAlert className="h-5 w-5" />
                    <span>高危写操作门禁 — 需人工审批放行（Fail-Closed）</span>
                  </div>
                  <p className="text-xs text-amber-200/80 mb-3">
                    只读诊断已自动放行；当前{' '}
                    <span className="font-semibold">{detail.approval.risk_level}</span> 级高危写入操作已强制挂起，等待运维人员确认后方可执行。
                  </p>

                  <div className="rounded-lg bg-slate-950 border border-slate-800 p-3 mb-3">
                    <div className="text-[11px] uppercase tracking-wider text-slate-400 mb-1 flex items-center gap-1.5">
                      <Terminal className="h-3.5 w-3.5 text-amber-400" />
                      待执行修复命令
                    </div>
                    <pre className="text-xs font-mono text-emerald-300 whitespace-pre-wrap">
                      {detail.approval.proposed_command}
                    </pre>
                  </div>

                  {Array.isArray(detail.approval.action_plan?.approved_targets) && (
                    <div
                      data-testid="approved-targets-panel"
                      className="rounded-lg bg-slate-950 border border-amber-500/30 p-3 mb-3 text-xs"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2 text-amber-300 font-medium mb-1.5">
                        <span>
                          授权目标绑定清单（共{' '}
                          {String(
                            detail.approval.action_plan?.approved_target_count ??
                              detail.approval.action_plan.approved_targets.length
                          )}{' '}
                          个目标）
                        </span>
                        <span className="font-mono text-[11px] text-slate-400">
                          实例: {String(detail.approval.action_plan?.database_instance ?? 'N/A')} · 库:{' '}
                          {String(detail.approval.action_plan?.database_name ?? 'N/A')}
                        </span>
                      </div>
                      {detail.approval.action_plan.approved_targets.length === 0 ? (
                        <div className="text-rose-300">
                          当前未锁定任何可信授权目标（Fail-Closed：高危真实写操作将被拒绝）
                        </div>
                      ) : (
                        <div className="space-y-1 font-mono text-[11px] text-slate-200">
                          {(
                            detail.approval.action_plan.approved_targets as Array<
                              Record<string, unknown>
                            >
                          ).map((tgt, idx) => (
                            <div
                              key={idx}
                              className="rounded bg-slate-900/80 border border-slate-800 px-2.5 py-1 flex flex-wrap gap-x-3 gap-y-0.5"
                            >
                              {tgt.pid !== undefined && <span>PID={String(tgt.pid)}</span>}
                              {tgt.backend_start !== undefined && (
                                <span>backend_start={String(tgt.backend_start)}</span>
                              )}
                              {tgt.application_name !== undefined && (
                                <span>app={String(tgt.application_name)}</span>
                              )}
                              {tgt.usename !== undefined && <span>user={String(tgt.usename)}</span>}
                              {tgt.target_resource !== undefined && (
                                <span>resource={String(tgt.target_resource)}</span>
                              )}
                            </div>
                          ))}
                        </div>
                      )}
                    </div>
                  )}

                  <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 mb-4">
                    <div>
                      <label className="block text-xs text-slate-400 mb-1">审批人</label>
                      <input
                        type="text"
                        value={operatorName}
                        onChange={(e) => setOperatorName(e.target.value)}
                        className="w-full rounded-lg bg-slate-900 border border-slate-700 px-3 py-1.5 text-sm text-white"
                      />
                    </div>
                    <div>
                      <label className="block text-xs text-slate-400 mb-1">审批备注</label>
                      <input
                        type="text"
                        value={approvalComment}
                        onChange={(e) => setApprovalComment(e.target.value)}
                        className="w-full rounded-lg bg-slate-900 border border-slate-700 px-3 py-1.5 text-sm text-white"
                      />
                    </div>
                  </div>

                  <div className="flex flex-wrap items-center gap-3">
                    <button
                      type="button"
                      data-testid="approve-btn"
                      onClick={handleApprove}
                      disabled={busyAction}
                      className="inline-flex items-center gap-2 px-4 py-2 rounded-lg bg-emerald-600 hover:bg-emerald-500 disabled:opacity-50 text-sm font-semibold text-white transition cursor-pointer"
                    >
                      <ShieldCheck className="h-4 w-4" />
                      批准并执行修复
                    </button>

                    <button
                      type="button"
                      data-testid="reject-btn"
                      onClick={handleReject}
                      disabled={busyAction}
                      className="inline-flex items-center gap-2 px-4 py-2 rounded-lg bg-rose-600/80 hover:bg-rose-500 disabled:opacity-50 text-sm font-semibold text-white transition cursor-pointer"
                    >
                      <XCircle className="h-4 w-4" />
                      拒绝执行
                    </button>
                  </div>

                  {rbacBanner && (
                    <div
                      data-testid="rbac-denied-banner"
                      className="mt-3 rounded-lg border border-rose-500/50 bg-rose-950/40 px-3.5 py-2.5 text-xs text-rose-200"
                    >
                      {rbacBanner}
                    </div>
                  )}
                </div>
              )}

              {/* Multi-Agent Consensus Arbiter & Exact Shapley Attribution Panel */}
              {consensusReport && (
                <div
                  data-testid="consensus-shapley-panel"
                  className="rounded-xl border border-slate-800 bg-slate-900/70 p-5 space-y-4"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                      <Scale className="h-4 w-4 text-cyan-400" />
                      多智能体共识仲裁 &amp; Shapley 贡献度归因
                    </h3>
                    <div className="flex flex-wrap items-center gap-2 text-xs">
                      <span
                        data-testid="consensus-status-badge"
                        className={`px-2.5 py-0.5 rounded-full font-semibold border ${
                          consensusReport.status === 'CONSENSUS_REACHED'
                            ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                            : 'bg-orange-500/20 text-orange-300 border-orange-500/50'
                        }`}
                      >
                        {consensusReport.status === 'CONSENSUS_REACHED'
                          ? '共识达成 (CONSENSUS_REACHED)'
                          : '共识冲突拦截 (CONFLICT_FAIL_CLOSED)'}
                      </span>
                      <span className="px-2 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700 font-mono">
                        置信度 {(consensusReport.consensus_confidence * 100).toFixed(1)}%
                      </span>
                      <span className="px-2 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700 font-mono">
                        一致率 {(consensusReport.agreement_ratio * 100).toFixed(1)}%
                      </span>
                    </div>
                  </div>

                  <div
                    className={`rounded-lg border px-3.5 py-2.5 text-xs ${
                      consensusReport.status === 'CONSENSUS_REACHED'
                        ? 'border-cyan-500/30 bg-cyan-950/20 text-cyan-100'
                        : 'border-orange-500/40 bg-orange-950/30 text-orange-200'
                    }`}
                  >
                    <strong>仲裁结论：</strong>
                    {consensusReport.reason}
                  </div>

                  {/* Independent Specialist Hypotheses */}
                  <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
                    {(consensusReport.hypotheses ?? []).map((hyp) => {
                      const evSrc = hyp.evidence_source ?? 'MOCK';
                      return (
                        <div
                          key={hyp.agent_id}
                          data-testid={`hypothesis-card-${hyp.agent_id}`}
                          className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 space-y-2"
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="text-xs font-mono font-semibold text-indigo-300">
                              {hyp.agent_id}
                            </span>
                            <div className="flex items-center gap-1.5">
                              <span
                                className={`text-[10px] font-semibold px-1.5 py-0.5 rounded border ${
                                  evSrc === 'LIVE'
                                    ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                                    : evSrc === 'UNAVAILABLE'
                                      ? 'bg-rose-500/15 text-rose-300 border-rose-500/40'
                                      : 'bg-slate-800 text-amber-200 border-amber-500/30'
                                }`}
                              >
                                {evSrc === 'LIVE'
                                  ? 'LIVE 实测'
                                  : evSrc === 'UNAVAILABLE'
                                    ? 'UNAVAILABLE 缺失'
                                    : 'MOCK 仿真'}
                              </span>
                              <span className="text-[11px] font-mono px-1.5 py-0.5 rounded bg-slate-800 text-emerald-300">
                                {(hyp.confidence * 100).toFixed(0)}%
                              </span>
                            </div>
                          </div>
                          <div className="flex items-center justify-between text-[11px] font-mono text-cyan-300">
                            <span className="truncate">假设：{hyp.root_cause_label}</span>
                            <span className="text-slate-500 shrink-0 ml-1">w={hyp.weight.toFixed(1)}</span>
                          </div>
                          <p className="text-xs text-slate-300 leading-relaxed">
                            {hyp.evidence_summary}
                          </p>
                          {hyp.evidence_citations && hyp.evidence_citations.length > 0 && (
                            <div className="pt-1.5 border-t border-slate-800/80 space-y-1">
                              <div className="text-[10px] uppercase tracking-wider text-slate-500 font-semibold">
                                结构化数据依据（黑板实采）
                              </div>
                              {hyp.evidence_citations.map((cit, idx) => (
                                <div
                                  key={`${cit.metric}-${idx}`}
                                  title={`来源工具: ${cit.source_tool} (${cit.evidence_source})`}
                                  className="flex items-start justify-between gap-2 text-[11px] font-mono bg-slate-900/90 border border-slate-800 rounded px-2 py-1"
                                >
                                  <span className="text-slate-400 shrink-0">{cit.metric}</span>
                                  <span className="text-cyan-200 text-right break-all">
                                    {cit.value}
                                  </span>
                                </div>
                              ))}
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>

                  {/* Exact Shapley Attribution Progress Bars */}
                  {shapleyAttribution && shapleyAttribution.attributions.length > 0 && (
                    <div
                      data-testid="shapley-attribution-section"
                      className="rounded-lg border border-slate-800 bg-slate-950/60 p-4 space-y-3"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="text-xs font-semibold text-slate-200 flex items-center gap-1.5">
                          <BarChart3 className="h-3.5 w-3.5 text-indigo-400" />
                          精确 Shapley 贡献度归因（2³ = {shapleyAttribution.coalition_count} 联盟）
                        </div>
                        <div className="text-[11px] font-mono text-slate-400">
                          ∑φᵢ = {shapleyAttribution.efficiency_sum.toFixed(4)} | v(N)-v(∅) ={' '}
                          {(
                            shapleyAttribution.grand_coalition_value -
                            shapleyAttribution.empty_coalition_value
                          ).toFixed(4)}
                        </div>
                      </div>

                      <div className="space-y-2.5">
                        {shapleyAttribution.attributions.map((attr) => {
                          const pct = Math.max(0, Math.min(100, attr.normalized_share * 100));
                          return (
                            <div
                              key={attr.agent_id}
                              data-testid={`shapley-bar-${attr.agent_id}`}
                              className="space-y-1"
                            >
                              <div className="flex items-center justify-between text-xs">
                                <span className="font-mono font-medium text-slate-200">
                                  {attr.agent_id}
                                  {!attr.supports_target && (
                                    <span className="ml-2 text-[10px] px-1.5 py-0.5 rounded bg-slate-800 text-slate-400">
                                      未支持最终根因
                                    </span>
                                  )}
                                </span>
                                <span className="font-mono text-slate-300">
                                  φ = {attr.shapley_value.toFixed(4)} ({pct.toFixed(1)}%)
                                </span>
                              </div>
                              <div className="h-2 w-full rounded-full bg-slate-800 overflow-hidden">
                                <div
                                  className="h-full rounded-full bg-gradient-to-r from-indigo-500 to-cyan-400 transition-all duration-300"
                                  style={{ width: `${pct}%` }}
                                />
                              </div>
                            </div>
                          );
                        })}
                      </div>

                      {shapleyAttribution.coalition_values &&
                        Object.keys(shapleyAttribution.coalition_values).length > 0 && (
                          <details className="pt-2 border-t border-slate-800/80 text-xs">
                            <summary className="cursor-pointer text-cyan-300 hover:text-cyan-200 select-none font-medium">
                              查看 2³ = {shapleyAttribution.coalition_count} 联盟特征函数 v(S) 与数学计算依据
                            </summary>
                            <div className="mt-2.5 space-y-2.5">
                              <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
                                <div className="rounded-lg border border-slate-800 bg-slate-900/90 px-3 py-2.5 space-y-1">
                                  <div className="text-[11px] font-medium text-slate-400">
                                    特征函数（Noisy-OR 独立证据增益）
                                  </div>
                                  <div className="text-slate-100 overflow-x-auto">
                                    <MathFormula
                                      tex="v(S) = 1 - \prod_{i \in S}(1 - p_i)"
                                      displayMode
                                    />
                                  </div>
                                </div>
                                <div className="rounded-lg border border-slate-800 bg-slate-900/90 px-3 py-2.5 space-y-1">
                                  <div className="text-[11px] font-medium text-slate-400">
                                    加权共识置信度
                                  </div>
                                  <div className="text-cyan-200 overflow-x-auto">
                                    <MathFormula
                                      tex={`C = \\frac{\\sum_{i=1}^{n} w_i p_i}{\\sum_{i=1}^{n} w_i} = ${(consensusReport.consensus_confidence * 100).toFixed(1)}\\%`}
                                      displayMode
                                    />
                                  </div>
                                </div>
                              </div>
                              <div className="rounded-lg border border-slate-800 bg-slate-900/90 px-3 py-2.5 space-y-1">
                                <div className="text-[11px] font-medium text-slate-400">
                                  精确 Shapley 边际贡献公式
                                </div>
                                <div className="text-indigo-200 overflow-x-auto">
                                  <MathFormula
                                    tex="\phi_i = \sum_{S \subseteq N \setminus \{i\}} \frac{|S|!\,(|N|-|S|-1)!}{|N|!}\bigl(v(S \cup \{i\}) - v(S)\bigr)"
                                    displayMode
                                  />
                                </div>
                              </div>
                              <div className="grid grid-cols-2 sm:grid-cols-4 gap-1.5">
                                {Object.entries(shapleyAttribution.coalition_values).map(
                                  ([coalition, val]) => (
                                    <div
                                      key={coalition}
                                      className="rounded border border-slate-800 bg-slate-900/90 px-2 py-1.5 font-mono text-[11px] flex items-center justify-between gap-1"
                                    >
                                      <span className="text-slate-400 truncate" title={coalition}>
                                        {coalition}
                                      </span>
                                      <span className="text-indigo-300 font-semibold shrink-0">
                                        {Number(val).toFixed(4)}
                                      </span>
                                    </div>
                                  )
                                )}
                              </div>
                            </div>
                          </details>
                        )}
                    </div>
                  )}
                </div>
              )}

              {/* Live SSE Execution Trace Stream */}
              <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
                <div className="flex items-center justify-between mb-3">
                  <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                    <AlertTriangle className="h-4 w-4 text-indigo-400" />
                    多智能体实时执行轨迹（SSE）
                  </h3>
                  <span className="text-xs text-slate-400">{traces.length} 条事件</span>
                </div>

                <div
                  data-testid="trace-stream-list"
                  className="space-y-2 max-h-80 overflow-y-auto pr-1"
                >
                  {traces.map((ev) => (
                    <div
                      key={ev.id}
                      className="rounded-lg border border-slate-800 bg-slate-950/70 px-3.5 py-2.5 text-xs"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2 mb-1">
                        <div className="flex items-center gap-2">
                          <span className="font-mono font-semibold text-indigo-300">
                            {ev.agent_role}
                          </span>
                          <span className="px-1.5 py-0.5 rounded bg-slate-800 text-slate-200 font-mono">
                            {ev.event_type}
                          </span>
                          {typeof ev.payload?.evidence_source === 'string' && (
                            <span
                              className={`px-1.5 py-0.5 rounded text-[10px] font-semibold border ${
                                ev.payload.evidence_source === 'LIVE'
                                  ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                                  : 'bg-slate-800 text-amber-200 border-amber-500/30'
                              }`}
                            >
                              {ev.payload.evidence_source === 'LIVE' ? 'LIVE 真实证据' : 'MOCK 合成数据'}
                            </span>
                          )}
                          {typeof ev.payload?.execution_outcome === 'string' &&
                            OUTCOME_BADGE_STYLES[ev.payload.execution_outcome] && (
                              <span
                                className={`px-1.5 py-0.5 rounded text-[10px] font-semibold border ${
                                  OUTCOME_BADGE_STYLES[ev.payload.execution_outcome].cls
                                }`}
                              >
                                {OUTCOME_BADGE_STYLES[ev.payload.execution_outcome].label}
                              </span>
                            )}
                        </div>
                        <span
                          className={`px-2 py-0.5 rounded-full font-semibold ${
                            ev.risk_tier === 'HIGH_RISK_WRITE'
                              ? 'bg-amber-500/20 text-amber-300'
                              : ev.risk_tier === 'READ_ONLY'
                              ? 'bg-emerald-500/20 text-emerald-300'
                              : 'bg-slate-800 text-slate-400'
                          }`}
                        >
                          {ev.risk_tier}
                        </span>
                      </div>
                      <p className="text-slate-300">{ev.summary}</p>
                    </div>
                  ))}
                </div>
              </div>

              {/* Shared Blackboard Evidence & Archived Trajectory */}
              <div
                data-testid="trajectory-card"
                className="rounded-xl border border-slate-800 bg-slate-900/70 p-5 space-y-4"
              >
                <div className="flex items-center justify-between">
                  <h3 className="text-sm font-semibold text-white flex items-center gap-2">
                    <Archive className="h-4 w-4 text-emerald-400" />
                    共享黑板证据 &amp; 排障轨迹归档
                  </h3>
                  {detail.trajectory && (
                    <span className="inline-flex items-center gap-1 text-xs text-emerald-300 font-medium">
                      <CheckCircle2 className="h-3.5 w-3.5" />
                      Trajectory 已归档
                    </span>
                  )}
                </div>

                {Object.keys(evidence).length > 0 && (
                  <div>
                    <div className="flex flex-wrap items-center justify-between gap-2 mb-1.5">
                      <span className="text-xs font-medium text-slate-400">
                        PG16 共享黑板只读诊断证据
                      </span>
                      <div className="flex flex-wrap gap-1.5">
                        {Object.entries(evidence).map(([k, val]) => {
                          const src =
                            val && typeof val === 'object' && 'evidence_source' in val
                              ? String((val as Record<string, unknown>).evidence_source)
                              : 'MOCK';
                          return (
                            <span
                              key={k}
                              data-testid={`evidence-source-badge-${k}`}
                              className={`px-2 py-0.5 rounded-full text-[10px] font-semibold border ${
                                src === 'LIVE'
                                  ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                                  : 'bg-slate-800 text-amber-200 border-amber-500/40'
                              }`}
                            >
                              {k}: {src === 'LIVE' ? 'LIVE 真实证据' : 'MOCK 合成数据'}
                            </span>
                          );
                        })}
                      </div>
                    </div>
                    <pre className="text-xs font-mono bg-slate-950 border border-slate-800 rounded-lg p-3 overflow-x-auto text-cyan-200">
                      {JSON.stringify(evidence, null, 2)}
                    </pre>
                  </div>
                )}

                {detail.trajectory && (
                  <div className="rounded-lg border border-emerald-500/40 bg-emerald-950/15 p-4 space-y-2">
                    <div className="text-xs font-semibold text-emerald-300">
                      Hermes 风格排障轨迹归档 • {detail.trajectory.skill_id}
                    </div>
                    <div className="text-xs text-slate-300">
                      <strong>审批人：</strong>{' '}
                      {detail.approval?.approved_by ?? 'N/A'}
                      {detail.approval?.approved_by_role
                        ? ` (${detail.approval.approved_by_role})`
                        : ''}{' '}
                      | <strong>执行命令：</strong>{' '}
                      <code className="text-emerald-300">{detail.trajectory.resolution_command}</code>
                    </div>
                    <pre className="text-[11px] font-mono bg-slate-950 border border-slate-800 rounded p-2.5 overflow-x-auto text-slate-300 max-h-48">
                      {JSON.stringify(detail.trajectory.trajectory_doc, null, 2)}
                    </pre>
                  </div>
                )}
              </div>
                </>
              )}
            </>
          )}
        </section>
      </main>
                </>
              }
            />
            <Route path="*" element={<Navigate to="/incidents" replace />} />
          </Routes>
        </div>
      </div>

      {/* Runtime Bearer Token Configuration Modal (saved strictly in browser localStorage) */}
      {showTokenModal && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/80 backdrop-blur-sm p-4">
          <form
            data-testid="auth-token-modal"
            onSubmit={handleSaveTokens}
            className="w-full max-w-md rounded-xl border border-slate-700 bg-slate-900 p-5 shadow-2xl space-y-4"
          >
            <div className="flex items-center justify-between">
              <div className="flex items-center gap-2 text-white font-semibold text-sm">
                <KeyRound className="h-4 w-4 text-indigo-400" />
                <span>控制台 RBAC Token 认证配置</span>
              </div>
              <button
                type="button"
                onClick={() => setShowTokenModal(false)}
                className="text-xs text-slate-400 hover:text-slate-200 cursor-pointer"
              >
                关闭
              </button>
            </div>

            <p className="text-xs text-slate-400 leading-relaxed">
              Token 仅保存在当前浏览器的 <code className="text-slate-200">localStorage</code> 中，随请求头{' '}
              <code className="text-slate-200">Authorization: Bearer</code> 发送至后端，绝不写入仓库或代码。留空将使用本地开发默认 Demo Token。
            </p>

            <div className="space-y-3">
              <div>
                <label className="block text-xs text-slate-300 mb-1">
                  VIEWER_API_TOKEN（只读查询 / 故障注入）
                </label>
                <input
                  type="password"
                  data-testid="input-viewer-token"
                  value={viewerTokenInput}
                  onChange={(e) => setViewerTokenInput(e.target.value)}
                  placeholder="输入 .env 中的 VIEWER_API_TOKEN"
                  className="w-full rounded-lg bg-slate-950 border border-slate-700 px-3 py-2 text-xs font-mono text-white focus:outline-none focus:border-indigo-500"
                />
              </div>

              <div>
                <label className="block text-xs text-slate-300 mb-1">
                  SRE_APPROVER_API_TOKEN（审批放行 / 发起评测 / A2A 管理）
                </label>
                <input
                  type="password"
                  data-testid="input-approver-token"
                  value={approverTokenInput}
                  onChange={(e) => setApproverTokenInput(e.target.value)}
                  placeholder="输入 .env 中的 SRE_APPROVER_API_TOKEN"
                  className="w-full rounded-lg bg-slate-950 border border-slate-700 px-3 py-2 text-xs font-mono text-white focus:outline-none focus:border-indigo-500"
                />
              </div>
            </div>

            <div className="flex items-center justify-between pt-2">
              <button
                type="button"
                onClick={handleResetTokens}
                className="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-300 cursor-pointer"
              >
                恢复默认 Demo Token
              </button>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={() => setShowTokenModal(false)}
                  className="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-300 cursor-pointer"
                >
                  取消
                </button>
                <button
                  type="submit"
                  data-testid="save-auth-tokens-btn"
                  className="px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-xs font-semibold text-white cursor-pointer"
                >
                  保存并刷新
                </button>
              </div>
            </div>
          </form>
        </div>
      )}
    </div>
  );
}
