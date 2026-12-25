import { useCallback, useEffect, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import {
  AlertTriangle,
  ArrowRight,
  Bot,
  CheckCircle2,
  KeyRound,
  MessageSquarePlus,
  RefreshCw,
  Send,
  ShieldAlert,
  ShieldCheck,
  User,
  Wrench,
  XCircle,
} from 'lucide-react';
import { subscribeIncidentEvents } from '../api';
import {
  createCopilotConversation,
  fetchCopilotCapabilities,
  fetchCopilotIncidentTraces,
  getCopilotConversation,
  listCopilotConversations,
  sendCopilotMessage,
  syncCopilotConversation,
  type CopilotCapabilities,
  type CopilotConversationDetail,
  type CopilotConversationSummary,
  type CopilotMessage,
} from '../api/copilot';
import type { ActorInfo, ConsensusReport, RoleType, TraceEvent } from '../types';
import { CopilotSessionController, isAbortError } from '../copilot/sessionGuard';
import {
  ExplicitCreateIdempotency,
  SubmitDeduplicator,
  buildActorScope,
} from '../copilot/idempotency';
import { ScopedTraceCache } from '../copilot/traceCursorStore';
import {
  SingleFlightSync,
  shouldAcceptConversationDetail,
} from '../copilot/snapshotGuard';
import {
  SSE_STATUS_LABEL,
  isIncidentStreamingActive,
  resolveInitialConversationSelection,
  transitionSseStatus,
  type SseStatus,
} from '../copilot/sseLifecycle';

const LAST_CONV_STORAGE_KEY = 'aiops_copilot_last_conversation_id';

const CONV_STATUS_STYLE: Record<string, string> = {
  ACTIVE: 'bg-slate-700/60 text-slate-200 border-slate-600',
  NEEDS_CLARIFICATION: 'bg-amber-500/20 text-amber-300 border-amber-500/40',
  DIAGNOSING: 'bg-cyan-500/20 text-cyan-300 border-cyan-500/40',
  PENDING_APPROVAL: 'bg-amber-500/25 text-amber-200 border-amber-400/50',
  NEEDS_HUMAN_REVIEW: 'bg-orange-500/20 text-orange-300 border-orange-500/40',
  COMPLETED: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
  REJECTED: 'bg-rose-500/20 text-rose-300 border-rose-500/40',
  ERROR: 'bg-red-500/20 text-red-300 border-red-500/40',
};

const SOURCE_BADGE_STYLE: Record<string, string> = {
  LIVE: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
  MOCK: 'bg-sky-500/20 text-sky-300 border-sky-500/40',
  UNAVAILABLE: 'bg-orange-500/20 text-orange-300 border-orange-500/40',
};

const DEMO_PROMPTS = [
  '帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用问题',
  '帮我排查 catalog-gateway 的 Redis 缓存击穿异常',
  '数据库锁争用很严重，请帮我诊断一下',
];

interface CopilotPageProps {
  token: string;
  activeRole: RoleType;
  actorInfo: ActorInfo | null;
  onOpenTokenModal: () => void;
  onSwitchRole?: (role: RoleType) => void;
  onOpenIncidentForApproval: (incidentId: string) => void;
}

function extractEvidenceBadges(
  detail: CopilotConversationDetail | null
): Array<{ domain: string; tool: string; source: string }> {
  const bb = (detail?.incident?.blackboard ?? {}) as Record<string, unknown>;
  const ev = (bb.effective_evidence ?? bb.evidence) as Record<string, unknown> | undefined;
  if (!ev || typeof ev !== 'object') return [];
  const out: Array<{ domain: string; tool: string; source: string }> = [];
  for (const key of ['db_diagnostics', 'log_diagnostics', 'a2a_diagnosis', 'tempo_bottlenecks']) {
    const block = ev[key] as Record<string, unknown> | undefined;
    if (!block || typeof block !== 'object') continue;
    const rawSrc = String(block.evidence_source ?? 'UNAVAILABLE').toUpperCase();
    const src = rawSrc === 'LIVE' || rawSrc === 'MOCK' ? rawSrc : 'UNAVAILABLE';
    out.push({ domain: key, tool: String(block.source ?? key), source: src });
  }
  return out;
}

export function CopilotPage({
  token,
  activeRole,
  actorInfo,
  onOpenTokenModal,
  onSwitchRole,
  onOpenIncidentForApproval,
}: CopilotPageProps) {
  const [searchParams, setSearchParams] = useSearchParams();
  const [capabilities, setCapabilities] = useState<CopilotCapabilities | null>(null);
  const [conversations, setConversations] = useState<CopilotConversationSummary[]>([]);
  const [activeConvId, setActiveConvId] = useState<string | null>(null);
  const [detail, setDetail] = useState<CopilotConversationDetail | null>(null);
  const [traces, setTraces] = useState<TraceEvent[]>([]);
  const [inputText, setInputText] = useState<string>('');
  const [sending, setSending] = useState<boolean>(false);
  const [loading, setLoading] = useState<boolean>(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [sseStatus, setSseStatus] = useState<SseStatus>('synced');
  const [preservedUrlConvId, setPreservedUrlConvId] = useState<string | null>(null);
  const chatEndRef = useRef<HTMLDivElement | null>(null);
  const verifiedActorScope = buildActorScope(actorInfo, activeRole);
  const traceActorScope = verifiedActorScope ?? `role:${activeRole}`;
  const traceCacheRef = useRef<ScopedTraceCache>(new ScopedTraceCache());
  const explicitCreateRef = useRef<ExplicitCreateIdempotency>(new ExplicitCreateIdempotency());
  const sessionCtrlRef = useRef<CopilotSessionController | null>(null);
  if (sessionCtrlRef.current === null) {
    sessionCtrlRef.current = new CopilotSessionController(activeRole);
  }
  const dedupRef = useRef<SubmitDeduplicator>(
    new SubmitDeduplicator(undefined, { actorScope: verifiedActorScope })
  );

  useEffect(() => {
    dedupRef.current.setActorScope(verifiedActorScope);
  }, [verifiedActorScope]);

  useEffect(() => {
    traceCacheRef.current.clearAll();
  }, [traceActorScope]);

  useEffect(() => {
    const onStorage = (ev: StorageEvent) => {
      dedupRef.current.syncFromStorageEvent(ev);
    };
    window.addEventListener('storage', onStorage);
    return () => {
      window.removeEventListener('storage', onStorage);
    };
  }, []);

  useEffect(() => {
    const ctrl = new CopilotSessionController(activeRole);
    sessionCtrlRef.current = ctrl;
    return () => {
      traceCacheRef.current.clearAll();
      ctrl.dispose();
    };
    // Dispose only on unmount; role switches update the same controller cleanly.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const selectConversation = useCallback(
    async (convId: string) => {
      if (!token) return;
      const ctrl = sessionCtrlRef.current;
      if (!ctrl) return;
      const { snapshot: snap, signal } = ctrl.beginContextSwitch(convId, activeRole);
      setActiveConvId(convId);
      setPreservedUrlConvId(null);
      setDetail(null);
      setTraces([]);
      setLoading(true);
      setErrorMsg(null);
      setSearchParams({ conversation: convId }, { replace: true });
      sessionStorage.setItem(LAST_CONV_STORAGE_KEY, convId);
      try {
        const d = await getCopilotConversation(convId, token, signal);
        if (ctrl.isStale(snap)) return;
        setDetail((prev) => (shouldAcceptConversationDetail(d, prev) ? d : prev));
        if (d.active_incident_id) {
          const targetIncId = d.active_incident_id;
          const incSnap = ctrl.bindIncident(targetIncId);
          const cached = traceCacheRef.current.get(traceActorScope, convId, targetIncId);
          setTraces(cached.traces);
          const traceAbort = ctrl.trackAbortController('traces');
          const hist = await fetchCopilotIncidentTraces(
            targetIncId,
            token,
            cached.maxTraceId,
            traceAbort.signal
          ).catch(() => []);
          if (ctrl.isIncidentStale(incSnap)) return;
          const merged = traceCacheRef.current.merge(traceActorScope, convId, targetIncId, hist);
          setTraces(merged.traces);
        } else {
          ctrl.bindIncident(null);
          setTraces([]);
        }
      } catch (err) {
        if (isAbortError(err) || ctrl.isStale(snap)) return;
        setErrorMsg(err instanceof Error ? err.message : String(err));
      } finally {
        if (!ctrl.isStale(snap)) {
          setLoading(false);
        }
      }
    },
    [token, activeRole, traceActorScope, setSearchParams]
  );

  const loadInitial = useCallback(async () => {
    if (!token) return;
    const ctrl = sessionCtrlRef.current;
    if (!ctrl) return;
    const { snapshot: snap, signal } = ctrl.beginContextSwitch(null, activeRole);
    setActiveConvId(null);
    setDetail(null);
    setTraces([]);
    setConversations([]);
    setErrorMsg(null);
    try {
      const [caps, list] = await Promise.all([
        fetchCopilotCapabilities(token, signal),
        listCopilotConversations(token, signal),
      ]);
      if (ctrl.isStale(snap)) return;
      setCapabilities(caps);
      setConversations(list);

      const urlId = searchParams.get('conversation');
      const storedId = sessionStorage.getItem(LAST_CONV_STORAGE_KEY);
      const selection = resolveInitialConversationSelection({
        urlConvId: urlId,
        storedConvId: storedId,
        ownedConvIds: list.map((c) => c.id),
      });

      if (selection.mode === 'identity_recovery_required') {
        // NEVER silently switch to another user's conversation or overwrite the URL!
        setPreservedUrlConvId(selection.preservedUrlConvId);
        setActiveConvId(null);
        setDetail(null);
        setTraces([]);
        return;
      }

      setPreservedUrlConvId(null);
      if (selection.mode === 'load') {
        await selectConversation(selection.convId);
      } else {
        setActiveConvId(null);
        setDetail(null);
        setTraces([]);
      }
    } catch (err) {
      if (isAbortError(err) || ctrl.isStale(snap)) return;
      setErrorMsg(err instanceof Error ? err.message : String(err));
    }
  }, [token, activeRole, searchParams, selectConversation]);

  useEffect(() => {
    void loadInitial();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [token, activeRole]);

  const isStreamingActive = isIncidentStreamingActive(
    detail?.active_incident_id,
    detail?.incident?.status
  );

  // Subscribe to SSE for linked active Incident (reuses battle-tested NET-02 SSE client)
  // Uses per-(actorScope, convId, incidentId) cursor cache & incidentGeneration guard (A-02)
  // so switching IA -> IB inside the same conversation never leaks IA's cursor or late backfills.
  useEffect(() => {
    const ctrl = sessionCtrlRef.current;
    const incId = detail?.active_incident_id;
    if (!ctrl || !incId || !token || !activeConvId || detail?.id !== activeConvId || !isStreamingActive) {
      if (ctrl && !incId) {
        ctrl.bindIncident(null);
      }
      setSseStatus((prev) => transitionSseStatus(prev, 'unsubscribed'));
      return;
    }

    const sseSnap = ctrl.snapshot();
    if (sseSnap.activeConvId !== activeConvId || sseSnap.activeRole !== activeRole) {
      setSseStatus((prev) => transitionSseStatus(prev, 'unsubscribed'));
      return;
    }

    const incSnap = ctrl.bindIncident(incId);
    const cached = traceCacheRef.current.get(traceActorScope, activeConvId, incId);
    const initialCursor = cached.maxTraceId;
    setTraces(cached.traces);

    let cancelled = false;
    const syncAbort = ctrl.trackAbortController('sync');
    const backfillAbort = ctrl.trackAbortController('traces');
    const applyDetailIfFresh = (updated: CopilotConversationDetail) => {
      if (cancelled || ctrl.isStale(sseSnap) || updated.id !== sseSnap.activeConvId) return;
      let accepted = false;
      setDetail((prev) => {
        if (!shouldAcceptConversationDetail(updated, prev)) return prev;
        accepted = true;
        return updated;
      });
      if (accepted) {
        setConversations((prev) =>
          prev.map((c) =>
            c.id === updated.id
              ? { ...c, status: updated.status, title: updated.title, updated_at: updated.updated_at }
              : c
          )
        );
      }
    };
    const singleFlight = new SingleFlightSync(async () => {
      if (cancelled || ctrl.isIncidentStale(incSnap)) return;
      const updated = await syncCopilotConversation(activeConvId, token, syncAbort.signal).catch(
        () => null
      );
      if (updated) {
        applyDetailIfFresh(updated);
      }
    });

    // Incident-scoped backfill using ONLY this incident's cursor (0 for unseen IB)
    void fetchCopilotIncidentTraces(incId, token, initialCursor, backfillAbort.signal)
      .then((hist) => {
        if (cancelled || ctrl.isIncidentStale(incSnap)) return;
        const merged = traceCacheRef.current.merge(traceActorScope, activeConvId, incId, hist);
        setTraces(merged.traces);
      })
      .catch(() => {
        // Non-fatal: SSE / manual sync will still deliver events
      });

    setSseStatus((prev) => transitionSseStatus(prev, 'subscribe_started'));
    const unsub = subscribeIncidentEvents(
      incId,
      token,
      (ev) => {
        if (cancelled || ctrl.isIncidentStale(incSnap) || ev.incident_id !== incId) return;
        const merged = traceCacheRef.current.merge(traceActorScope, activeConvId, incId, [ev]);
        setTraces(merged.traces);
        if (
          [
            'TOOL_RESULT',
            'APPROVAL_REQUIRED',
            'CONSENSUS_CONFLICT_ALERT',
            'INCIDENT_FAILED',
            'INCIDENT_RESOLVED',
          ].includes(ev.event_type)
        ) {
          void singleFlight.trigger();
        }
      },
      () => {
        if (cancelled || ctrl.isIncidentStale(incSnap)) return;
        setSseStatus((prev) => transitionSseStatus(prev, 'stream_completed'));
        void singleFlight.trigger();
      },
      () => {
        if (cancelled || ctrl.isIncidentStale(incSnap)) return;
        // Explicitly surface degraded REST polling fallback (never show '已同步')
        setSseStatus((prev) => transitionSseStatus(prev, 'sse_error_fallback_polling'));
      },
      { initialLastEventId: initialCursor }
    );

    return () => {
      cancelled = true;
      syncAbort.abort();
      backfillAbort.abort();
      unsub();
      setSseStatus((prev) => transitionSseStatus(prev, 'unsubscribed'));
    };
  }, [detail?.id, detail?.active_incident_id, isStreamingActive, token, activeConvId, activeRole, traceActorScope]);

  useEffect(() => {
    chatEndRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [detail?.messages.length]);

  const handleCreateConversation = async () => {
    if (!token) {
      onOpenTokenModal();
      return;
    }
    const ctrl = sessionCtrlRef.current;
    if (!ctrl) return;
    const createLease = explicitCreateRef.current.begin(verifiedActorScope);
    if (!createLease) return;

    const roleAtStart = activeRole;
    const createAbort = ctrl.trackAbortController('create');
    setErrorMsg(null);
    let createSucceeded = false;
    let retainForRetry = false;
    try {
      const created = await createCopilotConversation(
        token,
        undefined,
        createAbort.signal,
        createLease.createKey
      );
      createSucceeded = true;
      if (ctrl.isRoleStale(roleAtStart)) return;
      const { snapshot: snap, signal } = ctrl.beginContextSwitch(created.id, roleAtStart);
      setConversations((prev) => [created, ...prev.filter((c) => c.id !== created.id)]);
      setActiveConvId(created.id);
      setDetail(null);
      setTraces([]);
      setSearchParams({ conversation: created.id }, { replace: true });
      sessionStorage.setItem(LAST_CONV_STORAGE_KEY, created.id);
      const fresh = await getCopilotConversation(created.id, token, signal);
      if (ctrl.isStale(snap)) return;
      setDetail((prev) => (shouldAcceptConversationDetail(fresh, prev) ? fresh : prev));
      setTraces([]);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (
        !createSucceeded &&
        (isAbortError(err) ||
          msg.includes('HTTP 502') ||
          msg.includes('HTTP 503') ||
          msg.includes('HTTP 504') ||
          msg.includes('Failed to fetch') ||
          msg.includes('NetworkError'))
      ) {
        retainForRetry = true;
      }
      if (isAbortError(err) || ctrl.isRoleStale(roleAtStart)) return;
      setErrorMsg(msg);
    } finally {
      explicitCreateRef.current.end(createLease.createKey, { retainForRetry });
    }
  };

  const submitMessage = async (textToSend: string) => {
    const cleaned = textToSend.trim();
    if (!cleaned) return;
    if (!token) {
      onOpenTokenModal();
      return;
    }
    const ctrl = sessionCtrlRef.current;
    if (!ctrl) return;

    // Synchronous frame lock + cross-tab Web Locks coordination (A-01)
    const initialConvKey = activeConvId ?? '__new__';
    const lease = await dedupRef.current.beginCoordinated(
      initialConvKey,
      cleaned,
      verifiedActorScope
    );
    if (!lease) return;

    const roleAtStart = activeRole;
    setSending(true);
    setErrorMsg(null);
    let snap = ctrl.snapshot();
    let retainForRetry = false;
    try {
      let targetConvId = activeConvId;
      if (!targetConvId) {
        const createAbort = ctrl.trackAbortController('create');
        const created = await createCopilotConversation(
          token,
          undefined,
          createAbort.signal,
          lease.operationId
        );
        if (ctrl.isRoleStale(roleAtStart)) return;
        targetConvId = created.id;
        // Rebind `__new__` -> real conversationId so retries after send drops reuse exact operationId
        dedupRef.current.rebindScope(lease.operationId, created.id, cleaned, verifiedActorScope);
        snap = ctrl.beginContextSwitch(created.id, roleAtStart).snapshot;
        setConversations((prev) => [created, ...prev.filter((c) => c.id !== created.id)]);
        setActiveConvId(created.id);
        setSearchParams({ conversation: created.id }, { replace: true });
        sessionStorage.setItem(LAST_CONV_STORAGE_KEY, created.id);
      } else if (snap.activeConvId !== targetConvId || snap.activeRole !== roleAtStart) {
        snap = ctrl.beginContextSwitch(targetConvId, roleAtStart).snapshot;
      }

      const sendAbort = ctrl.trackAbortController('send');
      await sendCopilotMessage(targetConvId, cleaned, token, sendAbort.signal, lease.operationId);
      if (ctrl.isStale(snap)) return;
      setInputText('');

      const refreshAbort = ctrl.trackAbortController('refresh');
      const [updatedDetail, updatedList] = await Promise.all([
        getCopilotConversation(targetConvId, token, refreshAbort.signal),
        listCopilotConversations(token, refreshAbort.signal),
      ]);
      if (ctrl.isStale(snap)) return;
      setDetail((prev) => (shouldAcceptConversationDetail(updatedDetail, prev) ? updatedDetail : prev));
      setConversations(updatedList);
      if (updatedDetail.active_incident_id) {
        const targetIncId = updatedDetail.active_incident_id;
        const incSnap = ctrl.bindIncident(targetIncId);
        const afterId = traceCacheRef.current.getCursor(traceActorScope, targetConvId, targetIncId);
        const traceAbort = ctrl.trackAbortController('traces');
        const hist = await fetchCopilotIncidentTraces(
          targetIncId,
          token,
          afterId,
          traceAbort.signal
        ).catch(() => []);
        if (ctrl.isIncidentStale(incSnap)) return;
        const merged = traceCacheRef.current.merge(traceActorScope, targetConvId, targetIncId, hist);
        setTraces(merged.traces);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (
        isAbortError(err) ||
        msg.includes('OPERATION_IN_PROGRESS') ||
        msg.includes('OPERATION_UNCERTAIN') ||
        msg.includes('HTTP 502') ||
        msg.includes('HTTP 503') ||
        msg.includes('HTTP 504') ||
        msg.includes('Failed to fetch') ||
        msg.includes('NetworkError')
      ) {
        retainForRetry = true;
      }
      if (isAbortError(err) || ctrl.isStale(snap)) return;
      setErrorMsg(msg);
    } finally {
      dedupRef.current.end(lease.operationId, { retainForRetry });
      if (!ctrl.isRoleStale(roleAtStart)) {
        setSending(false);
      }
    }
  };

  const handleManualSync = async () => {
    if (!activeConvId || !token) return;
    const ctrl = sessionCtrlRef.current;
    if (!ctrl) return;
    const snap = ctrl.snapshot();
    if (snap.activeConvId !== activeConvId || snap.activeRole !== activeRole) return;
    const syncAbort = ctrl.trackAbortController('manualSync');
    try {
      const updated = await syncCopilotConversation(activeConvId, token, syncAbort.signal);
      if (ctrl.isStale(snap)) return;
      setDetail((prev) => (shouldAcceptConversationDetail(updated, prev) ? updated : prev));
      if (updated.active_incident_id) {
        const targetIncId = updated.active_incident_id;
        const incSnap = ctrl.bindIncident(targetIncId);
        const afterId = traceCacheRef.current.getCursor(traceActorScope, activeConvId, targetIncId);
        const traceAbort = ctrl.trackAbortController('traces');
        const hist = await fetchCopilotIncidentTraces(
          targetIncId,
          token,
          afterId,
          traceAbort.signal
        ).catch(() => []);
        if (ctrl.isIncidentStale(incSnap)) return;
        const merged = traceCacheRef.current.merge(traceActorScope, activeConvId, targetIncId, hist);
        setTraces(merged.traces);
      } else {
        ctrl.bindIncident(null);
        setTraces([]);
      }
    } catch (err) {
      if (isAbortError(err) || ctrl.isStale(snap)) return;
      setErrorMsg(err instanceof Error ? err.message : String(err));
    }
  };

  const bb = (detail?.incident?.blackboard ?? {}) as Record<string, unknown>;
  const consensus = bb.consensus_report as ConsensusReport | undefined;
  const evidenceBadges = extractEvidenceBadges(detail);
  const toolTraces = traces.filter((t) =>
    ['TOOL_CALL', 'TOOL_RESULT', 'SKILL_MATCHED', 'A2A_TASK_DELEGATED', 'A2A_TASK_COMPLETED', 'A2A_TASK_FAILED'].includes(
      t.event_type
    )
  );
  const latestPlanMsg = [...(detail?.messages ?? [])]
    .reverse()
    .find((m) => m.message_type === 'plan');
  const plannedTools = Array.isArray(latestPlanMsg?.metadata_json?.read_only_tools)
    ? (latestPlanMsg?.metadata_json?.read_only_tools as string[])
    : [];

  return (
    <main
      data-testid="copilot-page"
      className="max-w-7xl w-full mx-auto flex-1 grid grid-cols-1 lg:grid-cols-12 gap-5 p-6"
    >
      {/* Left: Conversations List */}
      <aside className="lg:col-span-3 flex flex-col gap-3">
        <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 p-3 text-xs text-emerald-200 flex items-start gap-2">
          <ShieldCheck className="h-4 w-4 shrink-0 mt-0.5 text-emerald-400" />
          <div>
            <div className="font-semibold">只读诊断模式（MVP）</div>
            <div className="text-[11px] text-emerald-200/80 mt-0.5">
              禁止 Copilot 直接执行高危写操作；修复动作必须转交人工审批台由 SRE_APPROVER 确认。
            </div>
          </div>
        </div>

        <button
          type="button"
          data-testid="copilot-new-conversation-btn"
          onClick={() => void handleCreateConversation()}
          className="inline-flex items-center justify-center gap-2 px-3 py-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-white text-xs font-semibold transition cursor-pointer"
        >
          <MessageSquarePlus className="h-4 w-4" />
          新建排障会话
        </button>

        <div className="flex items-center justify-between text-[11px] text-slate-400 px-1">
          <span>我的会话 ({conversations.length})</span>
          <span className="truncate max-w-[120px]">{actorInfo?.actor_id ?? activeRole}</span>
        </div>

        <div className="flex flex-col gap-2 max-h-[540px] overflow-y-auto pr-1">
          {conversations.length === 0 && (
            <div className="rounded-lg border border-slate-800 bg-slate-900/50 p-4 text-xs text-slate-400 text-center">
              暂无会话，点击上方「新建排障会话」或在中间直接发送问题。
            </div>
          )}
          {conversations.map((conv) => {
            const active = conv.id === activeConvId;
            return (
              <button
                key={conv.id}
                type="button"
                data-testid={`copilot-conv-${conv.id}`}
                onClick={() => void selectConversation(conv.id)}
                className={`text-left rounded-lg border p-3 transition cursor-pointer ${
                  active
                    ? 'border-indigo-500 bg-indigo-500/15 text-white'
                    : 'border-slate-800 bg-slate-900/50 text-slate-300 hover:border-slate-700'
                }`}
              >
                <div className="text-xs font-semibold truncate">{conv.title}</div>
                <div className="flex items-center justify-between gap-2 mt-1.5">
                  <span
                    className={`inline-flex items-center px-1.5 py-0.5 rounded border text-[10px] font-semibold ${
                      CONV_STATUS_STYLE[conv.status] ?? CONV_STATUS_STYLE.ACTIVE
                    }`}
                  >
                    {conv.status}
                  </span>
                  <span className="text-[10px] text-slate-500">
                    {new Date(conv.updated_at).toLocaleTimeString()}
                  </span>
                </div>
              </button>
            );
          })}
        </div>
      </aside>

      {/* Center: Interactive Conversation Stream */}
      <section className="lg:col-span-5 flex flex-col rounded-xl border border-slate-800 bg-slate-900/60 min-h-[620px] max-h-[78vh]">
        <div className="px-4 py-3 border-b border-slate-800 flex items-center justify-between gap-2">
          <div className="flex items-center gap-2 min-w-0">
            <Bot className="h-4 w-4 text-indigo-400 shrink-0" />
            <h1 className="text-sm font-semibold text-white truncate">
              {detail?.title ?? 'Interactive AIOps Copilot'}
            </h1>
          </div>
          {activeConvId && (
            <button
              type="button"
              onClick={() => void handleManualSync()}
              className="inline-flex items-center gap-1 px-2 py-1 rounded border border-slate-700 bg-slate-800 text-[11px] text-slate-200 hover:bg-slate-700 cursor-pointer"
            >
              <RefreshCw className="h-3 w-3" />
              同步状态
            </button>
          )}
        </div>

        {preservedUrlConvId && (
          <div
            data-testid="copilot-identity-recovery-banner"
            className="mx-4 mt-3 rounded-lg border border-amber-500/50 bg-amber-500/15 px-3 py-2.5 text-xs text-amber-100 space-y-2"
          >
            <div className="font-semibold flex items-center gap-1.5">
              <AlertTriangle className="h-4 w-4 text-amber-300 shrink-0" />
              需要恢复身份以访问原会话（已保留 URL）
            </div>
            <div className="text-[11px] text-amber-100/90 leading-relaxed">
              当前身份（<span className="font-mono">{activeRole}</span>）无权访问会话{' '}
              <span className="font-mono break-all">{preservedUrlConvId}</span>
              。为防止静默串线，系统未自动跳转至其他会话。
            </div>
            <div className="flex flex-wrap gap-2">
              {onSwitchRole && (
                <button
                  type="button"
                  data-testid="copilot-recovery-switch-role-btn"
                  onClick={() => onSwitchRole(activeRole === 'VIEWER' ? 'SRE_APPROVER' : 'VIEWER')}
                  className="px-2.5 py-1 rounded bg-emerald-600 hover:bg-emerald-500 text-white text-[11px] font-semibold cursor-pointer"
                >
                  切换至 {activeRole === 'VIEWER' ? 'SRE_APPROVER' : 'VIEWER'}
                </button>
              )}
              <button
                type="button"
                onClick={onOpenTokenModal}
                className="px-2.5 py-1 rounded border border-amber-400/50 bg-amber-500/20 hover:bg-amber-500/30 text-amber-100 text-[11px] font-semibold cursor-pointer"
              >
                认证配置
              </button>
              {conversations.length > 0 && (
                <button
                  type="button"
                  data-testid="copilot-recovery-open-own-btn"
                  onClick={() => void selectConversation(conversations[0].id)}
                  className="px-2.5 py-1 rounded border border-slate-600 bg-slate-800 hover:bg-slate-700 text-slate-200 text-[11px] cursor-pointer"
                >
                  打开我的最新会话
                </button>
              )}
            </div>
          </div>
        )}

        {errorMsg && (
          <div className="mx-4 mt-3 rounded-lg border border-red-500/40 bg-red-500/10 px-3 py-2 text-xs text-red-200 flex items-center justify-between gap-2">
            <span>{errorMsg}</span>
            {errorMsg.includes('401') && (
              <button
                type="button"
                onClick={onOpenTokenModal}
                className="inline-flex items-center gap-1 px-2 py-1 rounded bg-amber-500/20 border border-amber-400/40 text-amber-200 cursor-pointer"
              >
                <KeyRound className="h-3 w-3" />
                配置 Token
              </button>
            )}
          </div>
        )}

        <div className="flex-1 overflow-y-auto p-4 space-y-3">
          {loading && (!detail || detail.id !== activeConvId) && (
            <div className="text-xs text-slate-400 text-center py-6">正在恢复会话记录...</div>
          )}

          {!loading && (!detail || detail.messages.length === 0) && (
            <div className="space-y-3 py-4">
              <div className="text-xs text-slate-300 leading-relaxed">
                描述故障现象及目标服务，Copilot 将完成意图识别、生成只读排障计划并复用现有 Worker 执行诊断：
              </div>
              <div className="flex flex-col gap-2">
                {DEMO_PROMPTS.map((prompt) => (
                  <button
                    key={prompt}
                    type="button"
                    disabled={sending}
                    onClick={() => void submitMessage(prompt)}
                    className="text-left rounded-lg border border-slate-700/80 bg-slate-800/60 hover:border-indigo-500/60 disabled:opacity-50 disabled:cursor-not-allowed px-3 py-2 text-xs text-slate-200 transition cursor-pointer"
                  >
                    {prompt}
                  </button>
                ))}
              </div>
              {capabilities && (
                <div className="text-[11px] text-slate-400 pt-1">
                  当前授权服务：{capabilities.authorized_services.join('、')}
                </div>
              )}
            </div>
          )}

          {detail?.messages.map((msg: CopilotMessage, idx: number) => {
            const isUser = msg.role === 'user';
            const isLatestMessage = idx === detail.messages.length - 1;
            const cardCls = isUser
              ? 'bg-indigo-600/25 border-indigo-500/40 ml-8'
              : msg.message_type === 'refusal'
                ? 'bg-orange-500/15 border-orange-500/40 mr-4'
                : msg.message_type === 'error'
                  ? 'bg-red-500/15 border-red-500/40 mr-4'
                  : msg.message_type === 'clarification'
                    ? 'bg-amber-500/15 border-amber-500/40 mr-4'
                    : msg.message_type === 'approval_required'
                      ? 'bg-amber-500/20 border-amber-400/50 mr-4'
                      : 'bg-slate-800/70 border-slate-700 mr-4';
            const authServices = Array.isArray(msg.metadata_json?.authorized_services)
              ? (msg.metadata_json.authorized_services as string[])
              : [];

            return (
              <div
                key={msg.id}
                data-testid={`copilot-msg-${msg.message_type}`}
                className={`rounded-lg border p-3 text-xs space-y-2 ${cardCls}`}
              >
                <div className="flex items-center justify-between gap-2 text-[10px] uppercase tracking-wider text-slate-400">
                  <span className="inline-flex items-center gap-1 font-semibold text-slate-200">
                    {isUser ? <User className="h-3 w-3" /> : <Bot className="h-3 w-3" />}
                    {isUser ? '你' : `Copilot · ${msg.message_type}`}
                  </span>
                  <span>{new Date(msg.created_at).toLocaleTimeString()}</span>
                </div>
                <div className="whitespace-pre-wrap text-slate-100 leading-relaxed">
                  {msg.content}
                </div>

                {msg.message_type === 'clarification' && authServices.length > 0 && (
                  <div className="flex flex-wrap gap-1.5 pt-1">
                    {authServices.map((svc) => (
                      <button
                        key={svc}
                        type="button"
                        disabled={sending || !isLatestMessage}
                        onClick={() => void submitMessage(`目标服务是 ${svc}`)}
                        className="px-2 py-1 rounded border border-amber-400/40 bg-amber-500/15 hover:bg-amber-500/25 disabled:opacity-40 disabled:cursor-not-allowed text-[11px] text-amber-200 cursor-pointer"
                      >
                        选择 {svc}
                      </button>
                    ))}
                  </div>
                )}

                {msg.message_type === 'approval_required' && msg.incident_id && (
                  <button
                    type="button"
                    data-testid="copilot-open-approval-btn"
                    onClick={() => onOpenIncidentForApproval(msg.incident_id!)}
                    className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-amber-500 hover:bg-amber-400 text-slate-950 font-semibold text-xs cursor-pointer"
                  >
                    前往人工审批台处理
                    <ArrowRight className="h-3.5 w-3.5" />
                  </button>
                )}
              </div>
            );
          })}
          <div ref={chatEndRef} />
        </div>

        <form
          onSubmit={(e) => {
            e.preventDefault();
            void submitMessage(inputText);
          }}
          className="p-3 border-t border-slate-800 flex items-center gap-2"
        >
          <input
            type="text"
            data-testid="copilot-input"
            value={inputText}
            onChange={(e) => setInputText(e.target.value)}
            placeholder="输入自然语言故障描述（请包含目标服务名）..."
            className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white placeholder-slate-500 focus:outline-none focus:border-indigo-500"
          />
          <button
            type="submit"
            data-testid="copilot-send-btn"
            disabled={sending || !inputText.trim()}
            className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 disabled:opacity-50 text-white text-xs font-semibold cursor-pointer"
          >
            <Send className="h-3.5 w-3.5" />
            {sending ? '处理中' : '发送'}
          </button>
        </form>
      </section>

      {/* Right: Agent Observability Panel (Zero private CoT, zero secrets) */}
      <aside
        data-testid="copilot-observability-panel"
        className="lg:col-span-4 flex flex-col gap-3"
      >
        <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Agent 可观测性
            </h2>
            <span
              data-testid="copilot-sse-status"
              className={`text-[10px] px-2 py-0.5 rounded-full border ${
                sseStatus === 'live'
                  ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                  : sseStatus === 'polling'
                    ? 'bg-amber-500/20 text-amber-200 border-amber-400/50'
                    : 'bg-slate-800 text-slate-400 border-slate-700'
              }`}
            >
              {SSE_STATUS_LABEL[sseStatus]}
            </span>
          </div>

          {!detail?.active_incident_id ? (
            <div className="text-xs text-slate-400 py-2">
              发起只读诊断后，此处将实时展示任务规划摘要、工具调用状态、可信证据来源、诊断结论与待审批操作。
            </div>
          ) : (
            <div className="space-y-3 text-xs">
              <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 space-y-1">
                <div className="text-[11px] text-slate-400">关联 Incident</div>
                <div className="font-mono text-[11px] text-slate-200 break-all">
                  {detail.active_incident_id}
                </div>
                <div className="flex items-center gap-2 pt-1">
                  <span
                    className={`inline-flex px-2 py-0.5 rounded border text-[10px] font-semibold ${
                      CONV_STATUS_STYLE[detail.status] ?? CONV_STATUS_STYLE.ACTIVE
                    }`}
                  >
                    {detail.incident?.status ?? detail.status}
                  </span>
                  {detail.incident && (
                    <span className="text-[11px] text-slate-400">
                      {detail.incident.service_name}
                    </span>
                  )}
                </div>
              </div>

              {/* 1. Planning Summary */}
              {latestPlanMsg && (
                <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 space-y-1">
                  <div className="text-[11px] font-semibold text-slate-300">任务规划摘要</div>
                  <div className="text-slate-300">
                    {String(latestPlanMsg.metadata_json.plan_summary ?? '')}
                  </div>
                  <div className="text-[11px] text-slate-400">
                    Runbook: {String(latestPlanMsg.metadata_json.matched_runbook ?? '')}
                  </div>
                  {plannedTools.length > 0 && (
                    <div className="flex flex-wrap gap-1 pt-1">
                      {plannedTools.map((tool) => (
                        <span
                          key={tool}
                          className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded border border-cyan-500/30 bg-cyan-500/10 text-[10px] text-cyan-200"
                        >
                          <Wrench className="h-2.5 w-2.5" />
                          {tool}
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              )}

              {/* 2. Tool Execution Status */}
              <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 space-y-1.5">
                <div className="text-[11px] font-semibold text-slate-300">工具执行状态</div>
                {(detail.incident?.tasks ?? []).length === 0 && toolTraces.length === 0 ? (
                  <div className="text-[11px] text-slate-500">等待 Worker 认领执行...</div>
                ) : (
                  <div className="space-y-1.5">
                    {(detail.incident?.tasks ?? []).map((task) => (
                      <div
                        key={task.id}
                        className="flex items-center justify-between gap-2 text-[11px]"
                      >
                        <span className="text-slate-300 truncate">
                          {task.agent_role}
                          {typeof task.output_payload?.tool_name === 'string'
                            ? ` · ${task.output_payload.tool_name}`
                            : ''}
                        </span>
                        <span
                          className={`font-semibold shrink-0 ${
                            task.status === 'COMPLETED'
                              ? 'text-emerald-300'
                              : task.status === 'FAILED'
                                ? 'text-red-300'
                                : 'text-cyan-300'
                          }`}
                        >
                          {task.status}
                        </span>
                      </div>
                    ))}
                  </div>
                )}
              </div>

              {/* 3. Evidence Sources */}
              <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 space-y-1.5">
                <div className="text-[11px] font-semibold text-slate-300">可信证据来源</div>
                {evidenceBadges.length === 0 ? (
                  <div className="text-[11px] text-slate-500">暂未采集到证据。</div>
                ) : (
                  <div className="flex flex-wrap gap-1.5">
                    {evidenceBadges.map((item) => (
                      <span
                        key={item.domain}
                        className={`inline-flex items-center gap-1 px-2 py-0.5 rounded border text-[10px] font-semibold ${
                          SOURCE_BADGE_STYLE[item.source] ?? SOURCE_BADGE_STYLE.UNAVAILABLE
                        }`}
                      >
                        {item.domain}: {item.source}
                      </span>
                    ))}
                  </div>
                )}
              </div>

              {/* 4. Diagnosis Conclusion */}
              {(detail.incident?.root_cause_summary || consensus) && (
                <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 space-y-1">
                  <div className="text-[11px] font-semibold text-slate-300">诊断结论</div>
                  {detail.incident?.root_cause_summary && (
                    <div className="text-slate-200">{detail.incident.root_cause_summary}</div>
                  )}
                  {consensus && (
                    <div className="text-[11px] text-slate-400">
                      共识状态：{consensus.status} · 置信度：
                      {(consensus.consensus_confidence * 100).toFixed(1)}%
                    </div>
                  )}
                </div>
              )}

              {/* 5. Error / Degradation */}
              {detail.incident?.status === 'FAILED' && (
                <div className="rounded-lg border border-red-500/40 bg-red-500/10 p-3 text-red-200 flex items-start gap-2">
                  <XCircle className="h-4 w-4 shrink-0 mt-0.5" />
                  <div>任务执行失败（Fail-Closed），请检查日志或重试。</div>
                </div>
              )}
              {detail.incident?.status === 'NEEDS_HUMAN_REVIEW' && (
                <div className="rounded-lg border border-orange-500/40 bg-orange-500/10 p-3 text-orange-200 flex items-start gap-2">
                  <AlertTriangle className="h-4 w-4 shrink-0 mt-0.5" />
                  <div>证据不足或存在分歧，已降级挂起等待人工研判。</div>
                </div>
              )}

              {/* 6. Pending Approval Handoff */}
              {detail.incident?.approval && (
                <div className="rounded-lg border border-amber-500/40 bg-amber-500/15 p-3 space-y-2">
                  <div className="flex items-center gap-1.5 font-semibold text-amber-200">
                    {detail.incident.approval.status === 'PENDING' ? (
                      <ShieldAlert className="h-4 w-4" />
                    ) : (
                      <CheckCircle2 className="h-4 w-4" />
                    )}
                    <span>审批状态：{detail.incident.approval.status}</span>
                  </div>
                  <div className="text-[11px] text-amber-100/90">
                    风险等级：{detail.incident.approval.risk_level}（Copilot 不直接执行写操作）
                  </div>
                  <button
                    type="button"
                    onClick={() => onOpenIncidentForApproval(detail.active_incident_id!)}
                    className="w-full inline-flex items-center justify-center gap-1.5 px-3 py-1.5 rounded-lg bg-amber-500 hover:bg-amber-400 text-slate-950 font-semibold text-xs cursor-pointer"
                  >
                    在审批台中查看与处理
                    <ArrowRight className="h-3.5 w-3.5" />
                  </button>
                </div>
              )}
            </div>
          )}
        </div>
      </aside>
    </main>
  );
}
