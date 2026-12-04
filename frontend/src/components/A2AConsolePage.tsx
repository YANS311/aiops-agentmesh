import { useState } from 'react';
import { Activity, Globe, Search, Sparkles, Trash2 } from 'lucide-react';
import {
  confirmNLIntent,
  deleteA2APeer,
  discoverA2APeer,
  fetchA2APeers,
  parseNLIntent,
  registerA2APeer,
  testGuidanceConnection,
} from '../api';
import type {
  A2APeerDiscoverResponse,
  A2APeerOut,
  ActorInfo,
  GuidanceConnectionOut,
  NLParseResponse,
  RoleType,
} from '../types';

interface A2AConsolePageProps {
  token: string;
  activeRole: RoleType;
  actorInfo: ActorInfo | null;
  a2aPeers: A2APeerOut[];
  onPeersUpdated: (peers: A2APeerOut[]) => void;
  onIncidentCreated: (incidentId: string) => void;
  onError: (msg: string | null) => void;
}

export function A2AConsolePage({
  token,
  activeRole,
  actorInfo,
  a2aPeers,
  onPeersUpdated,
  onIncidentCreated,
  onError,
}: A2AConsolePageProps) {
  const [busy, setBusy] = useState<boolean>(false);
  const [a2aEndpoint, setA2aEndpoint] = useState<string>('http://127.0.0.1:8020');
  const [a2aPreview, setA2aPreview] = useState<A2APeerDiscoverResponse | null>(null);
  const [a2aNotice, setA2aNotice] = useState<string | null>(null);
  const [guidanceConn, setGuidanceConn] = useState<GuidanceConnectionOut | null>(null);
  const [guidanceTesting, setGuidanceTesting] = useState<boolean>(false);
  const [nlQuery, setNlQuery] = useState<string>('');
  const [nlDraft, setNlDraft] = useState<NLParseResponse | null>(null);

  const handleDiscoverA2A = async () => {
    setBusy(true);
    onError(null);
    setA2aNotice(null);
    try {
      const preview = await discoverA2APeer(a2aEndpoint, token);
      setA2aPreview(preview);
    } catch (err) {
      setA2aPreview(null);
      onError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleRegisterA2A = async () => {
    onError(null);
    if (activeRole !== 'SRE_APPROVER') {
      setA2aNotice(
        `权限不足（RBAC 拦截）：当前身份 ${actorInfo?.actor_id ?? 'VIEWER'} 无权接入外部 A2A 节点，请先在顶栏切换为 SRE_APPROVER。`
      );
      return;
    }
    setBusy(true);
    setA2aNotice(null);
    try {
      await registerA2APeer(a2aEndpoint, token);
      const updatedPeers = await fetchA2APeers(token);
      onPeersUpdated(updatedPeers);
      setA2aPreview(null);
      setA2aNotice(`已成功接入 A2A 节点：${a2aEndpoint}`);
    } catch (err) {
      onError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleDeleteA2A = async (peerId: string) => {
    if (activeRole !== 'SRE_APPROVER') {
      setA2aNotice('权限不足：删除 A2A 节点需切换为 SRE_APPROVER。');
      return;
    }
    setBusy(true);
    try {
      await deleteA2APeer(peerId, token);
      onPeersUpdated(await fetchA2APeers(token));
    } catch (err) {
      onError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleTestGuidanceConnection = async () => {
    setGuidanceTesting(true);
    onError(null);
    try {
      const res = await testGuidanceConnection(token);
      setGuidanceConn(res);
    } catch (err) {
      onError(err instanceof Error ? err.message : String(err));
    } finally {
      setGuidanceTesting(false);
    }
  };

  const handleParseNL = async () => {
    if (!nlQuery.trim()) return;
    setBusy(true);
    onError(null);
    try {
      const draft = await parseNLIntent(nlQuery, token);
      setNlDraft(draft);
    } catch (err) {
      onError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleConfirmNL = async () => {
    if (!nlDraft) return;
    setBusy(true);
    onError(null);
    try {
      const inc = await confirmNLIntent(nlDraft, token);
      setNlDraft(null);
      setNlQuery('');
      onIncidentCreated(inc.id);
    } catch (err) {
      onError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div data-testid="a2a-console-page" className="max-w-7xl mx-auto px-6 py-5 grid grid-cols-1 lg:grid-cols-3 gap-5">
      {/* Panel 1: A2A External Agent Onboarding */}
      <div
        data-testid="a2a-onboarding-panel"
        className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-3"
      >
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold text-white flex items-center gap-2">
            <Globe className="h-4 w-4 text-cyan-400" />
            A2A 外部智能体接入
          </h2>
          <span className="text-xs text-slate-400">已接入 {a2aPeers.length} 个节点</span>
        </div>

        <div className="flex flex-wrap gap-2">
          <input
            type="text"
            data-testid="a2a-endpoint-input"
            value={a2aEndpoint}
            onChange={(e) => setA2aEndpoint(e.target.value)}
            placeholder="http://127.0.0.1:8020"
            className="flex-1 min-w-[180px] rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs font-mono text-slate-100 focus:outline-none focus:border-cyan-500"
          />
          <button
            type="button"
            data-testid="a2a-discover-btn"
            onClick={handleDiscoverA2A}
            disabled={busy}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 disabled:opacity-50 text-xs font-medium text-cyan-300 border border-cyan-500/30 transition cursor-pointer"
          >
            <Search className="h-3.5 w-3.5" />
            探测 Agent Card
          </button>
          {a2aPreview && (
            <button
              type="button"
              data-testid="a2a-register-btn"
              onClick={handleRegisterA2A}
              disabled={busy}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-cyan-600 hover:bg-cyan-500 disabled:opacity-50 text-xs font-semibold text-white transition cursor-pointer"
            >
              确认接入节点
            </button>
          )}
        </div>

        {a2aNotice && (
          <div className="rounded-lg border border-amber-500/40 bg-amber-950/30 px-3 py-2 text-xs text-amber-200">
            {a2aNotice}
          </div>
        )}

        {a2aPreview && (
          <div className="rounded-lg border border-cyan-500/30 bg-cyan-950/20 p-3 text-xs space-y-1.5">
            <div className="font-semibold text-cyan-200">
              {a2aPreview.card.name} (v{a2aPreview.card.version})
            </div>
            <div className="text-slate-300">{a2aPreview.card.description}</div>
            <div className="flex flex-wrap gap-1.5 pt-1">
              {a2aPreview.card.skills.map((sk) => (
                <span
                  key={sk.id}
                  className="px-2 py-0.5 rounded bg-slate-900 border border-cyan-500/30 text-[11px] font-mono text-cyan-300"
                >
                  {sk.id} [{sk.permission}]
                </span>
              ))}
            </div>
          </div>
        )}

        {a2aPeers.length > 0 && (
          <div className="space-y-1.5">
            {a2aPeers.map((peer) => (
              <div
                key={peer.base_url}
                className="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/60 px-3 py-2 text-xs"
              >
                <div className="min-w-0">
                  <div className="font-medium text-slate-200 truncate">{peer.card?.name ?? peer.base_url}</div>
                  <div className="text-[11px] font-mono text-slate-400 truncate">{peer.base_url}</div>
                </div>
                {peer.id && (
                  <button
                    type="button"
                    onClick={() => handleDeleteA2A(peer.id!)}
                    title="移除外部节点"
                    className="p-1 text-slate-400 hover:text-rose-400 transition cursor-pointer"
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                )}
              </div>
            ))}
          </div>
        )}
      </div>

      {/* Panel 2: Target Agent / System Connectivity */}
      <div
        data-testid="guidance-live-card"
        className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 flex flex-col justify-between space-y-3"
      >
        <div className="space-y-2.5">
          <div className="flex items-center justify-between gap-2">
            <h2 className="text-sm font-semibold text-white flex items-center gap-2">
              <Activity className="h-4 w-4 text-emerald-400" />
              目标 Agent / 系统连通性
            </h2>
            {guidanceConn ? (
              <span
                data-testid="guidance-mode-badge"
                className={`px-2 py-0.5 rounded-full text-[11px] font-semibold border ${
                  guidanceConn.adapter_mode === 'live'
                    ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                    : 'bg-amber-500/20 text-amber-300 border-amber-500/40'
                }`}
              >
                {(guidanceConn.adapter_mode ?? 'unknown').toUpperCase()}
              </span>
            ) : (
              <span className="px-2 py-0.5 rounded-full text-[11px] font-medium border bg-slate-800 text-slate-400 border-slate-700">
                未探测
              </span>
            )}
          </div>

          <p className="text-[11px] text-slate-400">
            凭据严格保留在服务端环境，不经浏览器传输；由后端代为执行只读连通性探测。
          </p>

          {guidanceConn ? (
            <div className="space-y-2 text-xs">
              {guidanceConn.error && (
                <div className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-2.5 py-1.5 text-[11px] text-rose-200">
                  {guidanceConn.error}
                </div>
              )}
              {guidanceConn.note && (
                <div className="rounded-lg border border-slate-700 bg-slate-950/70 px-2.5 py-1.5 text-[11px] text-slate-300">
                  {guidanceConn.note}
                </div>
              )}
              {guidanceConn.peer_found && !guidanceConn.error && (
                <div className="space-y-1.5">
                  <div className="rounded-lg border border-slate-800 bg-slate-950/70 px-2.5 py-2 space-y-1">
                    <div className="flex items-center justify-between">
                      <span className="font-mono font-medium text-slate-200">eie-neo4j</span>
                      <span
                        className={`px-1.5 py-0.5 rounded text-[10px] font-semibold border ${
                          guidanceConn.neo4j.available === true
                            ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                            : guidanceConn.neo4j.available === false
                            ? 'bg-rose-500/20 text-rose-300 border-rose-500/40'
                            : 'bg-slate-800 text-slate-300 border-slate-700'
                        }`}
                      >
                        {guidanceConn.neo4j.available === true
                          ? `ONLINE${guidanceConn.neo4j.rtt_ms != null ? ` · ${guidanceConn.neo4j.rtt_ms}ms` : ''}`
                          : guidanceConn.neo4j.available === false
                          ? 'OFFLINE'
                          : guidanceConn.neo4j.configured
                          ? '已配置'
                          : '未配置'}
                      </span>
                    </div>
                    <div className="text-[11px] text-slate-400">
                      URI：{guidanceConn.neo4j.configured ? '已配置' : '未配置'} | 密码：
                      {guidanceConn.neo4j_password_configured ? '已配置' : '未配置'}
                    </div>
                    {guidanceConn.neo4j.error && (
                      <div className="text-[10px] font-mono text-rose-300 break-all">
                        {guidanceConn.neo4j.error}
                      </div>
                    )}
                  </div>

                  <div className="rounded-lg border border-slate-800 bg-slate-950/70 px-2.5 py-2 space-y-1">
                    <div className="flex items-center justify-between">
                      <span className="font-mono font-medium text-slate-200">eie-advisor</span>
                      <span
                        className={`px-1.5 py-0.5 rounded text-[10px] font-semibold border ${
                          guidanceConn.advisor.available === true
                            ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40'
                            : guidanceConn.advisor.available === false
                            ? 'bg-rose-500/20 text-rose-300 border-rose-500/40'
                            : 'bg-slate-800 text-slate-300 border-slate-700'
                        }`}
                      >
                        {guidanceConn.advisor.available === true
                          ? `ONLINE${guidanceConn.advisor.rtt_ms != null ? ` · ${guidanceConn.advisor.rtt_ms}ms` : ''}`
                          : guidanceConn.advisor.available === false
                          ? 'OFFLINE'
                          : guidanceConn.advisor.configured
                          ? '已配置'
                          : '未配置'}
                      </span>
                    </div>
                    <div className="text-[11px] text-slate-400">
                      Health：{guidanceConn.rag_health_configured ? '已配置' : '未配置'} | Metrics：
                      {guidanceConn.rag_metrics_configured ? '已配置' : '未配置'}
                    </div>
                    {guidanceConn.advisor.error && (
                      <div className="text-[10px] font-mono text-rose-300 break-all">
                        {guidanceConn.advisor.error}
                      </div>
                    )}
                  </div>
                </div>
              )}
            </div>
          ) : (
            <div className="rounded-lg border border-slate-800/80 bg-slate-950/50 px-3 py-4 text-center text-[11px] text-slate-500">
              点击下方按钮测试目标 Agent 与后端依赖实时连通状态
            </div>
          )}
        </div>

        <button
          type="button"
          data-testid="guidance-test-connection-btn"
          onClick={handleTestGuidanceConnection}
          disabled={guidanceTesting}
          className="w-full inline-flex items-center justify-center gap-1.5 px-3 py-1.5 rounded-lg bg-emerald-600/90 hover:bg-emerald-500 disabled:opacity-50 text-xs font-semibold text-white transition cursor-pointer"
        >
          <Activity className={`h-3.5 w-3.5 ${guidanceTesting ? 'animate-spin' : ''}`} />
          {guidanceTesting ? '正在探测连通性...' : '一键测试连通性'}
        </button>
      </div>

      {/* Panel 3: Natural Language Troubleshooting */}
      <div
        data-testid="nl-troubleshooting-panel"
        className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-3"
      >
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold text-white flex items-center gap-2">
            <Sparkles className="h-4 w-4 text-indigo-400" />
            自然语言排障（Intent Preview → Confirm）
          </h2>
          <div className="flex gap-1.5 text-[11px]">
            <button
              type="button"
              onClick={() =>
                setNlQuery('帮我查一下导学系统的 Neo4j Cypher 为什么变慢了')
              }
              className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-300 cursor-pointer"
            >
              示例: Neo4j 慢查询
            </button>
            <button
              type="button"
              onClick={() =>
                setNlQuery('导学系统 RAG 向量检索 P99 延迟飙高，帮我排查一下')
              }
              className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-300 cursor-pointer"
            >
              示例: RAG 退化
            </button>
          </div>
        </div>

        <div className="flex gap-2">
          <input
            type="text"
            data-testid="nl-query-input"
            value={nlQuery}
            onChange={(e) => setNlQuery(e.target.value)}
            placeholder="输入自然语言排障指令，例如：帮我查一下导学系统 Neo4j 为什么变慢..."
            className="flex-1 rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 focus:outline-none focus:border-indigo-500"
          />
          <button
            type="button"
            data-testid="nl-parse-btn"
            onClick={handleParseNL}
            disabled={busy || !nlQuery.trim()}
            className="px-3 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-500 disabled:opacity-50 text-xs font-semibold text-white transition cursor-pointer"
          >
            解析意图
          </button>
        </div>

        {nlDraft && (
          <div
            data-testid="nl-draft-preview"
            className="rounded-lg border border-indigo-500/40 bg-indigo-950/20 p-3 text-xs space-y-2"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="font-semibold text-indigo-200">
                匹配 Runbook: {nlDraft.matched_runbook} | {nlDraft.fault_type}
              </span>
              <span className="px-2 py-0.5 rounded bg-slate-900 border border-indigo-500/30 text-[11px] font-mono text-indigo-300">
                A2A 节点: {nlDraft.target_a2a_peer ?? '自动匹配'}
              </span>
              {nlDraft.suggested_skill && (
                <span className="px-2 py-0.5 rounded bg-slate-900 border border-cyan-500/30 text-[11px] font-mono text-cyan-300">
                  Skill: {nlDraft.suggested_skill}
                </span>
              )}
            </div>
            <div className="text-slate-300">{nlDraft.parsed_summary}</div>
            <button
              type="button"
              data-testid="nl-confirm-btn"
              onClick={handleConfirmNL}
              disabled={busy}
              className="px-3.5 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-500 disabled:opacity-50 text-xs font-semibold text-white transition cursor-pointer"
            >
              确认并触发 A2A 只读诊断
            </button>
          </div>
        )}
      </div>
    </div>
  );
}
