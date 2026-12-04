import { useCallback, useEffect, useState } from 'react';
import { Activity, RefreshCw, Search, ShieldCheck } from 'lucide-react';
import { fetchTracesPaged } from '../api';
import type { IncidentSummary, TraceEvent } from '../types';
import { ObservabilityPanel } from './ObservabilityPanel';
import { PaginationBar } from './PaginationBar';

interface AuditAndObservabilityPageProps {
  token: string;
  incidents: IncidentSummary[];
  initialIncidentId?: string | null;
}

export function AuditAndObservabilityPage({
  token,
  incidents,
  initialIncidentId = null,
}: AuditAndObservabilityPageProps) {
  const [selectedIncidentId, setSelectedIncidentId] = useState<string>(
    initialIncidentId || incidents[0]?.id || ''
  );

  useEffect(() => {
    if (!selectedIncidentId && incidents.length > 0) {
      setSelectedIncidentId(incidents[0].id);
    }
  }, [incidents, selectedIncidentId]);

  const [traces, setTraces] = useState<TraceEvent[]>([]);
  const [page, setPage] = useState<number>(1);
  const [pageSize, setPageSize] = useState<number>(10);
  const [total, setTotal] = useState<number>(0);
  const [totalPages, setTotalPages] = useState<number>(0);
  const [searchText, setSearchText] = useState<string>('');
  const [eventTypeFilter, setEventTypeFilter] = useState<string>('');
  const [filterByIncident, setFilterByIncident] = useState<boolean>(false);
  const [sortOrder, setSortOrder] = useState<'desc' | 'asc'>('desc');
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  const selectedIncident = incidents.find((i) => i.id === selectedIncidentId) ?? null;

  const loadTraces = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetchTracesPaged(token, {
        page,
        page_size: pageSize,
        incident_id: filterByIncident && selectedIncidentId ? selectedIncidentId : undefined,
        event_type: eventTypeFilter || undefined,
        q: searchText || undefined,
        sort_order: sortOrder,
      });
      setTraces(res.items);
      setTotal(res.total);
      setTotalPages(res.total_pages);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }, [token, page, pageSize, filterByIncident, selectedIncidentId, eventTypeFilter, searchText, sortOrder]);

  useEffect(() => {
    void loadTraces();
  }, [loadTraces]);

  return (
    <div data-testid="observability-audit-page" className="max-w-7xl mx-auto px-6 py-5 space-y-6">
      {/* Server-side Paginated Audit Trail */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <ShieldCheck className="h-5 w-5 text-emerald-400" />
            <div>
              <h2 className="text-sm font-semibold text-white">不可变审计轨迹日志（服务端分页）</h2>
              <p className="text-xs text-slate-400">
                实时查询 PG16 `trace_events` 审计记录，支持关键词搜索、事件类型筛选与跨页翻页
              </p>
            </div>
          </div>
          <button
            type="button"
            data-testid="audit-refresh-btn"
            onClick={() => void loadTraces()}
            disabled={loading}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 disabled:opacity-50 text-xs font-medium text-slate-200 cursor-pointer"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
            {loading ? '加载中...' : '刷新日志'}
          </button>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-4 gap-2.5">
          <div className="relative">
            <Search className="h-3.5 w-3.5 text-slate-500 absolute left-2.5 top-2.5" />
            <input
              type="text"
              data-testid="audit-search-input"
              value={searchText}
              onChange={(e) => {
                setPage(1);
                setSearchText(e.target.value);
              }}
              placeholder="搜索摘要 / 角色 / 事件类型..."
              className="w-full rounded-lg bg-slate-950 border border-slate-700 pl-8 pr-2.5 py-1.5 text-xs text-white focus:outline-none focus:border-indigo-500"
            />
          </div>

          <input
            type="text"
            data-testid="audit-event-type-input"
            value={eventTypeFilter}
            onChange={(e) => {
              setPage(1);
              setEventTypeFilter(e.target.value);
            }}
            placeholder="精确事件类型（如 APPROVAL_GRANTED）"
            className="w-full rounded-lg bg-slate-950 border border-slate-700 px-2.5 py-1.5 text-xs text-white focus:outline-none focus:border-indigo-500"
          />

          <select
            value={sortOrder}
            onChange={(e) => {
              setPage(1);
              setSortOrder(e.target.value as 'asc' | 'desc');
            }}
            className="rounded-lg bg-slate-950 border border-slate-700 px-2.5 py-1.5 text-xs text-slate-200"
          >
            <option value="desc">时间倒序（最新优先）</option>
            <option value="asc">时间正序（最早优先）</option>
          </select>

          <label className="inline-flex items-center gap-2 rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-300 cursor-pointer">
            <input
              type="checkbox"
              checked={filterByIncident}
              onChange={(e) => {
                setPage(1);
                setFilterByIncident(e.target.checked);
              }}
              className="accent-indigo-500"
            />
            <span>仅看下方选中故障单</span>
          </label>
        </div>

        {error && (
          <div className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-xs text-rose-200">
            {error}
          </div>
        )}

        <div className="overflow-x-auto rounded-lg border border-slate-800">
          <table className="w-full text-left text-xs">
            <thead className="bg-slate-950/80 text-slate-400 border-b border-slate-800">
              <tr>
                <th className="py-2 px-3">ID</th>
                <th className="py-2 px-3">事件类型</th>
                <th className="py-2 px-3">角色</th>
                <th className="py-2 px-3">风险等级</th>
                <th className="py-2 px-3">摘要</th>
                <th className="py-2 px-3">时间</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/80">
              {traces.map((ev) => (
                <tr key={ev.id} className="hover:bg-slate-800/30">
                  <td className="py-2 px-3 font-mono text-[11px] text-slate-400">#{ev.id}</td>
                  <td className="py-2 px-3 font-mono text-indigo-300">{ev.event_type}</td>
                  <td className="py-2 px-3 text-slate-300">{ev.agent_role}</td>
                  <td className="py-2 px-3 font-mono text-[11px] text-amber-300">{ev.risk_tier}</td>
                  <td className="py-2 px-3 text-slate-200 max-w-md truncate" title={ev.summary}>
                    {ev.summary}
                  </td>
                  <td className="py-2 px-3 text-slate-400 whitespace-nowrap">
                    {new Date(ev.created_at).toLocaleString()}
                  </td>
                </tr>
              ))}
              {traces.length === 0 && !loading && (
                <tr>
                  <td colSpan={6} className="py-6 text-center text-slate-400">
                    暂无匹配的审计轨迹记录。
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>

        <PaginationBar
          page={page}
          pageSize={pageSize}
          total={total}
          totalPages={totalPages}
          onPageChange={setPage}
          onPageSizeChange={(sz) => {
            setPage(1);
            setPageSize(sz);
          }}
          pageSizeOptions={[10, 20, 50]}
          testIdPrefix="audit-pagination"
        />
      </section>

      {/* Full-Trace Observability Waterfall + Logs */}
      <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Activity className="h-4 w-4 text-cyan-400" />
            <h3 className="text-sm font-semibold text-white">故障单全链路 Span 瀑布图 &amp; Loki 日志</h3>
          </div>
          {incidents.length > 0 && (
            <select
              value={selectedIncidentId}
              onChange={(e) => setSelectedIncidentId(e.target.value)}
              className="rounded-lg bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs text-slate-100 max-w-md"
            >
              {incidents.map((inc) => (
                <option key={inc.id} value={inc.id}>
                  [{inc.status}] {inc.title} ({inc.service_name})
                </option>
              ))}
            </select>
          )}
        </div>

        {selectedIncident ? (
          <ObservabilityPanel
            incidentId={selectedIncident.id}
            token={token}
            incidentStatus={selectedIncident.status}
          />
        ) : (
          <div className="text-xs text-slate-400 py-4 text-center">
            暂无可观测的故障单，请先在「故障排障控制台」注入或触发故障。
          </div>
        )}
      </section>
    </div>
  );
}
