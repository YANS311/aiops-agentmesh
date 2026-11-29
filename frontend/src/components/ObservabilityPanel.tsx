import { useCallback, useEffect, useState } from 'react';
import {
  Activity,
  AlertCircle,
  ExternalLink,
  FileText,
  Filter,
  Layers,
  RefreshCw,
} from 'lucide-react';
import { fetchIncidentObservability } from '../api';
import type { IncidentObservability, ObservabilitySpan } from '../types';

const SERVICE_STYLE: Record<string, { badge: string; bar: string }> = {
  'aiops-api': {
    badge: 'bg-sky-500/20 text-sky-300 border-sky-500/40',
    bar: 'bg-sky-400',
  },
  'aiops-worker': {
    badge: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
    bar: 'bg-emerald-400',
  },
  'aiops-relay': {
    badge: 'bg-purple-500/20 text-purple-300 border-purple-500/40',
    bar: 'bg-purple-400',
  },
};

function getServiceStyle(serviceName: string) {
  return (
    SERVICE_STYLE[serviceName] ?? {
      badge: 'bg-slate-700/60 text-slate-200 border-slate-600',
      bar: 'bg-indigo-400',
    }
  );
}

interface ObservabilityPanelProps {
  incidentId: string;
  token: string;
  incidentStatus: string;
}

export function ObservabilityPanel({
  incidentId,
  token,
  incidentStatus,
}: ObservabilityPanelProps) {
  const [data, setData] = useState<IncidentObservability | null>(null);
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);
  const [includeLowLevel, setIncludeLowLevel] = useState<boolean>(false);
  const [selectedSpan, setSelectedSpan] = useState<ObservabilitySpan | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetchIncidentObservability(incidentId, token, includeLowLevel);
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }, [incidentId, token, includeLowLevel]);

  useEffect(() => {
    setSelectedSpan(null);
    void load();
  }, [load, incidentStatus]);

  const totalDuration = Math.max(data?.total_duration_ms ?? 0, 1);
  const filteredLogs = (data?.logs ?? []).filter((entry) => {
    if (!selectedSpan) return true;
    return (
      entry.span_id === selectedSpan.span_id ||
      entry.service_name === selectedSpan.service_name
    );
  });

  return (
    <div data-testid="observability-panel" className="space-y-4">
      {/* Header Controls */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2">
            <Activity className="h-4 w-4 text-cyan-400" />
            <h3 className="text-sm font-semibold text-white">
              跨进程业务主干链路 &amp; 关联日志
            </h3>
            {data?.trace_id && (
              <span
                data-testid="observability-trace-id"
                className="text-[11px] font-mono px-2 py-0.5 rounded bg-slate-950 text-cyan-300 border border-cyan-500/30"
              >
                trace_id: {data.trace_id}
              </span>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <label className="inline-flex items-center gap-1.5 text-xs text-slate-300 bg-slate-950/70 border border-slate-700 rounded-lg px-2.5 py-1.5 cursor-pointer select-none">
              <input
                type="checkbox"
                data-testid="toggle-low-level-spans"
                checked={includeLowLevel}
                onChange={(e) => setIncludeLowLevel(e.target.checked)}
                className="accent-cyan-400"
              />
              <Layers className="h-3.5 w-3.5 text-slate-400" />
              <span>
                展开全部底层 Span
                {data && data.hidden_low_level_spans > 0
                  ? ` (+${data.hidden_low_level_spans})`
                  : ''}
              </span>
            </label>

            <button
              type="button"
              onClick={() => void load()}
              disabled={loading}
              className="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 disabled:opacity-50 text-xs text-slate-200 border border-slate-700 cursor-pointer"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
              刷新
            </button>

            {data?.grafana_trace_url && (
              <a
                data-testid="grafana-deep-link"
                href={data.grafana_trace_url}
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-xs font-semibold text-white transition"
              >
                <span>在 Grafana 中深度排查</span>
                <ExternalLink className="h-3.5 w-3.5" />
              </a>
            )}
          </div>
        </div>

        {/* Service Legend & Summary Metrics */}
        {data && (
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-slate-400 pt-1 border-t border-slate-800/80">
            <div className="flex flex-wrap items-center gap-2">
              {['aiops-api', 'aiops-worker', 'aiops-relay'].map((svc) => (
                <span
                  key={svc}
                  className={`px-2 py-0.5 rounded-full text-[11px] font-mono border ${getServiceStyle(svc).badge}`}
                >
                  {svc}
                </span>
              ))}
            </div>
            <div className="font-mono text-[11px] text-slate-300">
              主干阶段: <strong className="text-cyan-300">{data.business_span_count}</strong> / 总
              Span: <strong>{data.total_spans}</strong> | 总耗时:{' '}
              <strong>{data.total_duration_ms.toFixed(1)} ms</strong>
            </div>
          </div>
        )}
      </div>

      {error && (
        <div className="rounded-xl border border-rose-500/40 bg-rose-950/30 p-3.5 text-xs text-rose-200 flex items-center gap-2">
          <AlertCircle className="h-4 w-4 shrink-0" />
          <span>加载可观测性数据失败：{error}</span>
        </div>
      )}

      {/* Degradation Notice */}
      {data && (!data.tempo_available || !data.loki_available) && (
        <div
          data-testid="observability-degraded-banner"
          className="rounded-xl border border-amber-500/40 bg-amber-950/25 p-3.5 text-xs text-amber-200 space-y-1"
        >
          <div className="font-semibold flex items-center gap-1.5">
            <AlertCircle className="h-4 w-4 text-amber-400" />
            <span>可观测性后端降级提示</span>
          </div>
          {!data.tempo_available && (
            <div>• Tempo 链路不可用：{data.tempo_error ?? '未启动或网络不可达'}</div>
          )}
          {!data.loki_available && (
            <div>• Loki 日志不可用：{data.loki_error ?? '未启动或网络不可达'}</div>
          )}
          <div className="text-amber-300/80">
            提示：使用{' '}
            <code className="font-mono">
              docker compose -f docker-compose.prod.yml -f docker-compose.observability.yml up -d
            </code>{' '}
            启动可观测性叠加栈后即可采集实时链路与日志。
          </div>
        </div>
      )}

      {/* Simplified Waterfall */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-2.5">
        <div className="flex items-center justify-between text-xs">
          <span className="font-semibold text-slate-200">
            业务阶段瀑布图（点击任意阶段可联动筛选下方日志）
          </span>
          {selectedSpan && (
            <button
              type="button"
              onClick={() => setSelectedSpan(null)}
              className="inline-flex items-center gap-1 text-cyan-300 hover:text-cyan-200 cursor-pointer"
            >
              <Filter className="h-3 w-3" />
              已筛选：{selectedSpan.stage_name ?? selectedSpan.name}（点击清除）
            </button>
          )}
        </div>

        {!data || data.spans.length === 0 ? (
          <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-6 text-center text-xs text-slate-400">
            {loading
              ? '正在从 Tempo 拉取链路数据...'
              : '暂无可展示的 Span 数据（若刚触发排障，请等待 2 秒后点击刷新）。'}
          </div>
        ) : (
          <div data-testid="observability-waterfall" className="space-y-1.5 max-h-96 overflow-y-auto pr-1">
            {data.spans.map((sp) => {
              const style = getServiceStyle(sp.service_name);
              const leftPct = Math.min(96, Math.max(0, (sp.offset_ms / totalDuration) * 100));
              const widthPct = Math.max(
                1.5,
                Math.min(100 - leftPct, (sp.duration_ms / totalDuration) * 100)
              );
              const isSelected = selectedSpan?.span_id === sp.span_id;

              return (
                <button
                  key={sp.span_id}
                  type="button"
                  onClick={() => setSelectedSpan(isSelected ? null : sp)}
                  className={`w-full text-left rounded-lg border px-3 py-2 transition cursor-pointer ${
                    isSelected
                      ? 'bg-slate-800 border-cyan-400/70'
                      : 'bg-slate-950/70 border-slate-800 hover:border-slate-700'
                  }`}
                >
                  <div className="grid grid-cols-12 items-center gap-2 text-xs">
                    <div className="col-span-5 flex items-center gap-2 min-w-0">
                      <span
                        className={`px-1.5 py-0.5 rounded text-[10px] font-mono border shrink-0 ${style.badge}`}
                      >
                        {sp.service_name}
                      </span>
                      <span className="truncate font-medium text-slate-100" title={sp.name}>
                        {sp.stage_name ?? sp.name}
                      </span>
                    </div>

                    <div className="col-span-5">
                      <div className="relative h-2.5 w-full rounded bg-slate-800/90 overflow-hidden">
                        <div
                          className={`absolute top-0 bottom-0 rounded ${
                            sp.status === 'ERROR' ? 'bg-rose-500' : style.bar
                          }`}
                          style={{ left: `${leftPct}%`, width: `${widthPct}%` }}
                        />
                      </div>
                    </div>

                    <div className="col-span-2 text-right font-mono text-[11px] text-slate-300">
                      {sp.duration_ms.toFixed(1)} ms
                    </div>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>

      {/* Linked Structured Logs from Loki */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-2.5">
        <div className="flex items-center justify-between text-xs">
          <div className="font-semibold text-slate-200 flex items-center gap-1.5">
            <FileText className="h-3.5 w-3.5 text-emerald-400" />
            <span>关联结构化日志（Loki）</span>
          </div>
          <span className="font-mono text-[11px] text-slate-400">
            {filteredLogs.length} / {data?.logs.length ?? 0} 条
          </span>
        </div>

        {filteredLogs.length === 0 ? (
          <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-5 text-center text-xs text-slate-400">
            暂无匹配的 Loki 结构化日志。
          </div>
        ) : (
          <div data-testid="observability-logs" className="space-y-1.5 max-h-72 overflow-y-auto pr-1">
            {filteredLogs.map((log, idx) => {
              const style = getServiceStyle(log.service_name);
              return (
                <div
                  key={`${log.timestamp_ns}-${idx}`}
                  className="rounded-lg border border-slate-800 bg-slate-950/75 px-3 py-2 text-xs font-mono space-y-1"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
                    <div className="flex items-center gap-2">
                      <span className={`px-1.5 py-0.5 rounded border ${style.badge}`}>
                        {log.service_name}
                      </span>
                      <span
                        className={`px-1.5 py-0.5 rounded ${
                          log.level === 'ERROR'
                            ? 'bg-rose-500/20 text-rose-300'
                            : log.level === 'WARNING'
                            ? 'bg-amber-500/20 text-amber-300'
                            : 'bg-slate-800 text-slate-300'
                        }`}
                      >
                        {log.level}
                      </span>
                      {log.span_id && (
                        <span className="text-slate-500">span={log.span_id.slice(0, 8)}</span>
                      )}
                    </div>
                    <span className="text-slate-500">{log.timestamp_iso}</span>
                  </div>
                  <div className="text-slate-200 break-all">{log.message}</div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}
