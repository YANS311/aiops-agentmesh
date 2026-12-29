import type { TraceEvent } from '../types.ts';
import { mergeTracesMonotonic } from './snapshotGuard.ts';

export interface ScopedTraceState {
  traces: TraceEvent[];
  maxTraceId: number;
}

const EMPTY_TRACE_STATE: ScopedTraceState = {
  traces: [],
  maxTraceId: 0,
};

/**
 * Per-(actorScope, conversationId, incidentId) trace list & SSE cursor cache (A-02).
 *
 * Guarantees:
 * - Unseen incidents strictly start at cursor `0` (never inheriting a sibling incident's cursor).
 * - Returning IA -> IB -> IA restores IA's own monotonic cursor without losing or replaying traces.
 * - Foreign `incident_id` events are dropped inside `mergeTracesMonotonic`.
 */
export class ScopedTraceCache {
  private readonly entries = new Map<string, ScopedTraceState>();

  private makeKey(actorScope: string, convId: string, incidentId: string): string {
    return `${actorScope}::${convId}::${incidentId}`;
  }

  get(actorScope: string, convId: string, incidentId: string): ScopedTraceState {
    return this.entries.get(this.makeKey(actorScope, convId, incidentId)) ?? EMPTY_TRACE_STATE;
  }

  getCursor(actorScope: string, convId: string, incidentId: string): number {
    return this.entries.get(this.makeKey(actorScope, convId, incidentId))?.maxTraceId ?? 0;
  }

  merge(
    actorScope: string,
    convId: string,
    incidentId: string,
    incoming: TraceEvent[]
  ): ScopedTraceState {
    const key = this.makeKey(actorScope, convId, incidentId);
    const prev = this.entries.get(key) ?? EMPTY_TRACE_STATE;
    const merged = mergeTracesMonotonic(prev.traces, incoming, incidentId);
    let maxTraceId = prev.maxTraceId;
    for (const ev of merged) {
      if (ev.id > maxTraceId) {
        maxTraceId = ev.id;
      }
    }
    const next: ScopedTraceState = { traces: merged, maxTraceId };
    this.entries.set(key, next);
    return next;
  }

  clearAll(): void {
    this.entries.clear();
  }
}
