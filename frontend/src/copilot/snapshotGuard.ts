import type { CopilotConversationDetail } from '../api/copilot.ts';
import type { TraceEvent } from '../types.ts';

/**
 * Strictly server-authoritative monotonic snapshot comparison for Copilot detail state.
 *
 * Compares ONLY server-issued versions and database cursors:
 *   1. conversation_version (authoritative DB row version on copilot_conversations)
 *   2. latest_message_id (authoritative MAX(copilot_messages.id))
 *   3. active_incident_id link presence (never drop an already-linked incident)
 *   4. incident.version (authoritative DB row version on incidents, when same incident)
 *   5. latest_trace_id (authoritative MAX(trace_events.id), when same incident)
 *
 * Intentionally NEVER compares non-authoritative fields such as `messages.length`
 * or client wall-clock timestamps.
 */
export function shouldAcceptConversationDetail(
  incoming: CopilotConversationDetail,
  current: CopilotConversationDetail | null
): boolean {
  if (!current) return true;
  if (incoming.id !== current.id) return true;

  const incConvVer = incoming.conversation_version ?? 0;
  const curConvVer = current.conversation_version ?? 0;
  if (incConvVer !== curConvVer) {
    return incConvVer > curConvVer;
  }

  const incMsgId = incoming.latest_message_id ?? 0;
  const curMsgId = current.latest_message_id ?? 0;
  if (incMsgId !== curMsgId) {
    return incMsgId > curMsgId;
  }

  // Never let an unlinked snapshot overwrite a linked incident at the same version
  if (!incoming.active_incident_id && current.active_incident_id) {
    return false;
  }
  if (incoming.active_incident_id && !current.active_incident_id) {
    return true;
  }

  if (
    incoming.active_incident_id &&
    current.active_incident_id &&
    incoming.active_incident_id === current.active_incident_id
  ) {
    const incVer = incoming.incident?.version ?? 0;
    const curVer = current.incident?.version ?? 0;
    if (incVer !== curVer) {
      return incVer > curVer;
    }

    const incTraceId = incoming.latest_trace_id ?? 0;
    const curTraceId = current.latest_trace_id ?? 0;
    if (incTraceId !== curTraceId) {
      return incTraceId > curTraceId;
    }
  }

  return true;
}

/**
 * Monotonic merge of historical backfill traces and live SSE traces for a single incident.
 * Strictly drops events belonging to any foreign incident_id, deduplicates by numeric id,
 * and returns ascending order so interleaved arrivals never lose records.
 */
export function mergeTracesMonotonic(
  existing: TraceEvent[],
  incoming: TraceEvent[],
  expectedIncidentId: string
): TraceEvent[] {
  const byId = new Map<number, TraceEvent>();
  for (const ev of existing) {
    if (ev && ev.incident_id === expectedIncidentId && typeof ev.id === 'number') {
      byId.set(ev.id, ev);
    }
  }
  for (const ev of incoming) {
    if (ev && ev.incident_id === expectedIncidentId && typeof ev.id === 'number') {
      byId.set(ev.id, ev);
    }
  }
  return Array.from(byId.values()).sort((a, b) => a.id - b.id);
}

/**
 * Coalesces burst SSE sync notifications into at most 1 in-flight request plus 1 trailing run.
 */
export class SingleFlightSync {
  private readonly fn: () => Promise<void>;
  private running = false;
  private pending = false;
  private activePromise: Promise<void> | null = null;

  constructor(fn: () => Promise<void>) {
    this.fn = fn;
  }

  trigger(): Promise<void> {
    if (this.running) {
      this.pending = true;
      return this.activePromise ?? Promise.resolve();
    }
    this.running = true;
    const loop = (async () => {
      try {
        do {
          this.pending = false;
          await this.fn();
        } while (this.pending);
      } finally {
        this.running = false;
        this.activePromise = null;
      }
    })();
    this.activePromise = loop;
    return loop;
  }
}
