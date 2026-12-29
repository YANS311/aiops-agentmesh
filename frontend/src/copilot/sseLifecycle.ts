export type SseStatus = 'live' | 'polling' | 'synced';

export const SSE_STATUS_LABEL: Record<SseStatus, string> = {
  live: 'SSE 实时订阅中',
  polling: '降级轮询中',
  synced: '已同步',
};

export type SseLifecycleEvent =
  | 'subscribe_started'
  | 'sse_error_fallback_polling'
  | 'stream_completed'
  | 'unsubscribed';

const NON_STREAMING_INCIDENT_STATUSES = new Set([
  'PENDING_APPROVAL',
  'NEEDS_HUMAN_REVIEW',
  'RESOLVED',
  'REJECTED',
  'FAILED',
]);

export function transitionSseStatus(
  _current: SseStatus,
  event: SseLifecycleEvent
): SseStatus {
  if (event === 'subscribe_started') return 'live';
  if (event === 'sse_error_fallback_polling') return 'polling';
  return 'synced';
}

/**
 * Returns true while an Incident is actively progressing and warrants one continuous SSE subscription.
 * Intermediate transitions (OPEN -> TRIAGING -> DIAGNOSING -> EXECUTING_REMEDIATION) all return true,
 * preventing unnecessary SSE teardown/reopen churn.
 */
export function isIncidentStreamingActive(
  incidentId: string | null | undefined,
  incidentStatus: string | null | undefined
): boolean {
  if (!incidentId) return false;
  if (!incidentStatus) return true;
  return !NON_STREAMING_INCIDENT_STATUSES.has(incidentStatus.toUpperCase());
}

export type InitialConversationSelection =
  | { mode: 'load'; convId: string }
  | { mode: 'identity_recovery_required'; preservedUrlConvId: string }
  | { mode: 'empty' };

/**
 * Resolve initial Copilot conversation after load/F5 WITHOUT silently switching away
 * from an explicit URL `?conversation=` belonging to another/unrestored identity.
 */
export function resolveInitialConversationSelection(params: {
  urlConvId: string | null;
  storedConvId: string | null;
  ownedConvIds: string[];
}): InitialConversationSelection {
  const { urlConvId, storedConvId, ownedConvIds } = params;
  const owned = new Set(ownedConvIds);

  if (urlConvId) {
    if (owned.has(urlConvId)) {
      return { mode: 'load', convId: urlConvId };
    }
    return {
      mode: 'identity_recovery_required',
      preservedUrlConvId: urlConvId,
    };
  }

  if (storedConvId && owned.has(storedConvId)) {
    return { mode: 'load', convId: storedConvId };
  }
  if (ownedConvIds.length > 0) {
    return { mode: 'load', convId: ownedConvIds[0] };
  }
  return { mode: 'empty' };
}
