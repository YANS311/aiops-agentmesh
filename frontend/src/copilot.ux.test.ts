import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  SSE_STATUS_LABEL,
  isIncidentStreamingActive,
  resolveInitialConversationSelection,
  transitionSseStatus,
} from './copilot/sseLifecycle.ts';

describe('Stage 1.0.1 Batch D: SSE status, subscription stability & F5 identity recovery (P1)', () => {
  it('1. SSE error entering REST polling transitions status to polling (降级轮询中), never synced', () => {
    assert.equal(SSE_STATUS_LABEL.live, 'SSE 实时订阅中');
    assert.equal(SSE_STATUS_LABEL.polling, '降级轮询中');
    assert.equal(SSE_STATUS_LABEL.synced, '已同步');

    const afterStart = transitionSseStatus('synced', 'subscribe_started');
    assert.equal(afterStart, 'live');

    const afterError = transitionSseStatus(afterStart, 'sse_error_fallback_polling');
    assert.equal(afterError, 'polling');
    assert.notEqual(afterError, 'synced', 'must NOT falsely show 已同步 during REST polling fallback');

    const afterComplete = transitionSseStatus(afterError, 'stream_completed');
    assert.equal(afterComplete, 'synced');

    const afterUnsub = transitionSseStatus('live', 'unsubscribed');
    assert.equal(afterUnsub, 'synced');
  });

  it('2. Intermediate Incident status changes do NOT change isIncidentStreamingActive (prevents SSE rebuild)', () => {
    const states = ['OPEN', 'TRIAGING', 'DIAGNOSING', 'EXECUTING_REMEDIATION'];
    for (const st of states) {
      assert.equal(isIncidentStreamingActive('inc-1', st), true, `${st} must keep same SSE subscription active`);
    }
    const terminalOrGate = ['PENDING_APPROVAL', 'NEEDS_HUMAN_REVIEW', 'RESOLVED', 'REJECTED', 'FAILED'];
    for (const st of terminalOrGate) {
      assert.equal(isIncidentStreamingActive('inc-1', st), false, `${st} must stop SSE streaming`);
    }
    assert.equal(isIncidentStreamingActive(null, 'OPEN'), false);

    // Simulate effect dependency check across OPEN -> TRIAGING -> DIAGNOSING
    let subscribeCount = 0;
    let prevKey: string | null = null;
    for (const st of ['OPEN', 'TRIAGING', 'DIAGNOSING']) {
      const nextActive = isIncidentStreamingActive('inc-1', st);
      const key = nextActive ? 'inc-1::active' : 'inactive';
      if (key !== prevKey) {
        if (nextActive) subscribeCount += 1;
        prevKey = key;
      }
    }
    assert.equal(subscribeCount, 1, 'intermediate status updates must NOT recreate SSE subscription');
  });

  it('3. Refresh under wrong/unrestored identity preserves URL conversation and requests identity recovery', () => {
    // URL points to approver's private conversation, but current actor only owns viewer conv
    const underWrongRole = resolveInitialConversationSelection({
      urlConvId: 'conv-approver-123',
      storedConvId: 'conv-approver-123',
      ownedConvIds: ['conv-viewer-999'],
    });
    assert.deepEqual(underWrongRole, {
      mode: 'identity_recovery_required',
      preservedUrlConvId: 'conv-approver-123',
    });

    // Once identity is restored (approver owns conv-approver-123), loads target directly
    const underRestoredRole = resolveInitialConversationSelection({
      urlConvId: 'conv-approver-123',
      storedConvId: 'conv-other',
      ownedConvIds: ['conv-other', 'conv-approver-123'],
    });
    assert.deepEqual(underRestoredRole, {
      mode: 'load',
      convId: 'conv-approver-123',
    });

    // Without explicit URL param, falls back to stored owned conv or first owned conv
    const fallbackStored = resolveInitialConversationSelection({
      urlConvId: null,
      storedConvId: 'conv-2',
      ownedConvIds: ['conv-1', 'conv-2'],
    });
    assert.deepEqual(fallbackStored, { mode: 'load', convId: 'conv-2' });

    const empty = resolveInitialConversationSelection({
      urlConvId: null,
      storedConvId: null,
      ownedConvIds: [],
    });
    assert.deepEqual(empty, { mode: 'empty' });
  });
});
