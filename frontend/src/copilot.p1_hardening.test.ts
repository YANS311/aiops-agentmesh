import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SubmitDeduplicator, type StorageLike } from './copilot/idempotency.ts';
import {
  SingleFlightSync,
  mergeTracesMonotonic,
  shouldAcceptConversationDetail,
} from './copilot/snapshotGuard.ts';
import type { CopilotConversationDetail } from './api/copilot.ts';
import type { TraceEvent } from './types.ts';

function createMemoryStorage(): StorageLike & { dump: () => Record<string, string> } {
  const map = new Map<string, string>();
  return {
    getItem: (k: string) => map.get(k) ?? null,
    setItem: (k: string, v: string) => {
      map.set(k, v);
    },
    removeItem: (k: string) => {
      map.delete(k);
    },
    dump: () => Object.fromEntries(map.entries()),
  };
}

function makeDetail(overrides: Partial<CopilotConversationDetail>): CopilotConversationDetail {
  return {
    id: 'conv-1',
    owner_actor_id: 'sre-lead-01',
    owner_role: 'SRE_APPROVER',
    title: 'Test',
    status: 'DIAGNOSING',
    active_incident_id: 'inc-1',
    created_at: '2026-12-24T00:00:00Z',
    updated_at: '2026-12-24T00:00:01Z',
    pending_context: {},
    messages: [],
    conversation_version: 1,
    latest_message_id: 0,
    latest_trace_id: 0,
    incident: null,
    ...overrides,
  };
}

function makeTrace(id: number, incidentId = 'inc-1'): TraceEvent {
  return {
    id,
    incident_id: incidentId,
    agent_role: 'SYSTEM',
    event_type: 'DIAGNOSIS_STEP',
    risk_tier: 'NONE',
    summary: `trace-${id}`,
    payload: {},
    created_at: '2026-12-24T00:00:01Z',
  };
}

describe('Stage 1.0.2 Batch 4 — P1-1 First-turn conversation idempotency', () => {
  it('1. rebindScope preserves EXACT operation_id across __new__ -> real convId transition', () => {
    const storage = createMemoryStorage();
    const dedup = new SubmitDeduplicator(storage);
    const content = '帮我排查 order-ledger 慢 SQL 锁争用';

    const first = dedup.begin('__new__', content);
    assert.ok(first !== null);
    dedup.rebindScope(first.operationId, 'conv-real-123', content);
    // Message send fails (network drop) -> retainForRetry
    dedup.end(first.operationId, { retainForRetry: true });

    const retry = dedup.begin('conv-real-123', content);
    assert.ok(retry !== null);
    assert.equal(retry.operationId, first.operationId);
    assert.equal(retry.isRetry, true);
  });

  it('2. simulated refresh / close-reopen & multi-tab share operation_id with ZERO tokens/PII stored', () => {
    const sharedStorage = createMemoryStorage();
    const secretContent = '排查 order-ledger 私密备注 SENTINEL_PHONE_13900009999';

    // Tab 1 starts first-turn submit and simulates lost create receipt (crashes/refreshes before response)
    const tab1 = new SubmitDeduplicator(sharedStorage);
    const l1 = tab1.begin('__new__', secretContent);
    assert.ok(l1 !== null);
    tab1.end(l1.operationId, { retainForRetry: true });

    // Check persisted JSON has ZERO raw message text, PII, or tokens
    const rawBlob = JSON.stringify(sharedStorage.dump());
    assert.equal(rawBlob.includes('SENTINEL_PHONE_13900009999'), false);
    assert.equal(rawBlob.includes('Bearer'), false);
    assert.equal(rawBlob.includes('私密备注'), false);

    // Tab 2 / reopened page instantiates a brand-new SubmitDeduplicator backed by same storage
    const tab2AfterReopen = new SubmitDeduplicator(sharedStorage);
    const l2 = tab2AfterReopen.begin('__new__', secretContent);
    assert.ok(l2 !== null);
    assert.equal(l2.operationId, l1.operationId);
    assert.equal(l2.isRetry, true);
  });
});

describe('Stage 1.0.2 Batch 4 — P1-2 Authoritative snapshot monotonicity & trace merge', () => {
  it('1. rejects stale lower conversation_version EVEN IF stale snapshot has larger messages.length', () => {
    const newer = makeDetail({
      conversation_version: 5,
      latest_message_id: 20,
      latest_trace_id: 50,
      messages: [
        {
          id: 20,
          conversation_id: 'conv-1',
          role: 'assistant',
          message_type: 'plan',
          content: 'new',
          metadata_json: {},
          created_at: '2026-12-24T00:00:05Z',
        },
      ],
    });
    const staleWithMoreMessages = makeDetail({
      conversation_version: 4,
      latest_message_id: 19,
      latest_trace_id: 49,
      messages: [1, 2, 3, 4].map((id) => ({
        id,
        conversation_id: 'conv-1',
        role: 'user',
        message_type: 'query',
        content: `m${id}`,
        metadata_json: {},
        created_at: '2026-12-24T00:00:01Z',
      })),
    });

    assert.equal(shouldAcceptConversationDetail(staleWithMoreMessages, newer), false);
    assert.equal(shouldAcceptConversationDetail(newer, staleWithMoreMessages), true);
  });

  it('2. rejects out-of-order stale /sync with older incident.version or latest_trace_id', () => {
    const cur = makeDetail({
      conversation_version: 3,
      latest_message_id: 10,
      latest_trace_id: 30,
      incident: { version: 4, status: 'PENDING_APPROVAL' } as CopilotConversationDetail['incident'],
    });
    const staleInc = makeDetail({
      conversation_version: 3,
      latest_message_id: 10,
      latest_trace_id: 30,
      incident: { version: 3, status: 'DIAGNOSING' } as CopilotConversationDetail['incident'],
    });
    const staleTrace = makeDetail({
      conversation_version: 3,
      latest_message_id: 10,
      latest_trace_id: 29,
      incident: { version: 4, status: 'PENDING_APPROVAL' } as CopilotConversationDetail['incident'],
    });
    assert.equal(shouldAcceptConversationDetail(staleInc, cur), false);
    assert.equal(shouldAcceptConversationDetail(staleTrace, cur), false);
  });

  it('3. mergeTracesMonotonic interleaves backfill and live SSE without drops, dupes, or foreign incident traces', () => {
    const live = [makeTrace(12), makeTrace(15)];
    const backfill = [makeTrace(10), makeTrace(11), makeTrace(12), makeTrace(99, 'inc-FOREIGN')];
    const merged = mergeTracesMonotonic(live, backfill, 'inc-1');
    assert.deepEqual(
      merged.map((t) => t.id),
      [10, 11, 12, 15]
    );
  });

  it('4. SingleFlightSync coalesces burst triggers into 1 active + 1 trailing run', async () => {
    let calls = 0;
    let releaseFirst!: () => void;
    const firstDone = new Promise<void>((res) => {
      releaseFirst = res;
    });
    const sf = new SingleFlightSync(async () => {
      calls += 1;
      if (calls === 1) await firstDone;
    });

    const p1 = sf.trigger();
    const p2 = sf.trigger();
    const p3 = sf.trigger();
    assert.equal(calls, 1);
    releaseFirst();
    await Promise.all([p1, p2, p3]);
    assert.equal(calls, 2);
  });
});
