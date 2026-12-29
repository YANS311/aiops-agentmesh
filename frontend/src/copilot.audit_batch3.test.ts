import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  ExplicitCreateIdempotency,
  SubmitDeduplicator,
  buildActorScope,
  type LockManagerLike,
  type StorageLike,
} from './copilot/idempotency.ts';
import { CopilotSessionController } from './copilot/sessionGuard.ts';
import { ScopedTraceCache } from './copilot/traceCursorStore.ts';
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

function createSerialLockManager(): LockManagerLike {
  const queues = new Map<string, Promise<unknown>>();
  return {
    async request<T>(name: string, cb: () => Promise<T> | T): Promise<T> {
      const prev = queues.get(name) ?? Promise.resolve();
      const next = prev.then(() => cb());
      queues.set(
        name,
        next.catch(() => {})
      );
      return next;
    },
  };
}

function makeTrace(id: number, incidentId: string, summary = `trace-${id}`): TraceEvent {
  return {
    id,
    incident_id: incidentId,
    agent_role: 'DB_AGENT',
    event_type: 'TOOL_RESULT',
    risk_tier: 'NONE',
    summary,
    payload: {},
    created_at: '2026-12-25T08:00:00Z',
  };
}

describe('Batch 3 — A-01 multi-tab pending credential isolation & explicit create idempotency', () => {
  it('1. tab A completing must NOT erase tab B pending retry credential across reload', () => {
    const sharedStorage = createMemoryStorage();
    const tabA = new SubmitDeduplicator(sharedStorage);
    const tabB = new SubmitDeduplicator(sharedStorage);

    const leaseA = tabA.begin('conv-A', '排查 catalog-gateway 缓存异常');
    const leaseB = tabB.begin('conv-B', '排查 order-ledger 锁等待');
    assert.ok(leaseA !== null);
    assert.ok(leaseB !== null);

    // Tab A finishes and clears only its own entry; Tab B is still awaiting receipt
    tabA.end(leaseA.operationId, { retainForRetry: false });

    const tabBAfterReload = new SubmitDeduplicator(sharedStorage);
    const retryB = tabBAfterReload.begin('conv-B', '排查 order-ledger 锁等待');
    assert.ok(retryB !== null);
    assert.equal(retryB.operationId, leaseB.operationId);
    assert.equal(retryB.isRetry, true);
  });

  it('2. distinct pending operations are stored under isolated per-entry keys (zero whole-table overwrite)', () => {
    const sharedStorage = createMemoryStorage();
    const tabA = new SubmitDeduplicator(sharedStorage);
    const tabB = new SubmitDeduplicator(sharedStorage);

    const leaseA = tabA.begin('conv-A', '排查 catalog-gateway 缓存异常');
    const leaseB = tabB.begin('conv-B', '排查 order-ledger 锁等待');
    assert.ok(leaseA !== null);
    assert.ok(leaseB !== null);

    const keys = Object.keys(sharedStorage.dump());
    assert.equal(keys.length, 2, `Expected 2 isolated keys, got ${JSON.stringify(keys)}`);
    assert.equal(keys.every((k) => k.startsWith('aiops_copilot_op_v2:')), true);
  });

  it('3. verified actor scope isolates identical content & conversation across accounts without leaking raw actor_id', () => {
    const sharedStorage = createMemoryStorage();
    const aliceScope = buildActorScope({ actor_id: 'alice-sre', role: 'SRE_APPROVER', team_id: 'team-alpha' });
    const bobScope = buildActorScope({ actor_id: 'bob-sre', role: 'SRE_APPROVER', team_id: 'team-alpha' });
    assert.ok(aliceScope !== null && bobScope !== null);

    const alice = new SubmitDeduplicator(sharedStorage, { actorScope: aliceScope });
    const bob = new SubmitDeduplicator(sharedStorage, { actorScope: bobScope });

    const a1 = alice.begin('conv-shared', '排查 order-ledger 锁等待');
    const b1 = bob.begin('conv-shared', '排查 order-ledger 锁等待');
    assert.ok(a1 !== null && b1 !== null);
    assert.notEqual(b1.operationId, a1.operationId);
    assert.equal(b1.isRetry, false);

    // Raw actor_id and raw content must NEVER enter shared storage
    const dumpStr = JSON.stringify(sharedStorage.dump());
    assert.equal(dumpStr.includes('alice-sre'), false);
    assert.equal(dumpStr.includes('bob-sre'), false);
    assert.equal(dumpStr.includes('锁等待'), false);

    // Bob completing must NOT erase Alice's pending op
    bob.end(b1.operationId, { retainForRetry: false });
    const a2 = new SubmitDeduplicator(sharedStorage, { actorScope: aliceScope }).begin(
      'conv-shared',
      '排查 order-ledger 锁等待'
    );
    assert.ok(a2 !== null);
    assert.equal(a2.operationId, a1.operationId);
    assert.equal(a2.isRetry, true);
  });

  it('4. unverified actor (null scope) NEVER writes to shared localStorage (falls back to tab-local storage)', () => {
    const sharedLocal = createMemoryStorage();
    const tabSession = createMemoryStorage();
    const dedup = new SubmitDeduplicator(sharedLocal, {
      actorScope: null,
      fallbackStorage: tabSession,
    });

    const lease = dedup.begin('__new__', '未认证状态下发送');
    assert.ok(lease !== null);
    assert.equal(Object.keys(sharedLocal.dump()).length, 0, 'Unverified op leaked to shared localStorage!');
    assert.equal(Object.keys(tabSession.dump()).length, 1);
  });

  it('5. beginCoordinated uses Web Locks atomically so concurrent claims converge on the same operationId', async () => {
    const sharedStorage = createMemoryStorage();
    const locks = createSerialLockManager();
    const scope = buildActorScope({ actor_id: 'alice-sre', role: 'SRE_APPROVER' });
    const tab1 = new SubmitDeduplicator(sharedStorage, { actorScope: scope, locks });
    const tab2 = new SubmitDeduplicator(sharedStorage, { actorScope: scope, locks });

    const [l1, l2] = await Promise.all([
      tab1.beginCoordinated('__new__', '并发首轮提交'),
      tab2.beginCoordinated('__new__', '并发首轮提交'),
    ]);
    assert.ok(l1 !== null && l2 !== null);
    assert.equal(l2.operationId, l1.operationId);
    assert.equal(l2.isRetry, true);

    // Compare-and-remove: finishing with a mismatched opId cannot delete the rebound entry
    tab2.rebindScope(l1.operationId, 'conv-real-1', '并发首轮提交', scope);
    assert.equal(Object.keys(sharedStorage.dump()).length, 1);
    tab2.end('op-unrelated-other', { retainForRetry: false });
    assert.equal(Object.keys(sharedStorage.dump()).length, 1);
    tab2.end(l1.operationId, { retainForRetry: false });
    assert.equal(Object.keys(sharedStorage.dump()).length, 0);
  });

  it('6. ExplicitCreateIdempotency retains key across retry and generates fresh key after success', () => {
    const tabSession = createMemoryStorage();
    const scope = buildActorScope({ actor_id: 'alice-sre', role: 'SRE_APPROVER' });
    const mgr = new ExplicitCreateIdempotency(tabSession);

    const c1 = mgr.begin(scope);
    assert.ok(c1 !== null && c1.isRetry === false);
    // Simulate lost receipt (503)
    mgr.end(c1.createKey, { retainForRetry: true });

    const mgr2 = new ExplicitCreateIdempotency(tabSession);
    const c2 = mgr2.begin(scope);
    assert.ok(c2 !== null);
    assert.equal(c2.createKey, c1.createKey);
    assert.equal(c2.isRetry, true);

    // Success clears pending key so the next explicit click starts a brand-new conversation
    mgr2.end(c2.createKey, { retainForRetry: false });
    const c3 = mgr2.begin(scope);
    assert.ok(c3 !== null);
    assert.notEqual(c3.createKey, c1.createKey);
    assert.equal(c3.isRetry, false);
  });
});

describe('Batch 3 — A-02 per-incident SSE cursor cache & incidentGeneration guard', () => {
  it('7. ScopedTraceCache isolates cursors across incidents (IA=900 -> IB=0 -> IA=900) and drops foreign traces', () => {
    const cache = new ScopedTraceCache();
    cache.merge('actor-A', 'conv-1', 'inc-A', [
      makeTrace(900, 'inc-A'),
      makeTrace(999, 'inc-FOREIGN'),
    ]);
    assert.equal(cache.getCursor('actor-A', 'conv-1', 'inc-A'), 900);
    assert.equal(cache.getCursor('actor-A', 'conv-1', 'inc-B'), 0);

    cache.merge('actor-A', 'conv-1', 'inc-B', [makeTrace(9, 'inc-B'), makeTrace(9, 'inc-B')]);
    assert.equal(cache.getCursor('actor-A', 'conv-1', 'inc-B'), 9);
    assert.deepEqual(
      cache.get('actor-A', 'conv-1', 'inc-B').traces.map((t) => t.id),
      [9]
    );
    // Switching back to IA preserves IA's monotonic cursor 900
    assert.equal(cache.getCursor('actor-A', 'conv-1', 'inc-A'), 900);
    // Different actor does NOT see actor-A's cached cursor
    assert.equal(cache.getCursor('actor-B', 'conv-1', 'inc-A'), 0);
  });

  it('8. bindIncident increments incidentGeneration and aborts prior incident controllers on IA -> IB -> IA', () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    ctrl.beginContextSwitch('conv-1', 'SRE_APPROVER');

    const snapA1 = ctrl.bindIncident('inc-A');
    const traceAbortA = ctrl.trackAbortController('traces');
    const syncAbortA = ctrl.trackAbortController('sync');
    assert.equal(ctrl.isIncidentStale(snapA1), false);

    // Same-conv switch IA -> IB
    const snapB = ctrl.bindIncident('inc-B');
    assert.equal(traceAbortA.signal.aborted, true);
    assert.equal(syncAbortA.signal.aborted, true);
    assert.equal(ctrl.isIncidentStale(snapA1), true);
    assert.equal(ctrl.isIncidentStale(snapB), false);
    assert.equal(snapB.incidentGeneration > snapA1.incidentGeneration, true);

    // Same-conv switch IB -> IA invalidates both snapA1 and snapB
    const snapA2 = ctrl.bindIncident('inc-A');
    assert.equal(ctrl.isIncidentStale(snapA1), true);
    assert.equal(ctrl.isIncidentStale(snapB), true);
    assert.equal(ctrl.isIncidentStale(snapA2), false);
  });

  it('9. storage event sync updates only the targeted v2 entry without touching sibling entries', () => {
    const storage = createMemoryStorage();
    const tab1 = new SubmitDeduplicator(storage, { actorScope: 'actor-1' });
    const tab2 = new SubmitDeduplicator(storage, { actorScope: 'actor-1' });
    const l1 = tab1.begin('conv-1', 'msg-1');
    const l2 = tab2.begin('conv-2', 'msg-2');
    assert.ok(l1 !== null && l2 !== null);

    const [key1] = Object.keys(storage.dump());
    tab1.syncFromStorageEvent({ key: key1, newValue: null });
    assert.equal(Object.keys(storage.dump()).length, 2);
    // Non-v2 legacy storage keys must be ignored safely
    tab1.syncFromStorageEvent({ key: 'unrelated_key', newValue: null });
    assert.equal(Object.keys(storage.dump()).length, 2);
  });
});
