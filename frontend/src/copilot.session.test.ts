import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  CopilotSessionController,
  isAbortError,
} from './copilot/sessionGuard.ts';

function deferred<T>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('Stage 1.0.1 Batch A: Async Session Isolation (P0)', () => {
  it('1. A loading while switching to B: A request aborted and late detail discarded', async () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    let committedConv: string | null = null;
    let committedUrl: string | null = null;
    let committedMessages: string[] = [];

    const reqA = ctrl.beginContextSwitch('conv-A', 'SRE_APPROVER');
    const loadA = deferred<{ id: string; messages: string[] }>();

    const taskA = loadA.promise.then((d) => {
      if (ctrl.isStale(reqA.snapshot)) return;
      committedConv = d.id;
      committedUrl = `?conversation=${d.id}`;
      committedMessages = d.messages;
    });

    // User switches to B while A is still in-flight
    const reqB = ctrl.beginContextSwitch('conv-B', 'SRE_APPROVER');
    assert.equal(reqA.signal.aborted, true, 'old request A AbortController must be aborted');
    assert.equal(reqB.signal.aborted, false);

    // B resolves first and commits
    committedConv = 'conv-B';
    committedUrl = '?conversation=conv-B';
    committedMessages = ['B-msg-1'];

    // A resolves late (non-abortable promise fallback)
    loadA.resolve({ id: 'conv-A', messages: ['A-stale-1'] });
    await taskA;

    assert.equal(committedConv, 'conv-B');
    assert.equal(committedUrl, '?conversation=conv-B');
    assert.deepEqual(committedMessages, ['B-msg-1']);
    assert.equal(ctrl.isStale(reqA.snapshot), true);
    assert.equal(ctrl.isStale(reqB.snapshot), false);
  });

  it('2. A sending while switching to B: late send response for A is discarded', async () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    const rendered: Record<string, unknown> = { activeConvId: 'conv-A', messages: ['init-A'] };

    const snapA = ctrl.beginContextSwitch('conv-A', 'SRE_APPROVER').snapshot;
    const sendA = deferred<string[]>();

    const sendTask = sendA.promise.then((msgs) => {
      if (ctrl.isStale(snapA)) return;
      rendered.activeConvId = snapA.activeConvId;
      rendered.messages = msgs;
    });

    // Switch to B before A send resolves
    const snapB = ctrl.beginContextSwitch('conv-B', 'SRE_APPROVER').snapshot;
    rendered.activeConvId = snapB.activeConvId;
    rendered.messages = ['init-B'];

    // A send resolves late
    sendA.resolve(['init-A', 'A-turn-reply']);
    await sendTask;

    assert.equal(rendered.activeConvId, 'conv-B');
    assert.deepEqual(rendered.messages, ['init-B']);
  });

  it('3. A SSE event & async /sync arriving after switching to B: aborted and discarded', async () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    const appliedTraces: string[] = [];
    const appliedDetails: string[] = [];

    const sseSnapA = ctrl.beginContextSwitch('conv-A', 'SRE_APPROVER').snapshot;
    const sseAbortA = ctrl.trackAbortController('sse');
    const syncAbortA = ctrl.trackAbortController('sync');
    const pendingSyncA = deferred<string>();

    const onTraceA = (traceConvId: string, traceId: string) => {
      if (ctrl.isStale(sseSnapA) || traceConvId !== sseSnapA.activeConvId) return;
      appliedTraces.push(traceId);
    };

    const syncTaskA = pendingSyncA.promise.then((convId) => {
      if (ctrl.isStale(sseSnapA)) return;
      appliedDetails.push(convId);
    });

    // Switch to B
    const sseSnapB = ctrl.beginContextSwitch('conv-B', 'SRE_APPROVER').snapshot;
    assert.equal(sseAbortA.signal.aborted, true, 'old SSE AbortController must be aborted');
    assert.equal(syncAbortA.signal.aborted, true, 'old sync AbortController must be aborted');

    // Late SSE event and late sync resolve for A
    onTraceA('conv-A', 'trace-A-99');
    pendingSyncA.resolve('conv-A');
    await syncTaskA;

    // Valid SSE event for B
    if (!ctrl.isStale(sseSnapB)) {
      appliedTraces.push('trace-B-1');
    }

    assert.deepEqual(appliedTraces, ['trace-B-1']);
    assert.deepEqual(appliedDetails, []);
  });

  it('4. Late Trace fetch for A resolving after switching to B is discarded', async () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    let panelTraces: number[] = [];

    const reqA = ctrl.beginContextSwitch('conv-A', 'SRE_APPROVER');
    const traceAbortA = ctrl.trackAbortController('traces');
    const traceFetchA = deferred<number[]>();
    const traceTaskA = traceFetchA.promise.then((rows) => {
      if (ctrl.isStale(reqA.snapshot)) return;
      panelTraces = rows;
    });

    ctrl.beginContextSwitch('conv-B', 'SRE_APPROVER');
    assert.equal(traceAbortA.signal.aborted, true);
    panelTraces = [201, 202];

    traceFetchA.resolve([101, 102]);
    await traceTaskA;

    assert.deepEqual(panelTraces, [201, 202]);
  });

  it('5. Rapid A -> B -> A switching: only final generation A#3 is allowed to commit', async () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    let committedVersion = '';

    const a1 = ctrl.beginContextSwitch('conv-A', 'SRE_APPROVER');
    const b2 = ctrl.beginContextSwitch('conv-B', 'SRE_APPROVER');
    const a3 = ctrl.beginContextSwitch('conv-A', 'SRE_APPROVER');

    assert.equal(a1.signal.aborted, true);
    assert.equal(b2.signal.aborted, true);
    assert.equal(a3.signal.aborted, false);
    assert.equal(a3.snapshot.requestGeneration > b2.snapshot.requestGeneration, true);
    assert.equal(b2.snapshot.requestGeneration > a1.snapshot.requestGeneration, true);

    // Resolve out-of-order: A#3 first, then stale A#1, then stale B#2
    if (!ctrl.isStale(a3.snapshot)) committedVersion = 'A#3';
    if (!ctrl.isStale(a1.snapshot)) committedVersion = 'A#1';
    if (!ctrl.isStale(b2.snapshot)) committedVersion = 'B#2';

    assert.equal(committedVersion, 'A#3');
    assert.equal(ctrl.isStale(a1.snapshot), true, 'even same convId A#1 must be rejected by generation guard');
    assert.equal(ctrl.isStale(b2.snapshot), true);
    assert.equal(ctrl.isStale(a3.snapshot), false);
  });

  it('6. Refresh recovery with matching role restores target conversation cleanly', () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    const req = ctrl.beginContextSwitch('conv-recovered', 'SRE_APPROVER');
    assert.equal(ctrl.isStale(req.snapshot), false);
    assert.deepEqual(ctrl.snapshot(), {
      activeConvId: 'conv-recovered',
      activeRole: 'SRE_APPROVER',
      requestGeneration: 1,
    });
    const abortErr = new DOMException('aborted', 'AbortError');
    assert.equal(isAbortError(abortErr), true);
    assert.equal(isAbortError(new Error('network down')), false);
  });

  it('7. Switching role invalidates old-role responses and clears active context', async () => {
    const ctrl = new CopilotSessionController('SRE_APPROVER');
    let visibleOwner = 'sre-lead-01';
    let visibleMessages = ['secret-approver-msg'];

    const approverReq = ctrl.beginContextSwitch('conv-approver-1', 'SRE_APPROVER');
    const lateApproverLoad = deferred<string[]>();
    const lateTask = lateApproverLoad.promise.then((msgs) => {
      if (ctrl.isStale(approverReq.snapshot)) return;
      visibleOwner = 'sre-lead-01';
      visibleMessages = msgs;
    });

    // Role switch clears context and aborts in-flight approver request
    const viewerReq = ctrl.beginContextSwitch(null, 'VIEWER');
    visibleOwner = '';
    visibleMessages = [];

    assert.equal(approverReq.signal.aborted, true);
    assert.equal(ctrl.isRoleStale('SRE_APPROVER'), true);
    assert.equal(ctrl.isRoleStale('VIEWER'), false);
    assert.equal(viewerReq.snapshot.activeConvId, null);

    lateApproverLoad.resolve(['stale-approver-msg']);
    await lateTask;

    assert.equal(visibleOwner, '');
    assert.deepEqual(visibleMessages, []);

    // Unmount disposal invalidates everything
    ctrl.dispose();
    assert.equal(ctrl.isStale(viewerReq.snapshot), true);
    assert.equal(viewerReq.signal.aborted, true);
  });
});
