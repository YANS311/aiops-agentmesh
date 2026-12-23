import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SubmitDeduplicator } from './copilot/idempotency.ts';

describe('Stage 1.0.1 Batch B: Frontend synchronous dedup & operation_id retry (P0)', () => {
  it('1. blocks same-frame double click synchronously (only 1 submission admitted)', () => {
    const dedup = new SubmitDeduplicator();
    const first = dedup.begin('conv-1', '帮我排查 order-ledger 锁等待');
    const second = dedup.begin('conv-1', '帮我排查 order-ledger 锁等待');

    assert.ok(first !== null);
    assert.equal(second, null, 'same-frame second call must be synchronously blocked');
    assert.equal(dedup.isLocked(), true);
  });

  it('2. retains EXACT same operation_id for retry after network timeout or 409 IN_PROGRESS', () => {
    const dedup = new SubmitDeduplicator();
    const attempt1 = dedup.begin('conv-1', '帮我排查 order-ledger 锁等待');
    assert.ok(attempt1 !== null);
    // Simulate network drop -> keepPending=true
    dedup.end(attempt1.operationId, { retainForRetry: true });
    assert.equal(dedup.isLocked(), false);

    const attempt2 = dedup.begin('conv-1', '帮我排查 order-ledger 锁等待');
    assert.ok(attempt2 !== null);
    assert.equal(attempt2.operationId, attempt1.operationId, 'retry must reuse original operation_id');
    assert.equal(attempt2.isRetry, true);

    // Succeed -> clear pending operation_id
    dedup.end(attempt2.operationId, { retainForRetry: false });
    assert.equal(dedup.getPendingOperationId('conv-1', '帮我排查 order-ledger 锁等待'), null);
  });

  it('3. generates a fresh operation_id for a distinct new logical submission', () => {
    const dedup = new SubmitDeduplicator();
    const op1 = dedup.begin('conv-1', '问题一');
    assert.ok(op1 !== null);
    dedup.end(op1.operationId, { retainForRetry: false });

    const op2 = dedup.begin('conv-1', '问题一');
    assert.ok(op2 !== null);
    assert.notEqual(op2.operationId, op1.operationId, 'new logical turn must get a new operation_id');
    assert.equal(op2.isRetry, false);
    dedup.end(op2.operationId, { retainForRetry: false });
  });
});
