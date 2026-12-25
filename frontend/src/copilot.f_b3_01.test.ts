import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  CopilotApiError,
  createCopilotConversation,
  isRetryableCopilotError,
  sendCopilotMessage,
} from './api/copilot.ts';

interface GatewayErrorShape {
  label: string;
  status: number;
  contentType: string | null;
  body: string;
}

const GATEWAY_SHAPES: GatewayErrorShape[] = [
  {
    label: 'HTML 502 Bad Gateway',
    status: 502,
    contentType: 'text/html; charset=utf-8',
    body: '<html><head><title>502 Bad Gateway</title></head><body><h1>502 Bad Gateway</h1></body></html>',
  },
  {
    label: 'HTML 503 Service Temporarily Unavailable',
    status: 503,
    contentType: 'text/html; charset=utf-8',
    body: '<html><head><title>503 Service Temporarily Unavailable</title></head><body>nginx</body></html>',
  },
  {
    label: 'HTML 504 Gateway Time-out',
    status: 504,
    contentType: 'text/html; charset=utf-8',
    body: '<html><head><title>504 Gateway Time-out</title></head><body>nginx</body></html>',
  },
  {
    label: 'Plain-text 503',
    status: 503,
    contentType: 'text/plain; charset=utf-8',
    body: 'Service Temporarily Unavailable',
  },
  {
    label: 'JSON 503 without HTTP status in detail',
    status: 503,
    contentType: 'application/json; charset=utf-8',
    body: JSON.stringify({ detail: 'Upstream backend restarting' }),
  },
  {
    label: 'Empty body 503',
    status: 503,
    contentType: null,
    body: '',
  },
];

async function withMockedFetch<T>(respFactory: () => Response, fn: () => Promise<T>): Promise<T> {
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => respFactory();
  try {
    return await fn();
  } finally {
    globalThis.fetch = origFetch;
  }
}

function makeGatewayResponse(shape: GatewayErrorShape): Response {
  const headers: Record<string, string> = {};
  if (shape.contentType) {
    headers['Content-Type'] = shape.contentType;
  }
  return new Response(shape.body, { status: shape.status, headers });
}

describe('Batch 3.1 — F-B3-01 gateway error single-read & structured CopilotApiError', () => {
  for (const shape of GATEWAY_SHAPES) {
    it(`sendCopilotMessage preserves HTTP ${shape.status} and classifies retryable (${shape.label})`, async () => {
      await withMockedFetch(
        () => makeGatewayResponse(shape),
        async () => {
          await assert.rejects(
            () => sendCopilotMessage('conv-1', '排查 order-ledger 锁等待', 'demo-bearer', undefined, 'op-test-1'),
            (err: unknown) => {
              assert.ok(err instanceof CopilotApiError, `Expected CopilotApiError, got ${String(err)}`);
              assert.equal(err.status, shape.status);
              assert.equal(
                /body stream already read|Body is unusable/i.test(err.message),
                false,
                `Response body was consumed twice: ${err.message}`
              );
              assert.equal(err.message.includes(`HTTP ${shape.status}`), true);
              assert.equal(isRetryableCopilotError(err, { includeOperationInFlight: true }), true);
              assert.equal(isRetryableCopilotError(err), true);
              return true;
            }
          );
        }
      );
    });

    it(`createCopilotConversation preserves HTTP ${shape.status} and classifies retryable (${shape.label})`, async () => {
      await withMockedFetch(
        () => makeGatewayResponse(shape),
        async () => {
          await assert.rejects(
            () => createCopilotConversation('demo-bearer', undefined, undefined, 'op-create-1'),
            (err: unknown) => {
              assert.ok(err instanceof CopilotApiError, `Expected CopilotApiError, got ${String(err)}`);
              assert.equal(err.status, shape.status);
              assert.equal(
                /body stream already read|Body is unusable/i.test(err.message),
                false,
                `Response body was consumed twice: ${err.message}`
              );
              assert.equal(err.message.includes(`HTTP ${shape.status}`), true);
              assert.equal(isRetryableCopilotError(err), true);
              return true;
            }
          );
        }
      );
    });
  }

  it('classifies non-retryable auth/validation/conflict errors strictly as false and preserves 409 codes', async () => {
    const nonRetryable: Array<{ status: number; body: string; expectedCode?: string }> = [
      { status: 400, body: JSON.stringify({ detail: { code: 'BAD_REQUEST', message: 'invalid' } }), expectedCode: 'BAD_REQUEST' },
      { status: 401, body: JSON.stringify({ detail: 'unauthorized' }) },
      {
        status: 403,
        body: JSON.stringify({ detail: { code: 'COPILOT_OWNERSHIP_INTEGRITY_VIOLATION', message: 'forbidden' } }),
        expectedCode: 'COPILOT_OWNERSHIP_INTEGRITY_VIOLATION',
      },
      { status: 404, body: JSON.stringify({ detail: 'not found' }) },
      { status: 422, body: JSON.stringify({ detail: 'unprocessable' }) },
      {
        status: 409,
        body: JSON.stringify({ detail: { code: 'STALE_CONVERSATION_STATE', message: 'stale' } }),
        expectedCode: 'STALE_CONVERSATION_STATE',
      },
      {
        status: 409,
        body: JSON.stringify({ detail: { code: 'OPERATION_FAILED', message: 'failed' } }),
        expectedCode: 'OPERATION_FAILED',
      },
      {
        status: 409,
        body: JSON.stringify({ detail: { code: 'CONVERSATION_TURN_IN_PROGRESS', message: 'busy' } }),
        expectedCode: 'CONVERSATION_TURN_IN_PROGRESS',
      },
      { status: 500, body: JSON.stringify({ detail: 'internal error' }) },
    ];

    for (const tc of nonRetryable) {
      await withMockedFetch(
        () => new Response(tc.body, { status: tc.status, headers: { 'Content-Type': 'application/json' } }),
        async () => {
          await assert.rejects(
            () => sendCopilotMessage('conv-1', 'test', 'demo-bearer', undefined, 'op-neg'),
            (err: unknown) => {
              assert.ok(err instanceof CopilotApiError);
              assert.equal(err.status, tc.status);
              if (tc.expectedCode) assert.equal(err.code, tc.expectedCode);
              assert.equal(isRetryableCopilotError(err, { includeOperationInFlight: true }), false);
              assert.equal(isRetryableCopilotError(err), false);
              return true;
            }
          );
        }
      );
    }

    // OPERATION_IN_PROGRESS & OPERATION_UNCERTAIN retain key ONLY for sendMessage (includeOperationInFlight: true)
    for (const code of ['OPERATION_IN_PROGRESS', 'OPERATION_UNCERTAIN']) {
      await withMockedFetch(
        () =>
          new Response(JSON.stringify({ detail: { code, message: 'in flight' } }), {
            status: 409,
            headers: { 'Content-Type': 'application/json' },
          }),
        async () => {
          await assert.rejects(
            () => sendCopilotMessage('conv-1', 'test', 'demo-bearer', undefined, 'op-409'),
            (err: unknown) => {
              assert.ok(err instanceof CopilotApiError);
              assert.equal(err.status, 409);
              assert.equal(err.code, code);
              assert.equal(isRetryableCopilotError(err, { includeOperationInFlight: true }), true);
              assert.equal(isRetryableCopilotError(err), false);
              return true;
            }
          );
        }
      );
    }

    // AbortError & network errors remain retryable
    assert.equal(isRetryableCopilotError(new DOMException('aborted', 'AbortError')), true);
    assert.equal(isRetryableCopilotError(new TypeError('Failed to fetch')), true);
    assert.equal(isRetryableCopilotError(new Error('NetworkError when attempting to fetch resource')), true);
    assert.equal(isRetryableCopilotError(new Error('Unexpected parse error')), false);
  });

  it('preserves 200/201 JSON success response contracts unchanged', async () => {
    const conv = {
      id: 'conv-ok-1',
      owner_actor_id: 'sre-lead-01',
      owner_role: 'SRE_APPROVER',
      title: 'ok',
      status: 'ACTIVE',
      created_at: '2026-12-25T08:00:00Z',
      updated_at: '2026-12-25T08:00:00Z',
    };
    const res = await withMockedFetch(
      () => new Response(JSON.stringify(conv), { status: 201, headers: { 'Content-Type': 'application/json' } }),
      () => createCopilotConversation('demo-bearer', 'ok', undefined, 'op-ok-1')
    );
    assert.equal(res.id, 'conv-ok-1');
  });
});
