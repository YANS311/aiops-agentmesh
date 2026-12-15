import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { subscribeIncidentEvents } from './api.ts';
import type { TraceEvent } from './types.ts';

function makeTrace(id: number, eventType = 'TOOL_RESULT'): TraceEvent {
  return {
    id,
    incident_id: 'inc-sse-001',
    agent_role: 'DB_DIAGNOSTICS',
    event_type: eventType,
    risk_tier: 'READ_ONLY',
    summary: `event-${id}`,
    payload: {},
    created_at: new Date().toISOString(),
  };
}

function makeSseResponse(chunks: string[]): Response {
  const encoder = new TextEncoder();
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(encoder.encode(chunk));
      }
      controller.close();
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { 'Content-Type': 'text/event-stream' },
  });
}

function sseFrame(id: number, ev: TraceEvent): string {
  return `id: ${id}\nevent: trace\ndata: ${JSON.stringify(ev)}\n\n`;
}

describe('NET-02: subscribeIncidentEvents disconnect recovery & event integrity', () => {
  it('1. finishes cleanly on normal complete event without reconnecting', async () => {
    const received: number[] = [];
    let completed = 0;
    let errors = 0;
    let fetchCount = 0;

    const fakeFetch: typeof fetch = async () => {
      fetchCount += 1;
      return makeSseResponse([
        sseFrame(1, makeTrace(1)),
        sseFrame(2, makeTrace(2)),
        'event: complete\ndata: {"status":"PENDING_APPROVAL"}\n\n',
      ]);
    };

    const unsub = subscribeIncidentEvents(
      'inc-sse-001',
      'tok-1',
      (ev) => received.push(ev.id),
      () => {
        completed += 1;
      },
      () => {
        errors += 1;
      },
      { fetchFn: fakeFetch, maxRetries: 2, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 80));
    unsub();

    assert.deepEqual(received, [1, 2]);
    assert.equal(completed, 1);
    assert.equal(errors, 0);
    assert.equal(fetchCount, 1);
  });

  it('2. detects premature gateway close (done=true without complete), reconnects with Last-Event-ID & after_id, deduplicates replays', async () => {
    const received: number[] = [];
    const seenUrls: string[] = [];
    const seenLastIds: Array<string | null> = [];
    let completed = 0;
    let attempt = 0;

    const fakeFetch: typeof fetch = async (input, init) => {
      attempt += 1;
      const url = typeof input === 'string' ? input : input.toString();
      seenUrls.push(url);
      const headers = new Headers(init?.headers);
      seenLastIds.push(headers.get('Last-Event-ID'));

      if (attempt === 1) {
        // Gateway gracefully closes TCP stream after event 2 WITHOUT sending complete!
        return makeSseResponse([sseFrame(1, makeTrace(1)), sseFrame(2, makeTrace(2))]);
      }
      // Reconnect replays duplicate event 2 plus new events 3 & 4 and complete
      return makeSseResponse([
        sseFrame(2, makeTrace(2)),
        sseFrame(3, makeTrace(3)),
        sseFrame(4, makeTrace(4)),
        'event: complete\ndata: {"status":"RESOLVED"}\n\n',
      ]);
    };

    const unsub = subscribeIncidentEvents(
      'inc-sse-001',
      'tok-1',
      (ev) => received.push(ev.id),
      () => {
        completed += 1;
      },
      undefined,
      { fetchFn: fakeFetch, maxRetries: 3, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 120));
    unsub();

    assert.equal(attempt, 2, 'Should reconnect after premature gateway close');
    assert.equal(seenLastIds[1], '2', 'Reconnect must send Last-Event-ID: 2');
    assert.match(seenUrls[1], /after_id=2/, 'Reconnect URL must include after_id=2');
    assert.deepEqual(received, [1, 2, 3, 4], 'Events must be complete, ordered, and deduplicated');
    assert.equal(completed, 1);
  });

  it('3. falls back to REST polling backfill when SSE keeps failing on network error, recovering missed traces without duplicates', async () => {
    const received: number[] = [];
    let completed = 0;
    let errorCalled = 0;
    let sseCalls = 0;
    let tracePollCalls = 0;

    const fakeFetch: typeof fetch = async (input) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/events')) {
        sseCalls += 1;
        if (sseCalls === 1) {
          return makeSseResponse([sseFrame(1, makeTrace(1))]);
        }
        throw new Error('network reset');
      }
      if (url.includes('/traces')) {
        tracePollCalls += 1;
        assert.match(url, /after_id=1/, 'REST trace backfill must pass after_id=1');
        return new Response(JSON.stringify([makeTrace(1), makeTrace(2), makeTrace(3)]), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      // Incident detail endpoint returns terminal RESOLVED so polling stops cleanly
      return new Response(JSON.stringify({ id: 'inc-sse-001', status: 'RESOLVED' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    };

    const unsub = subscribeIncidentEvents(
      'inc-sse-001',
      'tok-1',
      (ev) => received.push(ev.id),
      () => {
        completed += 1;
      },
      () => {
        errorCalled += 1;
      },
      { fetchFn: fakeFetch, maxRetries: 1, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 150));
    unsub();

    assert.ok(sseCalls >= 2);
    assert.ok(tracePollCalls >= 1);
    assert.equal(errorCalled, 1);
    assert.deepEqual(received, [1, 2, 3]);
    assert.equal(completed, 1);
  });

  it('4. stops retries and releases resources immediately when user unsubscribes', async () => {
    let fetchCount = 0;
    const fakeFetch: typeof fetch = async () => {
      fetchCount += 1;
      throw new Error('gateway down');
    };

    const unsub = subscribeIncidentEvents(
      'inc-sse-001',
      'tok-1',
      () => {},
      () => {},
      () => {},
      { fetchFn: fakeFetch, maxRetries: 5, baseRetryDelayMs: 40, pollIntervalMs: 40 }
    );

    await new Promise((r) => setTimeout(r, 15));
    unsub();
    const countAtUnsub = fetchCount;
    await new Promise((r) => setTimeout(r, 120));

    assert.equal(fetchCount, countAtUnsub, 'Must not perform additional retries after unsubscribe');
  });
});
