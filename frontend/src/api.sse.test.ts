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

function sseFrame(id: number, ev: TraceEvent, eol = '\n'): string {
  return `id: ${id}${eol}event: trace${eol}data: ${JSON.stringify(ev)}${eol}${eol}`;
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
        return makeSseResponse([sseFrame(1, makeTrace(1)), sseFrame(2, makeTrace(2))]);
      }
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

    assert.equal(attempt, 2);
    assert.equal(seenLastIds[1], '2');
    assert.match(seenUrls[1], /after_id=2/);
    assert.deepEqual(received, [1, 2, 3, 4]);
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
        return new Response(JSON.stringify([makeTrace(1), makeTrace(2), makeTrace(3)]), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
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

    assert.equal(fetchCount, countAtUnsub);
  });

  it('5. does NOT advance cursor when JSON payload is truncated mid-frame before disconnect', async () => {
    const received: number[] = [];
    const seenLastIds: Array<string | null> = [];
    let completed = 0;
    let attempt = 0;

    const fakeFetch: typeof fetch = async (input, init) => {
      attempt += 1;
      const url = typeof input === 'string' ? input : input.toString();
      const headers = new Headers(init?.headers);
      seenLastIds.push(headers.get('Last-Event-ID'));
      const afterId = Number(new URL(url, 'http://localhost').searchParams.get('after_id') ?? '0');

      if (attempt === 1) {
        return makeSseResponse([
          sseFrame(1, makeTrace(1)),
          'id: 2\nevent: trace\ndata: {"id":2,"incident_id":"inc-sse',
        ]);
      }
      const replay = [makeTrace(1), makeTrace(2)].filter((t) => t.id > afterId);
      return makeSseResponse([
        ...replay.map((t) => sseFrame(t.id, t)),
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
      { fetchFn: fakeFetch, maxRetries: 2, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 120));
    unsub();

    assert.equal(seenLastIds[1], '1', 'Must resume from 1 (not truncated frame 2)');
    assert.deepEqual(received, [1, 2]);
    assert.equal(completed, 1);
  });

  it('6. does NOT advance cursor when only id line of next event arrives before disconnect', async () => {
    const received: number[] = [];
    const seenLastIds: Array<string | null> = [];
    let completed = 0;
    let attempt = 0;

    const fakeFetch: typeof fetch = async (input, init) => {
      attempt += 1;
      const url = typeof input === 'string' ? input : input.toString();
      const headers = new Headers(init?.headers);
      seenLastIds.push(headers.get('Last-Event-ID'));
      const afterId = Number(new URL(url, 'http://localhost').searchParams.get('after_id') ?? '0');

      if (attempt === 1) {
        return makeSseResponse([sseFrame(1, makeTrace(1)), 'id: 2\n']);
      }
      const replay = [makeTrace(1), makeTrace(2)].filter((t) => t.id > afterId);
      return makeSseResponse([
        ...replay.map((t) => sseFrame(t.id, t)),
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
      { fetchFn: fakeFetch, maxRetries: 2, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 120));
    unsub();

    assert.equal(seenLastIds[1], '1', 'Must resume from 1 when only id: 2 line was received');
    assert.deepEqual(received, [1, 2]);
    assert.equal(completed, 1);
  });

  it('7. REST fallback retries when /traces returns 503 even if incident is already RESOLVED', async () => {
    const received: number[] = [];
    let completed = 0;
    let traceAttempts = 0;

    const fakeFetch: typeof fetch = async (input) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/events')) {
        if (traceAttempts === 0 && received.length === 0) {
          return makeSseResponse([sseFrame(1, makeTrace(1))]);
        }
        throw new Error('sse down');
      }
      if (url.includes('/traces')) {
        traceAttempts += 1;
        if (traceAttempts === 1) {
          return new Response('Service Unavailable', { status: 503 });
        }
        const afterId = Number(new URL(url, 'http://localhost').searchParams.get('after_id') ?? '0');
        const batch = [makeTrace(1), makeTrace(2)].filter((t) => t.id > afterId);
        return new Response(JSON.stringify(batch), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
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
      () => {},
      { fetchFn: fakeFetch, maxRetries: 1, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 180));
    unsub();

    assert.deepEqual(received, [1, 2], 'Must not complete early on 503 and miss event 2');
    assert.equal(completed, 1);
  });

  it('8. REST fallback performs final incremental trace backfill after observing terminal status', async () => {
    const received: number[] = [];
    let completed = 0;
    let traceCalls = 0;
    let detailCalls = 0;

    const fakeFetch: typeof fetch = async (input) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/events')) {
        if (received.length === 0) {
          return makeSseResponse([sseFrame(1, makeTrace(1))]);
        }
        throw new Error('sse down');
      }
      if (url.includes('/traces')) {
        traceCalls += 1;
        const afterId = Number(new URL(url, 'http://localhost').searchParams.get('after_id') ?? '0');
        // Event 2 only appears AFTER first detail check (simulating race between trace query and terminal status)
        const store = detailCalls === 0 ? [makeTrace(1)] : [makeTrace(1), makeTrace(2)];
        return new Response(JSON.stringify(store.filter((t) => t.id > afterId)), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      detailCalls += 1;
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
      () => {},
      { fetchFn: fakeFetch, maxRetries: 1, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 150));
    unsub();

    assert.ok(traceCalls >= 2, 'Must run final incremental trace backfill after seeing terminal status');
    assert.deepEqual(received, [1, 2]);
    assert.equal(completed, 1);
  });

  it('9. REST fallback stops polling cleanly on NEEDS_HUMAN_REVIEW terminal status', async () => {
    const received: number[] = [];
    let completed = 0;
    let detailCalls = 0;

    const fakeFetch: typeof fetch = async (input) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/events')) {
        throw new Error('sse down');
      }
      if (url.includes('/traces')) {
        const afterId = Number(new URL(url, 'http://localhost').searchParams.get('after_id') ?? '0');
        return new Response(
          JSON.stringify([makeTrace(1), makeTrace(2)].filter((t) => t.id > afterId)),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      detailCalls += 1;
      return new Response(JSON.stringify({ id: 'inc-sse-001', status: 'NEEDS_HUMAN_REVIEW' }), {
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
      () => {},
      { fetchFn: fakeFetch, maxRetries: 0, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 120));
    const callsAtCheck = detailCalls;
    await new Promise((r) => setTimeout(r, 60));
    unsub();

    assert.deepEqual(received, [1, 2]);
    assert.equal(completed, 1);
    assert.equal(detailCalls, callsAtCheck, 'Polling must stop after NEEDS_HUMAN_REVIEW');
  });

  it('10. parses CRLF-delimited SSE frames including chunk-split CRLF boundaries', async () => {
    const received: number[] = [];
    let completed = 0;

    const fakeFetch: typeof fetch = async () =>
      makeSseResponse([
        `id: 1\r\nevent: trace\r\ndata: ${JSON.stringify(makeTrace(1))}\r\n\r`,
        `\nid: 2\r\nevent: trace\r\ndata: ${JSON.stringify(makeTrace(2))}\r\n\r\n`,
        'event: complete\r\ndata: {"status":"RESOLVED"}\r\n\r\n',
      ]);

    const unsub = subscribeIncidentEvents(
      'inc-sse-001',
      'tok-1',
      (ev) => received.push(ev.id),
      () => {
        completed += 1;
      },
      undefined,
      { fetchFn: fakeFetch, maxRetries: 1, baseRetryDelayMs: 5, pollIntervalMs: 10 }
    );

    await new Promise((r) => setTimeout(r, 80));
    unsub();

    assert.deepEqual(received, [1, 2]);
    assert.equal(completed, 1);
  });
});
