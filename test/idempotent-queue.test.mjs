import test from 'node:test';
import assert from 'node:assert/strict';
import {
  IdempotentJobQueue,
  getCorrelationId,
  forwardWebhook,
} from '../src/idempotent-queue.mjs';

test('1. Duplicate webhook deliveries with same idempotency_key execute downstream exactly once', async () => {
  const queue = new IdempotentJobQueue(':memory:');
  try {
    const first = queue.enqueue('evt_order_1001', { amount: 250 }, { correlationId: 'corr-1' });
    const duplicate = queue.enqueue('evt_order_1001', { amount: 250 }, { correlationId: 'corr-2' });

    assert.equal(first.inserted, true);
    assert.equal(duplicate.inserted, false);
    assert.equal(duplicate.job.correlation_id, 'corr-1');

    let executions = 0;
    const r1 = await queue.processNext(async () => {
      executions++;
    });
    const r2 = await queue.processNext(async () => {
      executions++;
    });

    assert.equal(r1.processed, true);
    assert.equal(r1.status, 'completed');
    assert.equal(r2.processed, false);
    assert.equal(executions, 1);
  } finally {
    queue.close();
  }
});

test('2. Transient downstream failure schedules exponential backoff retry and succeeds on retry', async () => {
  const queue = new IdempotentJobQueue(':memory:', { baseBackoffMs: 10, maxAttempts: 3 });
  try {
    queue.enqueue('evt_retry_42', { step: 'charge' });

    let calls = 0;
    const attempt1 = await queue.processNext(async () => {
      calls++;
      throw new Error('503 upstream overloaded');
    });

    assert.equal(attempt1.status, 'retrying');
    assert.equal(attempt1.job.attempts, 1);
    assert.match(attempt1.job.last_error, /503 upstream overloaded/);

    // Before backoff window elapses, job is not claimed
    const tooEarly = await queue.processNext(async () => {
      calls++;
    }, { nowMs: attempt1.nextRunAt - 1 });
    assert.equal(tooEarly.processed, false);

    // Once backoff elapses, retry succeeds
    const attempt2 = await queue.processNext(async () => {
      calls++;
    }, { nowMs: attempt1.nextRunAt + 1 });
    assert.equal(attempt2.status, 'completed');
    assert.equal(attempt2.job.attempts, 2);
    assert.equal(calls, 2);
  } finally {
    queue.close();
  }
});

test('3. AsyncLocalStorage correlation ID propagates cleanly across async boundaries and HTTP fetch', async () => {
  const observedHeaders = [];
  const mockFetch = async (_url, init) => {
    observedHeaders.push(init.headers['x-correlation-id']);
    assert.ok(init.signal instanceof AbortSignal);
    return { ok: true, status: 200 };
  };

  const queue = new IdempotentJobQueue(':memory:');

  try {
    queue.enqueue('evt_corr_99', { user: 'naveen' }, { correlationId: 'trace-xyz-789' });

    let insideAsyncId = null;
    const result = await queue.processNext(async (payload, ctx) => {
      await new Promise((r) => setTimeout(r, 5));
      insideAsyncId = getCorrelationId();
      await forwardWebhook('https://example.invalid/hook', payload, {
        signal: ctx.signal,
        fetchImpl: mockFetch,
      });
    });

    assert.equal(result.status, 'completed');
    assert.equal(insideAsyncId, 'trace-xyz-789');
    assert.deepEqual(observedHeaders, ['trace-xyz-789']);
  } finally {
    queue.close();
  }
});

test('4. Timeout via AbortSignal.timeout marks attempt failed cleanly', async () => {
  const queue = new IdempotentJobQueue(':memory:', { baseBackoffMs: 10, maxAttempts: 1 });
  try {
    queue.enqueue('evt_slow_1', { slow: true });

    const result = await queue.processNext(
      async (_payload, { signal }) => {
        await new Promise((resolve, reject) => {
          const timer = setTimeout(resolve, 500);
          signal.addEventListener('abort', () => {
            clearTimeout(timer);
            reject(signal.reason);
          });
        });
      },
      { timeoutMs: 25 }
    );

    assert.equal(result.status, 'failed');
    assert.match(result.job.last_error, /TimeoutError/);
  } finally {
    queue.close();
  }
});
