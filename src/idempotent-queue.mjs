import { DatabaseSync } from 'node:sqlite';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

export const traceContext = new AsyncLocalStorage();

/**
 * Returns the active request correlation ID from AsyncLocalStorage, if inside a trace scope.
 */
export function getCorrelationId() {
  return traceContext.getStore()?.correlationId ?? null;
}

/**
 * Zero-dependency durable, idempotent webhook/job queue backed by Node.js 24's built-in node:sqlite.
 */
export class IdempotentJobQueue {
  constructor(dbPath = ':memory:', { baseBackoffMs = 50, maxAttempts = 3 } = {}) {
    this.db = new DatabaseSync(dbPath);
    this.baseBackoffMs = baseBackoffMs;
    this.maxAttempts = maxAttempts;

    if (dbPath !== ':memory:') {
      this.db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;');
    }

    this.db.exec(`
      CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        idempotency_key TEXT NOT NULL UNIQUE,
        correlation_id TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        next_run_at INTEGER NOT NULL,
        last_error TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_jobs_ready ON jobs(status, next_run_at);
    `);

    this.stmtInsert = this.db.prepare(`
      INSERT INTO jobs (idempotency_key, correlation_id, payload_json, status, attempts, next_run_at, created_at, updated_at)
      VALUES (?, ?, ?, 'pending', 0, ?, ?, ?)
      ON CONFLICT(idempotency_key) DO NOTHING
    `);

    this.stmtSelectByKey = this.db.prepare(`
      SELECT id, idempotency_key, correlation_id, payload_json, status, attempts, next_run_at, last_error
      FROM jobs WHERE idempotency_key = ?
    `);

    this.stmtClaimNext = this.db.prepare(`
      UPDATE jobs
      SET status = 'processing', attempts = attempts + 1, updated_at = ?
      WHERE id = (
        SELECT id FROM jobs
        WHERE status = 'pending' AND next_run_at <= ?
        ORDER BY next_run_at ASC, id ASC
        LIMIT 1
      )
      RETURNING id, idempotency_key, correlation_id, payload_json, attempts
    `);

    this.stmtComplete = this.db.prepare(`
      UPDATE jobs SET status = 'completed', last_error = NULL, updated_at = ? WHERE id = ?
    `);

    this.stmtRetry = this.db.prepare(`
      UPDATE jobs SET status = 'pending', next_run_at = ?, last_error = ?, updated_at = ? WHERE id = ?
    `);

    this.stmtDeadLetter = this.db.prepare(`
      UPDATE jobs SET status = 'failed', last_error = ?, updated_at = ? WHERE id = ?
    `);
  }

  /**
   * Enqueues a job idempotently. Duplicate idempotencyKey deliveries are safely ignored.
   */
  enqueue(idempotencyKey, payload, { nowMs = Date.now(), correlationId } = {}) {
    const corrId = correlationId || getCorrelationId() || randomUUID();
    const res = this.stmtInsert.run(
      String(idempotencyKey),
      String(corrId),
      JSON.stringify(payload),
      nowMs,
      nowMs,
      nowMs
    );
    return {
      inserted: res.changes === 1,
      job: this.stmtSelectByKey.get(String(idempotencyKey)),
    };
  }

  /**
   * Claims and executes the next due job inside an AsyncLocalStorage correlation scope
   * with a bounded AbortSignal.timeout(timeoutMs).
   */
  async processNext(handler, { nowMs = Date.now(), timeoutMs = 2000 } = {}) {
    const claimed = this.stmtClaimNext.get(nowMs, nowMs);
    if (!claimed) return { processed: false, job: null };

    const payload = JSON.parse(claimed.payload_json);

    return traceContext.run({ correlationId: claimed.correlation_id }, async () => {
      const signal = AbortSignal.timeout(timeoutMs);
      try {
        await handler(payload, {
          idempotencyKey: claimed.idempotency_key,
          correlationId: claimed.correlation_id,
          attempt: claimed.attempts,
          signal,
        });
        this.stmtComplete.run(Date.now(), claimed.id);
        return {
          processed: true,
          status: 'completed',
          job: this.stmtSelectByKey.get(claimed.idempotency_key),
        };
      } catch (err) {
        const message = err?.name === 'TimeoutError'
          ? `TimeoutError after ${timeoutMs}ms`
          : String(err?.message || err);

        if (claimed.attempts >= this.maxAttempts) {
          this.stmtDeadLetter.run(message, Date.now(), claimed.id);
          return {
            processed: true,
            status: 'failed',
            job: this.stmtSelectByKey.get(claimed.idempotency_key),
          };
        }

        const backoffMs = this.baseBackoffMs * 2 ** (claimed.attempts - 1);
        const nextRunAt = Date.now() + backoffMs;
        this.stmtRetry.run(nextRunAt, message, Date.now(), claimed.id);
        return {
          processed: true,
          status: 'retrying',
          nextRunAt,
          job: this.stmtSelectByKey.get(claimed.idempotency_key),
        };
      }
    });
  }

  getByKey(idempotencyKey) {
    return this.stmtSelectByKey.get(String(idempotencyKey)) ?? null;
  }

  close() {
    this.db.close();
  }
}

/**
 * Convenience helper for forwarding a job payload via native Node 24 fetch + AbortSignal.
 */
export async function forwardWebhook(
  url,
  payload,
  { signal, correlationId, fetchImpl = fetch } = {}
) {
  const headers = {
    'content-type': 'application/json',
    'x-correlation-id': correlationId || getCorrelationId() || '',
  };
  const res = await fetchImpl(url, {
    method: 'POST',
    headers,
    body: JSON.stringify(payload),
    signal,
  });
  if (!res.ok) {
    throw new Error(`Downstream HTTP ${res.status}`);
  }
  return res;
}
