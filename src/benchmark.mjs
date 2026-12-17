import { mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { IdempotentJobQueue } from './idempotent-queue.mjs';

const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'node24-queue-bench-'));
const dbFile = path.join(tmpDir, 'queue.sqlite');
const queue = new IdempotentJobQueue(dbFile);

const TOTAL_INSERTS = 2000;
const TOTAL_DUPES = 2000;

function percentile(sorted, p) {
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[idx];
}

try {
  // 1. Measure unique WAL inserts
  const insertLatencies = [];
  const t0 = performance.now();
  for (let i = 0; i < TOTAL_INSERTS; i++) {
    const s = performance.now();
    queue.enqueue(`evt_${i}`, { seq: i, amount: 250 });
    insertLatencies.push(performance.now() - s);
  }
  const insertTotalMs = performance.now() - t0;

  // 2. Measure duplicate idempotency rejections
  const dupeLatencies = [];
  const t1 = performance.now();
  for (let i = 0; i < TOTAL_DUPES; i++) {
    const s = performance.now();
    queue.enqueue(`evt_${i}`, { seq: i, amount: 250 });
    dupeLatencies.push(performance.now() - s);
  }
  const dupeTotalMs = performance.now() - t1;

  // 3. Measure claim + complete throughput (500 jobs)
  const PROCESS_COUNT = 500;
  const t2 = performance.now();
  for (let i = 0; i < PROCESS_COUNT; i++) {
    await queue.processNext(async () => {});
  }
  const processTotalMs = performance.now() - t2;

  insertLatencies.sort((a, b) => a - b);
  dupeLatencies.sort((a, b) => a - b);

  const summary = {
    nodeVersion: process.version,
    platform: `${process.platform}-${process.arch}`,
    walMode: true,
    uniqueInserts: {
      count: TOTAL_INSERTS,
      totalMs: Number(insertTotalMs.toFixed(2)),
      opsPerSec: Math.round((TOTAL_INSERTS / insertTotalMs) * 1000),
      p50Ms: Number(percentile(insertLatencies, 50).toFixed(4)),
      p99Ms: Number(percentile(insertLatencies, 99).toFixed(4)),
    },
    duplicateDeduplication: {
      count: TOTAL_DUPES,
      totalMs: Number(dupeTotalMs.toFixed(2)),
      opsPerSec: Math.round((TOTAL_DUPES / dupeTotalMs) * 1000),
      p50Ms: Number(percentile(dupeLatencies, 50).toFixed(4)),
      p99Ms: Number(percentile(dupeLatencies, 99).toFixed(4)),
    },
    claimAndComplete: {
      count: PROCESS_COUNT,
      totalMs: Number(processTotalMs.toFixed(2)),
      opsPerSec: Math.round((PROCESS_COUNT / processTotalMs) * 1000),
    },
  };

  console.log(JSON.stringify(summary, null, 2));
} finally {
  queue.close();
  rmSync(tmpDir, { recursive: true, force: true });
}
