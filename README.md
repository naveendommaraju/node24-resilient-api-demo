# Zero-Dependency Resilient Webhook & Retry Queue (Node.js 24)

A production-pattern reference implementation and benchmark suite demonstrating durable, idempotent webhook ingestion and bounded retry processing using **zero external `npm` dependencies** — built exclusively on **Node.js 24** built-in primitives:

- **`node:sqlite` (`DatabaseSync` + WAL mode):** Crash-safe atomic deduplication via `UNIQUE(idempotency_key)` + `INSERT ... ON CONFLICT DO NOTHING` and single-statement job leasing via `UPDATE ... RETURNING`.
- **`node:async_hooks` (`AsyncLocalStorage`):** End-to-end `x-correlation-id` propagation across async retry boundaries without passing context arguments manually.
- **Native `fetch` + `AbortSignal.timeout()`:** Bounded downstream HTTP delivery with exponential backoff and dead-letter state transitions.
- **`node:test` + `node:assert/strict`:** Hermetic built-in test runner.

## Requirements

- Node.js `>= 24.0.0` (`node -v`)

## Quickstart

```bash
# Run all 4 hermetic unit tests (deduplication, backoff retry, correlation propagation, timeout)
npm test

# Run the local SQLite WAL throughput & latency benchmark
npm run bench
```

## Measured Benchmarks (Node.js `v24.12.0`, Apple Silicon `darwin-arm64`, SQLite WAL)

| Operation | Sample Size | Throughput | p50 Latency | p99 Latency |
| :--- | :---: | :---: | :---: | :---: |
| Unique idempotent inserts (`ON CONFLICT DO NOTHING`) | 2,000 | **32,269 ops/sec** | `0.0228 ms` | `0.0858 ms` |
| Duplicate webhook deduplication rejections | 2,000 | **92,878 ops/sec** | `0.0094 ms` | `0.0211 ms` |
| Atomic lease claim (`UPDATE ... RETURNING`) + complete | 500 | **23,210 ops/sec** | — | — |

## When to Use SQLite WAL vs. Postgres / Redis

- **Great fit:** Single-node APIs, webhook relays, internal tools, and modest-throughput edge/VM services that need crash-safe idempotency without operating Redis or compiling native C++ bindings.
- **When to graduate:** Multi-region horizontal workers sharing one queue, sustained high write concurrency across multiple hosts, or workflows needing distributed pub/sub fan-out — migrate to PostgreSQL (`FOR UPDATE SKIP LOCKED`) or Redis/BullMQ.

## License

MIT
