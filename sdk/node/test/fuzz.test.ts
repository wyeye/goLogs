import { describe, expect, it } from 'vitest';

import { GologClient } from '../src/client.js';
import { resolveConfig } from '../src/config.js';
import type { Poster, Result } from '../src/transport.js';
import { sleep } from './helpers.js';

/** Small deterministic PRNG so failures are reproducible. */
function rng(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 2 ** 32;
  };
}

const STATUSES = [202, 202, 202, 500, 503, 429, 408, 413, 400, 404, 401];

describe('sender invariants under random faults', () => {
  for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
    it(`seed ${seed}: every record is accounted for and close always terminates`, async () => {
      const rand = rng(seed);
      let delivered = 0;
      const seenIds = new Set<string>();
      const poster: Poster = {
        async post(_path, body, batchId, _timeout, signal): Promise<Result> {
          const doc = JSON.parse(body);
          const n = (doc.logs ?? doc.spans).length as number;
          await sleep(Math.floor(rand() * 4));
          if (signal?.aborted) return { status: 0, ok: false, retryAfter: 0, reason: '', rejected: 0, error: 'aborted' };
          const roll = rand();
          if (roll < 0.05) return { status: 0, ok: false, retryAfter: 0, reason: '', rejected: 0, error: 'ECONNRESET' };
          const status = STATUSES[Math.floor(rand() * STATUSES.length)]!;
          const ok = status === 202;
          if (ok) {
            delivered += n;
            seenIds.add(batchId);
          }
          return { status, ok, retryAfter: status === 429 ? 0.002 : 0, reason: '', rejected: 0 };
        },
      };
      const config = resolveConfig(
        { endpoint: 'http://x', apiKey: 'k', service: 's', batchMaxRecords: 7, flushIntervalMs: 5, queueSize: 40, maxRetries: 3, maxRetryAgeMs: 200 },
        {},
      );
      const client = new GologClient(config, { monitorIntervalMs: 0, backoffBaseMs: 1, maxBackoffMs: 5, authPauseMs: 15, retryAfterDefaultMs: 2 }, poster);

      let accepted = 0;
      for (let round = 0; round < 30; round++) {
        const burst = 1 + Math.floor(rand() * 25);
        for (let i = 0; i < burst; i++) {
          if (rand() < 0.2) client.withSpan('s', () => undefined);
          if (client.emitLog({ ts_us: Date.now() * 1000, level: rand() < 0.3 ? 'WARN' : 'INFO', msg: `r${round}-${i}` })) accepted++;
        }
        if (rand() < 0.3) await client.flush(50);
        else await sleep(Math.floor(rand() * 8));
      }
      const closed = Promise.race([client.close(300).then(() => 'closed'), sleep(2000).then(() => 'HUNG')]);
      expect(await closed).toBe('closed');

      const s = client.stats();
      // Nothing can be left behind once closed.
      expect(s.queued).toBe(0);
      expect(s.pending_batches).toBe(0);
      // Spans are counted in enqueued/sent as well as logs.
      expect(s.sent_records).toBe(delivered);
      // Exact conservation: every enqueued record was sent or counted as dropped, once
      // (split batches never lose or double count a record).
      expect(s.sent_records + s.dropped_retry + s.dropped_rejected).toBe(s.enqueued);
    });
  }
});
