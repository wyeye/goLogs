/** SDK counters exposed by `stats()` (docs/sdk-design.md §1.8). */

export interface Counters {
  enqueued: number;
  dropped_queue: number;
  dropped_retry: number;
  dropped_rejected: number;
  sent_batches: number;
  sent_records: number;
  retry_count: number;
  internal_errors: number;
}

export type CounterName = keyof Counters;

/** Counter set (single-threaded, so plain numbers suffice). */
export class Stats {
  private values: Counters = {
    enqueued: 0,
    dropped_queue: 0,
    dropped_retry: 0,
    dropped_rejected: 0,
    sent_batches: 0,
    sent_records: 0,
    retry_count: 0,
    internal_errors: 0,
  };
  private lastError = '';

  inc(name: CounterName, amount = 1): void {
    if (amount > 0) this.values[name] += amount;
  }

  setLastError(message: string): void {
    this.lastError = message || '';
  }

  snapshot(): Counters & { last_error: string } {
    return { ...this.values, last_error: this.lastError };
  }
}

/** The shape returned by `client.stats()`. */
export interface StatsSnapshot extends Counters {
  last_error: string;
  queued: number;
  pending_batches: number;
  pending_bytes: number;
  enabled: boolean;
  closed: boolean;
  service: string;
  instance: string;
  sdk: string;
}
