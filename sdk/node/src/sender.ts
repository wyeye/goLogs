/**
 * Batching, retrying sender (docs/sdk-design.md §1.3-§1.5, protocol §4).
 *
 * Node is single threaded, so there is no sender thread: callers only push to
 * two bounded queues (logs and spans) and an async loop builds batches by
 * count/bytes/interval, sends them one at a time over HTTP and applies the
 * protocol's status handling. Logging never blocks on the network and never
 * throws.
 */

import { type BatchKind, LOGS_PATH, type Resource, SPANS_PATH, buildBody } from './encode.js';
import { WARN } from './level.js';
import { RingQueue } from './queue.js';
import { Stats } from './stats.js';
import { type Poster, type Result, describeResult, emptyResult } from './transport.js';
import { newBatchId } from './ulid.js';

/** The slice of {@link import('./config.js').Config} the sender needs. */
export interface SenderConfig {
  readonly queueSize: number;
  readonly batchMaxRecords: number;
  readonly batchMaxBytes: number;
  readonly flushIntervalMs: number;
  readonly timeoutMs: number;
  readonly maxRetries: number;
  readonly maxRetryAgeMs: number;
}

/** Tunables and injectable dependencies (used by the test-suite). */
export interface Hooks {
  /** Monotonic clock in milliseconds. */
  now?: () => number;
  random?: () => number;
  backoffBaseMs?: number;
  maxBackoffMs?: number;
  /** How long the sender stops sending after a 401/403. */
  authPauseMs?: number;
  retryAfterDefaultMs?: number;
  /** Self-monitor period; `0` disables it. */
  monitorIntervalMs?: number;
  stderr?: { write(text: string): unknown };
}

interface Batch {
  kind: BatchKind;
  id: string;
  items: string[];
  size: number;
  created: number;
  attempts: number;
  nextAt: number;
  /** The last forced (flush/close) round this batch took part in. */
  forcedEpoch: number;
}

export class Sender {
  readonly logQueue: RingQueue;
  readonly spanQueue: RingQueue;

  private readonly now: () => number;
  private readonly random: () => number;
  private readonly backoffBaseMs: number;
  private readonly maxBackoffMs: number;
  private readonly authPauseMs: number;
  private readonly retryAfterDefaultMs: number;
  private readonly monitorIntervalMs: number;
  private readonly stderr: { write(text: string): unknown };

  private pending: Batch[] = [];
  private pendingBytes = 0;
  private avgRecBytes = 0;
  private pausedUntil = 0;
  private running = false;
  private kickScheduled = false;
  private timer: NodeJS.Timeout | undefined;
  private timerAt = 0;
  private flushDue = false;
  private preferSpan = false;

  private closing = false;
  private deadline: number | undefined;
  private closeTimer: NodeJS.Timeout | undefined;
  private closeResolvers: Array<(drained: boolean) => void> = [];
  private abandoned = false;
  private finished = false;

  private waiters: Array<(ok: boolean) => void> = [];
  private forceEpoch = 0;
  private servedEpoch = 0;
  private inflight: AbortController | undefined;

  private monitorTimer: NodeJS.Timeout | undefined;
  private lastDropped = 0;
  private lastMonitorDropped = 0;
  private lastMonitorError = '';

  constructor(
    private readonly cfg: SenderConfig,
    private readonly resource: Resource,
    private readonly stats: Stats,
    private readonly poster: Poster,
    hooks: Hooks = {},
  ) {
    this.logQueue = new RingQueue(cfg.queueSize);
    this.spanQueue = new RingQueue(cfg.queueSize);
    this.now = hooks.now ?? (() => performance.now());
    this.random = hooks.random ?? Math.random;
    this.backoffBaseMs = hooks.backoffBaseMs ?? 200;
    this.maxBackoffMs = hooks.maxBackoffMs ?? 30_000;
    this.authPauseMs = hooks.authPauseMs ?? 30_000;
    this.retryAfterDefaultMs = hooks.retryAfterDefaultMs ?? 1000;
    this.monitorIntervalMs = hooks.monitorIntervalMs ?? 60_000;
    this.stderr = hooks.stderr ?? process.stderr;
    if (this.monitorIntervalMs > 0) {
      this.monitorTimer = setInterval(() => this.diagnose(), this.monitorIntervalMs);
      this.monitorTimer.unref();
    }
  }

  // ------------------------------------------------------------- lifecycle

  isClosing(): boolean {
    return this.closing;
  }

  isFinished(): boolean {
    return this.finished;
  }

  /** `[queued, pendingBatches, pendingBytes]`. */
  state(): [number, number, number] {
    return [this.logQueue.length + this.spanQueue.length, this.pending.length, this.pendingBytes];
  }

  /**
   * Resolve `true` once everything queued at call time was handed to the
   * transport at least once (pending retries are not awaited), `false` on
   * timeout.
   */
  flush(timeoutMs = 2000): Promise<boolean> {
    if (this.finished) return Promise.resolve(true);
    if (!this.running && this.queuesEmpty()) return Promise.resolve(true);
    return new Promise<boolean>((resolve) => {
      const waiter = (ok: boolean): void => {
        clearTimeout(timer);
        resolve(ok);
      };
      // A timed-out waiter must not keep forcing sends/retries.
      const timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        resolve(false);
      }, Math.max(0, timeoutMs));
      this.waiters.push(waiter);
      this.forceEpoch++;
      this.schedule();
    });
  }

  /**
   * Stop accepting records, drain best effort and stop. Resolves `true` when
   * everything was handed over, `false` when records were abandoned at the
   * deadline. `timeoutMs <= 0` waits without a deadline.
   */
  close(timeoutMs = 1000): Promise<boolean> {
    if (this.finished) return Promise.resolve(!this.abandoned);
    return new Promise<boolean>((resolve) => {
      this.closeResolvers.push(resolve);
      if (this.closing) return;
      this.closing = true;
      if (timeoutMs > 0) {
        this.deadline = this.now() + timeoutMs;
        this.closeTimer = setTimeout(() => {
          this.abandon();
          this.finish();
        }, timeoutMs);
      }
      this.forceEpoch++;
      this.schedule();
    });
  }

  // ---------------------------------------------------------------- ingest

  /** Offer one encoded record without blocking; `false` when dropped. */
  offer(kind: BatchKind, level: number, data: string): boolean {
    if (this.closing || this.finished) {
      this.stats.inc('dropped_queue');
      return false;
    }
    const queue = kind === 'span' ? this.spanQueue : this.logQueue;
    const item = { level, data, size: Buffer.byteLength(data) };
    if (!queue.push(item, level >= WARN)) {
      this.stats.inc('dropped_queue');
      this.schedule();
      return false;
    }
    this.stats.inc('enqueued');
    this.schedule();
    return true;
  }

  /**
   * Pop the number of drops to attach to the next WARN+ record
   * (docs/sdk-design.md §1.3: `fields.dropped`).
   */
  takeDroppedMarker(): number {
    const snap = this.stats.snapshot();
    const dropped = snap.dropped_queue + snap.dropped_retry + snap.dropped_rejected;
    const pending = dropped - this.lastDropped;
    if (pending <= 0) return 0;
    this.lastDropped = dropped;
    return pending;
  }

  // ------------------------------------------------------------ scheduling

  private queuesEmpty(): boolean {
    return this.logQueue.length === 0 && this.spanQueue.length === 0;
  }

  private queueFull(queue: RingQueue): boolean {
    return queue.length >= this.cfg.batchMaxRecords || queue.bytes >= this.cfg.batchMaxBytes;
  }

  private draining(): boolean {
    return this.closing || this.waiters.length > 0;
  }

  private forceRoundOpen(): boolean {
    return this.forceEpoch > this.servedEpoch;
  }

  private hasReadyWork(now: number): boolean {
    if (this.closing && this.deadline !== undefined && now >= this.deadline) return true;
    if (this.pending.length > 0) {
      if (this.forceRoundOpen() && this.pending.some((b) => b.forcedEpoch < this.forceEpoch)) return true;
      if (this.pending[0]!.nextAt <= now) return true;
    }
    if (this.draining() || now >= this.pausedUntil) {
      if (!this.queuesEmpty()) {
        if (this.draining() || this.flushDue) return true;
        if (this.queueFull(this.logQueue) || this.queueFull(this.spanQueue)) return true;
      }
    }
    return false;
  }

  /** Decide what to do next: run now, wait for a timer, or finish. */
  private schedule(): void {
    if (this.finished || this.running) return; // the loop's `finally` reschedules
    this.checkWaiters();
    if (this.finished) return;
    const now = this.now();
    if (this.hasReadyWork(now)) {
      this.kick();
      return;
    }
    this.armTimer(now);
  }

  private kick(): void {
    if (this.running || this.kickScheduled || this.finished) return;
    this.kickScheduled = true;
    setImmediate(() => {
      this.kickScheduled = false;
      void this.runLoop();
    });
  }

  private armTimer(now: number): void {
    let delay = Infinity;
    if (!this.queuesEmpty()) {
      delay = Math.min(delay, this.cfg.flushIntervalMs);
      if (this.pausedUntil > now) delay = Math.min(delay, this.pausedUntil - now);
    }
    if (this.pending.length > 0) delay = Math.min(delay, Math.max(0, this.pending[0]!.nextAt - now));
    if (!Number.isFinite(delay)) return;
    delay = Math.max(1, Math.ceil(delay));
    const at = now + delay;
    if (this.timer !== undefined && this.timerAt <= at) return;
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timerAt = at;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.flushDue = !this.queuesEmpty();
      this.schedule();
    }, delay);
    this.timer.unref();
  }

  private async runLoop(): Promise<void> {
    if (this.running || this.finished) return;
    this.running = true;
    try {
      while (!this.finished) {
        const progressed = await this.step();
        this.checkWaiters();
        if (!progressed) break;
      }
    } catch (err) {
      this.stats.inc('internal_errors');
      this.stats.setLastError(`sender: ${(err as Error)?.name}: ${(err as Error)?.message}`);
    } finally {
      this.running = false;
      if (!this.finished) this.schedule();
    }
  }

  /** One scheduler pass; returns whether more work may be ready. */
  private async step(): Promise<boolean> {
    const now = this.now();
    if (this.closing && this.deadline !== undefined && now >= this.deadline) {
      this.abandon();
      this.finish();
      return false;
    }

    // 1. Retry batches whose backoff elapsed; a flush/close round forces
    // exactly one attempt per pending batch so it always terminates.
    if (this.pending.length > 0) {
      let index = -1;
      if (this.forceRoundOpen()) {
        index = this.pending.findIndex((b) => b.forcedEpoch < this.forceEpoch);
        if (index < 0) this.servedEpoch = this.forceEpoch;
      }
      if (index < 0 && this.pending[0]!.nextAt <= now) index = 0;
      if (index >= 0) {
        const batch = this.pending.splice(index, 1)[0]!;
        this.pendingBytes -= batch.size;
        batch.forcedEpoch = this.forceEpoch;
        await this.dispatch(batch);
        return true;
      }
    } else if (this.forceRoundOpen()) {
      this.servedEpoch = this.forceEpoch;
    }

    // 2. Fresh batches. A 401/403 pause suppresses new work unless we are
    // flushing/closing (so close always terminates).
    const draining = this.draining();
    if (draining || now >= this.pausedUntil) {
      const batch = this.takeBatch(draining || this.flushDue);
      if (batch) {
        await this.dispatch(batch);
        return true;
      }
    }
    this.flushDue = false;
    return false;
  }

  /** How many items of `queue` fit one batch: `[count, bytes]`. */
  private fit(queue: RingQueue): [number, number] {
    let count = 0;
    let bytes = 0;
    const max = Math.min(queue.length, this.cfg.batchMaxRecords);
    while (count < max) {
      const item = queue.peek(count)!;
      if (count > 0 && bytes + item.size > this.cfg.batchMaxBytes) break;
      bytes += item.size;
      count++;
    }
    return [count, bytes];
  }

  private takeBatch(force: boolean): Batch | undefined {
    const kinds: BatchKind[] = this.preferSpan ? ['span', 'log'] : ['log', 'span'];
    for (const kind of kinds) {
      const queue = kind === 'span' ? this.spanQueue : this.logQueue;
      const [count, bytes] = this.fit(queue);
      if (count === 0) continue;
      const full = count >= this.cfg.batchMaxRecords || count < queue.length || bytes >= this.cfg.batchMaxBytes;
      if (!full && !force) continue;
      const items: string[] = [];
      for (let i = 0; i < count; i++) items.push(queue.shift()!.data);
      this.preferSpan = kind !== 'span';
      return {
        kind,
        id: newBatchId(),
        items,
        size: bytes,
        created: this.now(),
        attempts: 0,
        nextAt: 0,
        forcedEpoch: 0,
      };
    }
    return undefined;
  }

  private checkWaiters(): void {
    if (this.finished) return;
    if (this.waiters.length > 0 && this.queuesEmpty()) {
      const waiters = this.waiters;
      this.waiters = [];
      for (const resolve of waiters) resolve(true);
    }
    if (this.closing && this.queuesEmpty() && this.pending.length === 0) this.finish();
  }

  private finish(): void {
    if (this.finished) return;
    this.finished = true;
    if (this.timer !== undefined) clearTimeout(this.timer);
    if (this.closeTimer !== undefined) clearTimeout(this.closeTimer);
    if (this.monitorTimer !== undefined) clearInterval(this.monitorTimer);
    this.timer = this.closeTimer = this.monitorTimer = undefined;
    const waiters = this.waiters;
    this.waiters = [];
    for (const resolve of waiters) resolve(!this.abandoned);
    const resolvers = this.closeResolvers;
    this.closeResolvers = [];
    for (const resolve of resolvers) resolve(!this.abandoned);
    try {
      this.poster.close?.();
    } catch {
      /* closing a transport must never throw */
    }
  }

  private abandon(): void {
    let dropped = this.logQueue.clear().length + this.spanQueue.clear().length;
    for (const batch of this.pending) dropped += batch.items.length;
    this.pending = [];
    this.pendingBytes = 0;
    if (dropped > 0) {
      this.abandoned = true;
      this.stats.inc('dropped_retry', dropped);
    }
    if (this.inflight) {
      // The batch on the wire is cut off; its records are lost unless it already landed.
      this.abandoned = true;
      this.inflight.abort();
    }
  }

  // -------------------------------------------------------------- dispatch

  private async dispatch(batch: Batch): Promise<void> {
    const body = buildBody(batch.kind, batch.id, this.resource, batch.items);
    const path = batch.kind === 'span' ? SPANS_PATH : LOGS_PATH;
    const abort = new AbortController();
    this.inflight = abort;
    let result: Result;
    try {
      result = await this.poster.post(path, body, batch.id, this.cfg.timeoutMs, abort.signal);
    } catch (err) {
      result = { ...emptyResult(), error: `post: ${(err as Error)?.name}: ${(err as Error)?.message}` };
    } finally {
      this.inflight = undefined;
    }
    this.handle(batch, result);
  }

  private handle(batch: Batch, result: Result): void {
    const count = batch.items.length;
    if (result.ok) {
      this.stats.inc('sent_batches');
      this.stats.inc('sent_records', count);
      if (result.rejected > 0) {
        this.stats.inc('dropped_rejected', result.rejected);
        this.stats.setLastError(`${result.rejected} record(s) rejected by the collector`);
      }
      return;
    }
    const status = result.status;
    const text = describeResult(result);
    if (status === 400) {
      this.stats.inc('dropped_rejected', count);
      this.stats.setLastError(`batch dropped: ${text}`);
    } else if (status === 401 || status === 403) {
      this.stats.inc('dropped_rejected', count);
      this.pausedUntil = this.now() + this.authPauseMs;
      this.stats.setLastError(`batch dropped and sender paused: ${text}`);
    } else if (status === 413) {
      this.splitTooLarge(batch);
    } else if (status === 408 || status === 429) {
      let delay = 0;
      if (status === 429) {
        delay = result.retryAfter > 0 ? result.retryAfter * 1000 : this.retryAfterDefaultMs;
        this.stats.setLastError(`rate limited (${text}), retrying in ${(delay / 1000).toFixed(2)}s`);
      } else {
        this.stats.setLastError(`request timeout (${text}), retrying`);
      }
      this.scheduleRetry(batch, delay, text);
    } else if (status === 0 || status >= 500 || result.error) {
      // Network errors and server faults are transient.
      this.stats.setLastError(`retrying: ${text}`);
      this.scheduleRetry(batch, 0, text);
    } else {
      // Other 4xx (404/405/415/422/...) are not retryable.
      this.stats.inc('dropped_rejected', count);
      this.stats.setLastError(`batch rejected by the collector: ${text}`);
    }
  }

  private splitTooLarge(batch: Batch): void {
    if (batch.items.length <= 1) {
      this.stats.inc('dropped_rejected', 1);
      this.stats.setLastError('record dropped: too large for the collector');
      return;
    }
    const mid = Math.floor(batch.items.length / 2);
    const now = this.now();
    for (const half of [batch.items.slice(0, mid), batch.items.slice(mid)]) {
      const part: Batch = {
        kind: batch.kind,
        id: newBatchId(),
        items: half,
        size: half.reduce((sum, item) => sum + Buffer.byteLength(item), 0),
        created: batch.created,
        attempts: batch.attempts,
        nextAt: now,
        forcedEpoch: batch.forcedEpoch,
      };
      this.stats.inc('retry_count');
      this.pushPending(part);
    }
  }

  private scheduleRetry(batch: Batch, delayMs: number, reason: string): void {
    const count = batch.items.length;
    const drop = (message: string): void => {
      this.stats.inc('dropped_retry', count);
      this.stats.setLastError(reason ? `${message}: ${reason}` : message);
    };
    if (this.closing) {
      // Shutting down: never reschedule, otherwise close could hang on a broken collector.
      this.stats.inc('dropped_retry', count);
      this.abandoned = true;
      return;
    }
    batch.attempts++;
    if (batch.attempts > this.cfg.maxRetries) {
      drop(`batch dropped after ${this.cfg.maxRetries} retries`);
      return;
    }
    const now = this.now();
    if (now - batch.created > this.cfg.maxRetryAgeMs) {
      drop(`batch dropped: older than ${Math.round(this.cfg.maxRetryAgeMs / 1000)}s`);
      return;
    }
    if (delayMs <= 0) delayMs = this.backoff(batch.attempts);
    else if (this.maxBackoffMs > 0) delayMs = Math.min(delayMs, this.maxBackoffMs); // hostile Retry-After
    if (now + delayMs > batch.created + this.cfg.maxRetryAgeMs) {
      drop('batch dropped: retry delay exceeds max retry age');
      return;
    }
    batch.nextAt = now + delayMs;
    this.stats.inc('retry_count');
    this.pushPending(batch);
  }

  /** `base * 2^(attempt-1)` with +-20% jitter, capped. */
  backoff(attempt: number): number {
    let delay = this.backoffBaseMs * 2 ** Math.max(0, attempt - 1);
    delay *= 0.8 + 0.4 * this.random();
    if (this.maxBackoffMs > 0) delay = Math.min(delay, this.maxBackoffMs);
    return Math.max(1, delay);
  }

  private pushPending(batch: Batch): void {
    let index = this.pending.length;
    while (index > 0 && this.pending[index - 1]!.nextAt > batch.nextAt) index--;
    this.pending.splice(index, 0, batch);
    this.pendingBytes += batch.size;
    if (batch.items.length > 0) {
      const perRecord = batch.size / batch.items.length;
      this.avgRecBytes = this.avgRecBytes === 0 ? perRecord : this.avgRecBytes * 0.8 + perRecord * 0.2;
    }
    // docs/sdk-design.md §1.4: queue + retry memory <= queue_size * avg record * 2.
    const budget = Math.max(Math.floor(2 * this.cfg.queueSize * Math.max(1, this.avgRecBytes)), this.cfg.batchMaxBytes);
    while (this.pendingBytes > budget && this.pending.length > 1) {
      const oldest = this.pending.shift()!;
      this.pendingBytes -= oldest.size;
      this.stats.inc('dropped_retry', oldest.items.length);
      this.stats.setLastError('retry batch dropped: memory budget exceeded');
    }
  }

  // ----------------------------------------------------------- diagnostics

  private diagnose(): void {
    const snap = this.stats.snapshot();
    const dropped = snap.dropped_queue + snap.dropped_retry + snap.dropped_rejected;
    if (dropped <= this.lastMonitorDropped && snap.last_error === this.lastMonitorError) return;
    this.lastMonitorDropped = dropped;
    this.lastMonitorError = snap.last_error;
    try {
      this.stderr.write(
        `golog: self-monitor service=${this.resource.service} enqueued=${snap.enqueued} ` +
          `dropped_queue=${snap.dropped_queue} dropped_retry=${snap.dropped_retry} ` +
          `dropped_rejected=${snap.dropped_rejected} sent_batches=${snap.sent_batches} ` +
          `sent_records=${snap.sent_records} retries=${snap.retry_count} ` +
          `internal_errors=${snap.internal_errors} last_error=${JSON.stringify(snap.last_error)}\n`,
      );
    } catch {
      /* stderr closed */
    }
  }
}
