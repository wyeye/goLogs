/** Bounded non-blocking FIFO queue with a reserve for WARN+ records. */

/** Percentage of `limit` reserved for WARN and above (docs/sdk-design.md §1.3). */
export const RESERVE_PERCENT = 10;

export interface QueueItem {
  readonly level: number;
  /** The encoded JSON record. */
  readonly data: string;
  /** UTF-8 byte size of `data`. */
  readonly size: number;
}

/**
 * A bounded FIFO. `push` never blocks; records pushed with `allowReserve`
 * (WARN and above) may use the extra `reserve` slots, everything else is
 * limited to `limit` slots.
 */
export class RingQueue {
  readonly limit: number;
  readonly reserve: number;
  private items: QueueItem[] = [];
  private head = 0;
  private queuedBytes = 0;

  constructor(limit: number) {
    if (!(limit >= 1)) throw new RangeError('queue size must be >= 1');
    this.limit = Math.floor(limit);
    this.reserve = Math.max(1, Math.ceil((this.limit * RESERVE_PERCENT) / 100));
  }

  get length(): number {
    return this.items.length - this.head;
  }

  /** Total `size` of the queued items. */
  get bytes(): number {
    return this.queuedBytes;
  }

  push(item: QueueItem, allowReserve = false): boolean {
    const capacity = this.limit + (allowReserve ? this.reserve : 0);
    if (this.length >= capacity) return false;
    this.items.push(item);
    this.queuedBytes += item.size;
    return true;
  }

  /** The `index`-th queued item (0 = oldest) without removing it. */
  peek(index = 0): QueueItem | undefined {
    return this.items[this.head + index];
  }

  shift(): QueueItem | undefined {
    if (this.head >= this.items.length) return undefined;
    const item = this.items[this.head]!;
    this.items[this.head] = undefined as unknown as QueueItem;
    this.head++;
    this.queuedBytes -= item.size;
    if (this.head > 1024 && this.head * 2 > this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    return item;
  }

  /** Remove and return every queued item (used when abandoning on close). */
  clear(): QueueItem[] {
    const all = this.items.slice(this.head);
    this.items = [];
    this.head = 0;
    this.queuedBytes = 0;
    return all;
  }
}
