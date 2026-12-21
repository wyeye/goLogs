import { StrictMode } from 'react';
import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Level, LogRecord } from '../api/types';
import { DEFAULT_MAX_ROWS, useLogStream, type LogStreamParams } from './useLogStream';

type Listener = (event: MessageEvent) => void;

class FakeEventSource {
  static instances: FakeEventSource[] = [];
  readonly url: string;
  closed = false;
  private readonly listeners = new Map<string, Set<Listener>>();

  constructor(url: string) {
    this.url = url;
    FakeEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: Listener): void {
    const set = this.listeners.get(type) ?? new Set<Listener>();
    set.add(listener);
    this.listeners.set(type, set);
  }

  removeEventListener(type: string, listener: Listener): void {
    this.listeners.get(type)?.delete(listener);
  }

  close(): void {
    this.closed = true;
  }

  emit(type: string, data?: unknown): void {
    const event = { data: data === undefined ? '' : JSON.stringify(data) } as MessageEvent;
    for (const listener of this.listeners.get(type) ?? []) listener(event);
  }
}

const makeLog = (id: string): LogRecord => ({
  id,
  ts_us: 1_735_689_600_000_000,
  level: 'INFO',
  service: 'order-svc',
  instance: 'pod-1',
  trace_id: '',
  span_id: '',
  msg: `live record ${id}`,
  fields: {},
  flags: {},
});

const params: LogStreamParams = { services: ['order-svc'], level_min: 'INFO' as Level, q: '' };

const lastSource = (): FakeEventSource =>
  FakeEventSource.instances[FakeEventSource.instances.length - 1] as FakeEventSource;

/** Advance the short SSE batch interval so queued events flush into rows. */
const flushBatch = (): void => {
  act(() => {
    vi.advanceTimersByTime(16);
  });
};

describe('useLogStream', () => {
  beforeEach(() => {
    FakeEventSource.instances = [];
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('builds an SSE URL with services, level, q and the token', () => {
    const { unmount } = renderHook(() =>
      useLogStream(
        { services: ['order-svc', 'pay-svc'], level_min: 'WARN', q: 'timeout' },
        { token: 'tok-1', EventSourceImpl: FakeEventSource as unknown as typeof EventSource },
      ),
    );
    const source = lastSource();
    expect(source.url).toContain('/api/v1/logs/stream?');
    expect(source.url).toContain('service=order-svc');
    expect(source.url).toContain('service=pay-svc');
    expect(source.url).toContain('level_min=WARN');
    expect(source.url).toContain('q=timeout');
    expect(source.url).toContain('token=tok-1');
    unmount();
    expect(source.closed).toBe(true);
  });

  it('builds an SSE URL with app_id instead of an explicit service list', () => {
    const { unmount } = renderHook(() =>
      useLogStream(
        { services: [], appId: '7', level_min: 'INFO' },
        { token: 'tok-1', EventSourceImpl: FakeEventSource as unknown as typeof EventSource },
      ),
    );
    const source = lastSource();
    expect(source.url).toContain('app_id=7');
    expect(source.url).not.toContain('service=');
    unmount();
  });

  it('buffers rows, caps the buffer and reports lagged/overflow drops', () => {
    const { result, unmount } = renderHook(() =>
      useLogStream(params, {
        token: 'tok',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
        maxRows: 3,
      }),
    );
    const source = lastSource();
    act(() => source.emit('open'));
    expect(result.current.status).toBe('open');

    act(() => {
      source.emit('log', makeLog('1'));
      source.emit('log', makeLog('2'));
      source.emit('log', makeLog('3'));
    });
    // The burst is batched into one flush instead of one render per event.
    expect(result.current.rows).toHaveLength(0);
    flushBatch();
    expect(result.current.rows.map((row) => row.id)).toEqual(['1', '2', '3']);

    act(() => source.emit('log', makeLog('4')));
    flushBatch();
    expect(result.current.rows.map((row) => row.id)).toEqual(['2', '3', '4']);
    expect(result.current.overflowDropped).toBe(1);

    act(() => source.emit('lagged', { dropped: 5 }));
    expect(result.current.lagged).toBe(5);

    act(() => result.current.clear());
    expect(result.current.rows).toHaveLength(0);
    expect(result.current.lagged).toBe(0);
    expect(result.current.overflowDropped).toBe(0);
    unmount();
  });

  it('pauses (buffering events) and resumes by flushing them', () => {
    const { result, unmount } = renderHook(() =>
      useLogStream(params, {
        token: 'tok',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
      }),
    );
    const source = lastSource();
    act(() => source.emit('open'));
    act(() => source.emit('log', makeLog('1')));
    flushBatch();

    act(() => result.current.pause());
    expect(result.current.paused).toBe(true);
    act(() => source.emit('log', makeLog('2')));
    expect(result.current.rows).toHaveLength(1);

    act(() => result.current.resume());
    expect(result.current.rows.map((row) => row.id)).toEqual(['1', '2']);
    unmount();
  });

  it('reconnects with exponential backoff after an error', () => {
    const { result, unmount } = renderHook(() =>
      useLogStream(params, {
        token: 'tok',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
        reconnectBaseMs: 1000,
        reconnectMaxMs: 4000,
      }),
    );
    const first = lastSource();
    act(() => first.emit('open'));
    act(() => first.emit('error'));
    expect(result.current.status).toBe('reconnecting');
    expect(result.current.reconnectAttempt).toBe(1);
    expect(first.closed).toBe(true);
    expect(FakeEventSource.instances).toHaveLength(1);

    act(() => {
      vi.advanceTimersByTime(1000);
    });
    expect(FakeEventSource.instances).toHaveLength(2);
    expect(lastSource().url).toBe(first.url);

    // Second failure doubles the delay (2s), third caps at 4s.
    act(() => lastSource().emit('error'));
    expect(result.current.reconnectAttempt).toBe(2);
    act(() => {
      vi.advanceTimersByTime(1999);
    });
    expect(FakeEventSource.instances).toHaveLength(2);
    act(() => {
      vi.advanceTimersByTime(2);
    });
    expect(FakeEventSource.instances).toHaveLength(3);
    unmount();
  });

  it('counts overflow drops once under StrictMode', () => {
    const { result, unmount } = renderHook(
      () =>
        useLogStream(params, {
          token: 'tok',
          EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
          maxRows: 3,
        }),
      { wrapper: StrictMode },
    );
    const source = lastSource();
    act(() => source.emit('open'));
    act(() => {
      source.emit('log', makeLog('1'));
      source.emit('log', makeLog('2'));
      source.emit('log', makeLog('3'));
      source.emit('log', makeLog('4'));
    });
    flushBatch();
    expect(result.current.rows.map((row) => row.id)).toEqual(['2', '3', '4']);
    // The old implementation called setOverflowDropped inside the setRows
    // updater; StrictMode runs it twice and reported 2.
    expect(result.current.overflowDropped).toBe(1);
    unmount();
  });

  it('resets the backoff attempt counter when the subscription changes', () => {
    const initial: LogStreamParams = { ...params, services: ['order-svc'] };
    const next: LogStreamParams = { ...params, services: ['pay-svc'] };
    const { result, rerender, unmount } = renderHook(
      ({ p }: { p: LogStreamParams }) =>
        useLogStream(p, {
          token: 'tok',
          EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
          reconnectBaseMs: 1000,
          reconnectMaxMs: 4000,
        }),
      { initialProps: { p: initial } },
    );
    act(() => lastSource().emit('error'));
    expect(result.current.reconnectAttempt).toBe(1);

    rerender({ p: next });
    expect(result.current.reconnectAttempt).toBe(0);
    expect(lastSource().url).toContain('service=pay-svc');
    unmount();
  });

  it('gives up after repeated failures when the stream never opened', () => {
    const { result, unmount } = renderHook(() =>
      useLogStream(params, {
        token: 'bad-token',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
        reconnectBaseMs: 100,
        reconnectMaxMs: 100,
        maxReconnectAttempts: 2,
      }),
    );
    act(() => lastSource().emit('error'));
    expect(result.current.status).toBe('reconnecting');
    expect(result.current.reconnectAttempt).toBe(1);

    act(() => {
      vi.advanceTimersByTime(100);
    });
    expect(FakeEventSource.instances).toHaveLength(2);
    act(() => lastSource().emit('error'));
    expect(result.current.status).toBe('error');
    expect(result.current.errorMessage).toContain('2');

    act(() => {
      vi.advanceTimersByTime(10_000);
    });
    expect(FakeEventSource.instances).toHaveLength(2);
    expect(lastSource().closed).toBe(true);
    unmount();
  });

  it('clears rows, counters and pause state when the subscription changes', () => {
    const initial: LogStreamParams = { services: ['order-svc'], level_min: 'INFO' };
    const next: LogStreamParams = { services: ['pay-svc'], level_min: 'WARN' };
    const { result, rerender, unmount } = renderHook(
      ({ p }: { p: LogStreamParams }) =>
        useLogStream(p, {
          token: 'tok',
          EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
        }),
      { initialProps: { p: initial } },
    );
    const first = lastSource();
    act(() => first.emit('open'));
    act(() => {
      first.emit('log', makeLog('1'));
      first.emit('log', makeLog('2'));
      first.emit('lagged', { dropped: 4 });
    });
    flushBatch();
    act(() => result.current.pause());
    act(() => first.emit('log', makeLog('3')));
    expect(result.current.rows.map((row) => row.id)).toEqual(['1', '2']);
    expect(result.current.lagged).toBe(4);
    expect(result.current.paused).toBe(true);

    rerender({ p: next });
    expect(result.current.rows).toHaveLength(0);
    expect(result.current.lagged).toBe(0);
    expect(result.current.overflowDropped).toBe(0);
    expect(result.current.paused).toBe(false);
    expect(lastSource().url).toContain('service=pay-svc');

    // Events buffered for the old subscription must never leak into the new one.
    act(() => result.current.resume());
    flushBatch();
    expect(result.current.rows).toHaveLength(0);
    unmount();
  });

  it('resets the buffer on an explicit resubscribe with identical params', () => {
    const { result, rerender, unmount } = renderHook(
      ({ key }: { key: number }) =>
        useLogStream(params, {
          token: 'tok',
          EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
          resetKey: key,
        }),
      { initialProps: { key: 0 } },
    );
    const first = lastSource();
    act(() => first.emit('log', makeLog('old')));
    flushBatch();
    expect(result.current.rows.map((row) => row.id)).toEqual(['old']);

    rerender({ key: 1 });
    expect(result.current.rows).toHaveLength(0);
    expect(first.closed).toBe(true);
    const second = lastSource();
    expect(second).not.toBe(first);
    act(() => second.emit('log', makeLog('new')));
    flushBatch();
    expect(result.current.rows.map((row) => row.id)).toEqual(['new']);
    unmount();
  });

  it('batches a burst of log events into a single rows update', () => {
    const { result, unmount } = renderHook(() =>
      useLogStream(params, {
        token: 'tok',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
      }),
    );
    const source = lastSource();
    act(() => {
      for (let i = 0; i < 100; i += 1) source.emit('log', makeLog(String(i)));
    });
    // Nothing renders until the short batch interval fires.
    expect(result.current.rows).toHaveLength(0);
    flushBatch();
    expect(result.current.rows).toHaveLength(100);
    expect(result.current.rows[0]?.id).toBe('0');
    expect(result.current.rows[99]?.id).toBe('99');
    unmount();
  });

  it('ignores malformed events and does not connect without services', () => {
    const { result, unmount } = renderHook(() =>
      useLogStream({ services: [], level_min: 'INFO' }, {
        token: 'tok',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
      }),
    );
    expect(FakeEventSource.instances).toHaveLength(0);
    expect(result.current.status).toBe('idle');
    unmount();

    const connected = renderHook(() =>
      useLogStream(params, {
        token: 'tok',
        EventSourceImpl: FakeEventSource as unknown as typeof EventSource,
      }),
    );
    const source = lastSource();
    act(() => source.emit('log', 'not-json'));
    act(() => source.emit('lagged', 'not-json'));
    expect(connected.result.current.rows).toHaveLength(0);
    expect(connected.result.current.lagged).toBe(0);
    connected.unmount();
    expect(DEFAULT_MAX_ROWS).toBe(2000);
  });
});
