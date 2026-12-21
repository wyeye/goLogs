// Live Tail SSE client hook.
//
// Uses `EventSource` (required by docs/api.md §3.5) with:
// - an in-memory ring of at most `maxRows` records (oldest dropped first),
// - pause/resume (events are buffered while paused, then flushed),
// - `lagged` handling, automatic reconnect with exponential backoff.
//
// The EventSource implementation is injectable so tests never touch the network.

import { useCallback, useEffect, useRef, useState } from 'react';
import { streamUrl } from '../api/client';
import { t } from '../i18n';
import type { Level, LogRecord } from '../api/types';

export interface LogStreamParams {
  services: string[];
  /** Application scope; the server expands it to that app's services. */
  appId?: string;
  level_min: Level;
  q?: string;
}

export type StreamStatus = 'idle' | 'connecting' | 'open' | 'reconnecting' | 'error';

export interface LogStreamOptions {
  enabled?: boolean;
  token?: string | null;
  EventSourceImpl?: typeof EventSource;
  maxRows?: number;
  reconnectBaseMs?: number;
  reconnectMaxMs?: number;
  /** Stop after this many failures when the stream never opened (401/400). */
  maxReconnectAttempts?: number;
  /** Short interval used to batch high-frequency SSE log events (default 16ms). */
  batchMs?: number;
  /** Change to force a fresh subscription (and empty buffer) even with same params. */
  resetKey?: string | number;
}

export interface LogStreamResult {
  rows: LogRecord[];
  status: StreamStatus;
  paused: boolean;
  /** Records the server told us it dropped for this client. */
  lagged: number;
  /** Records dropped locally because the buffer limit was reached. */
  overflowDropped: number;
  reconnectAttempt: number;
  /** Set when reconnecting was abandoned after repeated failures. */
  errorMessage: string | null;
  pause: () => void;
  resume: () => void;
  clear: () => void;
}

export const DEFAULT_MAX_ROWS = 2000;

export function buildLogStreamUrl(
  params: LogStreamParams,
  token: string | null,
  baseUrl?: string,
): string {
  const url = streamUrl(
    '/logs/stream',
    {
      service: params.services,
      app_id: params.appId || undefined,
      level_min: params.level_min,
      q: params.q || undefined,
    },
    token,
  );
  return baseUrl ? `${baseUrl}${url}` : url;
}

export function useLogStream(
  params: LogStreamParams,
  options: LogStreamOptions = {},
): LogStreamResult {
  const {
    enabled = true,
    token = null,
    EventSourceImpl,
    maxRows = DEFAULT_MAX_ROWS,
    reconnectBaseMs = 1000,
    reconnectMaxMs = 30_000,
    maxReconnectAttempts = 5,
    batchMs = 16,
    resetKey,
  } = options;

  const [rows, setRows] = useState<LogRecord[]>([]);
  const [status, setStatus] = useState<StreamStatus>('idle');
  const [paused, setPaused] = useState(false);
  const [lagged, setLagged] = useState(0);
  const [overflowDropped, setOverflowDropped] = useState(0);
  const [reconnectAttempt, setReconnectAttempt] = useState(0);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);

  const pausedRef = useRef(false);
  const pendingRef = useRef<LogRecord[]>([]);
  const queueRef = useRef<LogRecord[]>([]);
  const flushTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const attemptRef = useRef(0);
  const everOpenedRef = useRef(false);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const sourceRef = useRef<EventSource | null>(null);
  const rowsRef = useRef<LogRecord[]>([]);
  const maxRowsRef = useRef(maxRows);
  maxRowsRef.current = maxRows;
  const batchMsRef = useRef(batchMs);
  batchMsRef.current = batchMs;

  const servicesKey = params.services.join(',');
  const appId = params.appId ?? '';
  const q = params.q ?? '';

  const appendRows = useCallback((incoming: LogRecord[]) => {
    if (incoming.length === 0) return;
    // Compute the overflow outside the state updater: side effects in an
    // updater run twice under StrictMode and would double-count drops.
    const merged = [...rowsRef.current, ...incoming];
    const overflow = Math.max(0, merged.length - maxRowsRef.current);
    const next = overflow > 0 ? merged.slice(overflow) : merged;
    rowsRef.current = next;
    setRows(next);
    if (overflow > 0) setOverflowDropped((dropped) => dropped + overflow);
  }, []);

  const flushQueued = useCallback(() => {
    if (flushTimerRef.current !== null) {
      clearTimeout(flushTimerRef.current);
      flushTimerRef.current = null;
    }
    const queued = queueRef.current;
    if (queued.length === 0) return;
    queueRef.current = [];
    appendRows(queued);
  }, [appendRows]);

  const scheduleFlush = useCallback(() => {
    if (flushTimerRef.current !== null) return;
    flushTimerRef.current = setTimeout(() => {
      flushTimerRef.current = null;
      const queued = queueRef.current;
      if (queued.length === 0) return;
      queueRef.current = [];
      appendRows(queued);
    }, batchMsRef.current);
  }, [appendRows]);

  useEffect(() => {
    // Every new subscription (including re-subscribing the same filters)
    // starts with an empty buffer, counters and an unpaused UI so records
    // from two different streams are never mixed.
    if (flushTimerRef.current !== null) {
      clearTimeout(flushTimerRef.current);
      flushTimerRef.current = null;
    }
    queueRef.current = [];
    pendingRef.current = [];
    rowsRef.current = [];
    pausedRef.current = false;
    setRows([]);
    setPaused(false);
    setLagged(0);
    setOverflowDropped(0);
    // A new subscription gets a fresh backoff budget.
    attemptRef.current = 0;
    everOpenedRef.current = false;
    setReconnectAttempt(0);
    setErrorMessage(null);
    if (!enabled || (params.services.length === 0 && !appId)) {
      setStatus('idle');
      return;
    }
    const Impl = EventSourceImpl ?? (typeof EventSource !== 'undefined' ? EventSource : null);
    if (!Impl) {
      setStatus('error');
      setErrorMessage(t('This browser does not support EventSource.'));
      return;
    }
    let disposed = false;

    const connect = () => {
      if (disposed) return;
      const url = buildLogStreamUrl({ services: params.services, appId, level_min: params.level_min, q }, token);
      let source: EventSource;
      try {
        source = new Impl(url);
      } catch {
        setStatus('error');
        return;
      }
      sourceRef.current = source;
      setStatus(attemptRef.current === 0 ? 'connecting' : 'reconnecting');

      source.addEventListener('open', () => {
        if (disposed) return;
        everOpenedRef.current = true;
        attemptRef.current = 0;
        setReconnectAttempt(0);
        setErrorMessage(null);
        setStatus('open');
      });

      source.addEventListener('log', (event) => {
        if (disposed) return;
        const data = (event as MessageEvent).data;
        let record: LogRecord;
        try {
          record = JSON.parse(data) as LogRecord;
          if (!record || typeof record.id !== 'string') return;
        } catch {
          return;
        }
        if (pausedRef.current) {
          const pending = pendingRef.current;
          pending.push(record);
          if (pending.length > maxRowsRef.current) {
            pending.splice(0, pending.length - maxRowsRef.current);
            setOverflowDropped((n) => n + 1);
          }
          return;
        }
        // High-frequency SSE events are queued and flushed once per short
        // interval instead of forcing one full re-render per log line.
        const queue = queueRef.current;
        queue.push(record);
        if (queue.length > maxRowsRef.current) {
          const overflow = queue.length - maxRowsRef.current;
          queue.splice(0, overflow);
          setOverflowDropped((n) => n + overflow);
        }
        scheduleFlush();
      });

      source.addEventListener('lagged', (event) => {
        const data = (event as MessageEvent).data;
        try {
          const payload = JSON.parse(data) as { dropped?: number };
          if (typeof payload.dropped === 'number') setLagged((n) => n + payload.dropped!);
        } catch {
          /* ignore malformed lagged payloads */
        }
      });

      source.addEventListener('error', () => {
        if (disposed) return;
        source.close();
        if (sourceRef.current === source) sourceRef.current = null;
        attemptRef.current += 1;
        setReconnectAttempt(attemptRef.current);
        // 401/400 fail forever; stop after a bounded number of attempts when
        // the stream never managed to open, and surface the reason.
        if (!everOpenedRef.current && attemptRef.current >= maxReconnectAttempts) {
          setStatus('error');
          setErrorMessage(
            t('Live stream failed after {count} attempts. Check the console token and filters.', {
              count: attemptRef.current,
            }),
          );
          return;
        }
        const delay = Math.min(reconnectBaseMs * 2 ** (attemptRef.current - 1), reconnectMaxMs);
        setStatus('reconnecting');
        timerRef.current = setTimeout(connect, delay);
      });
    };

    connect();

    return () => {
      disposed = true;
      if (timerRef.current) {
        clearTimeout(timerRef.current);
        timerRef.current = null;
      }
      if (flushTimerRef.current !== null) {
        clearTimeout(flushTimerRef.current);
        flushTimerRef.current = null;
      }
      queueRef.current = [];
      sourceRef.current?.close();
      sourceRef.current = null;
    };
    // Reconnect only when the subscription actually changes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [enabled, servicesKey, appId, params.level_min, q, token, EventSourceImpl, reconnectBaseMs, reconnectMaxMs, maxReconnectAttempts, resetKey, appendRows, scheduleFlush]);

  const pause = useCallback(() => {
    // Flush logs that arrived just before pausing so they keep their order
    // ahead of events buffered while paused.
    flushQueued();
    pausedRef.current = true;
    setPaused(true);
  }, [flushQueued]);

  const resume = useCallback(() => {
    pausedRef.current = false;
    setPaused(false);
    const pending = pendingRef.current;
    pendingRef.current = [];
    if (pending.length > 0) appendRows(pending);
  }, [appendRows]);

  const clear = useCallback(() => {
    if (flushTimerRef.current !== null) {
      clearTimeout(flushTimerRef.current);
      flushTimerRef.current = null;
    }
    queueRef.current = [];
    pendingRef.current = [];
    rowsRef.current = [];
    setRows([]);
    setLagged(0);
    setOverflowDropped(0);
  }, []);

  return {
    rows,
    status,
    paused,
    lagged,
    overflowDropped,
    reconnectAttempt,
    errorMessage,
    pause,
    resume,
    clear,
  };
}
