"""Batching, retrying sender thread (docs/sdk-design.md §1.3-§1.5, protocol §4).

One daemon thread owns the two bounded queues (logs and spans), builds
batches by count/bytes/interval, sends them over HTTP and applies the
protocol's status handling.  Callers only ever push to a queue: logging never
blocks on the network and never raises.
"""

from __future__ import annotations

import random
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional, Sequence, Tuple

from ._encode import LOGS_PATH, SPANS_PATH, Resource, build_body
from ._level import WARN
from ._queue import RingQueue
from ._stats import Stats
from ._transport import HttpTransport, Result
from ._ulid import new_batch_id

#: Hard cap on a single sender sleep so a lost wakeup can never stall delivery.
_MAX_WAIT = 1.0


@dataclass
class Hooks:
    """Tunables and injectable dependencies (used by the test-suite)."""

    clock: Callable[[], float] = time.monotonic
    backoff_base: float = 0.2
    max_backoff: float = 30.0
    auth_pause: float = 30.0
    retry_after_default: float = 1.0
    monitor_interval: float = 60.0
    rnd: Any = field(default_factory=random.Random)
    stderr: Any = None
    post: Optional[Callable[[str, bytes, str], Result]] = None


class Batch:
    """One HTTP request worth of encoded records."""

    __slots__ = ("kind", "id", "items", "size", "created", "attempts", "next_at")

    def __init__(
        self,
        kind: str,
        batch_id: str,
        items: List[bytes],
        size: int,
        created: float,
        attempts: int = 0,
        next_at: float = 0.0,
    ) -> None:
        self.kind = kind
        self.id = batch_id
        self.items = items
        self.size = size
        self.created = created
        self.attempts = attempts
        self.next_at = next_at

    def __len__(self) -> int:
        return len(self.items)


class _FlushWaiter:
    """A pending :meth:`Sender.flush` request.

    ``force`` makes exactly one retry round happen on behalf of this waiter;
    after that retries respect their ``next_at`` backoff again.
    """

    __slots__ = ("event", "force")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.force = True


class Sender:
    """The single background sender thread and its bounded state."""

    def __init__(
        self,
        config: Any,
        resource: Resource,
        stats: Stats,
        transport: Optional[HttpTransport] = None,
        hooks: Optional[Hooks] = None,
    ) -> None:
        self.cfg = config
        self.resource = resource
        self.stats = stats
        self.transport = transport
        self.hooks = hooks or Hooks()

        self.log_queue = RingQueue(config.queue_size)
        self.span_queue = RingQueue(config.queue_size)

        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._thread: Optional[threading.Thread] = None
        self._finished = False

        self._closing = False
        self._close_deadline: Optional[float] = None
        self._flush_waiters: List[_FlushWaiter] = []

        # Sender-thread-only state.
        self._pending: List[Batch] = []
        self._pending_bytes = 0
        self._avg_rec_bytes = 0.0
        self._cur: Optional[Batch] = None
        self._carry: Optional[Tuple[str, int, bytes]] = None
        self._paused_until = 0.0
        self._prefer_span = False
        self._last_monitor = self.hooks.clock()
        # Independent baselines: the WARN+ fields.dropped marker and the 60s
        # self-monitor summary must not consume each other's pending counts.
        self._last_dropped = 0
        self._last_monitor_dropped = 0
        self._last_error = ""

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        """Start the sender thread (idempotent)."""
        with self._cv:
            if self._thread is not None or self._finished:
                return
            self._thread = threading.Thread(
                target=self._run, name="golog-sender", daemon=True
            )
            self._thread.start()

    def _run(self) -> None:
        while True:
            busy = False
            try:
                busy = self._tick()
            except Exception as exc:  # pragma: no cover - defensive
                self.stats.set_last_error(
                    "sender: %s: %s" % (type(exc).__name__, exc)
                )
            with self._cv:
                if self._finished:
                    self._cv.notify_all()
                    return
                if busy:
                    # More ready work: loop immediately instead of throttling
                    # backlog drain to one batch per wait interval.
                    continue
                timeout = self._wait_timeout_locked()
                if timeout is None:
                    self._cv.wait()
                else:
                    self._cv.wait(timeout)

    def _wait_timeout_locked(self) -> Optional[float]:
        now = self.hooks.clock()
        candidates: List[float] = []
        if self._closing or self._flush_waiters:
            candidates.append(0.01)
        if self._cur is not None:
            candidates.append(self._cur.created + self.cfg.flush_interval - now)
        if self._pending:
            candidates.append(self._pending[0].next_at - now)
        if self._paused_until > now:
            candidates.append(self._paused_until - now)
        if self.log_queue.length() or self.span_queue.length():
            candidates.append(0.05)
        if not candidates:
            return min(_MAX_WAIT, max(0.05, self.cfg.flush_interval))
        return max(0.0, min(min(candidates), _MAX_WAIT))

    def _wake(self) -> None:
        with self._cv:
            self._cv.notify_all()

    def _finish_locked(self) -> None:
        self._finished = True
        waiters = self._flush_waiters
        self._flush_waiters = []
        for waiter in waiters:
            waiter.event.set()
        self._cv.notify_all()

    def flush(self, timeout: float = 2.0) -> bool:
        """Wait until everything currently queued has been handed to the transport."""
        timeout = float(timeout) if timeout is not None else 0.0
        with self._cv:
            if self._finished:
                return True
            waiter = _FlushWaiter()
            self._flush_waiters.append(waiter)
            self._cv.notify_all()
        try:
            return waiter.event.wait(max(0.0, timeout))
        finally:
            # A timed-out waiter must not keep forcing retries (the old leak
            # bypassed Retry-After/backoff and dropped batches in a tight loop).
            with self._cv:
                try:
                    self._flush_waiters.remove(waiter)
                except ValueError:
                    pass

    def close(self, timeout: Optional[float] = 1.0) -> bool:
        """Stop accepting records, drain best-effort and stop the thread."""
        with self._cv:
            if self._finished:
                return True
            if not self._closing:
                self._closing = True
                if timeout is not None and timeout > 0:
                    self._close_deadline = self.hooks.clock() + float(timeout)
                self._cv.notify_all()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            join_timeout = None if timeout is None or timeout <= 0 else float(timeout) + 1.0
            thread.join(join_timeout)
        with self._cv:
            return self._finished

    def is_finished(self) -> bool:
        with self._cv:
            return self._finished

    def is_closing(self) -> bool:
        with self._cv:
            return self._closing

    def state(self) -> Tuple[int, int, int]:
        """Return ``(queued, pending_batches, pending_bytes)``."""
        with self._lock:
            pending = len(self._pending)
            pending_bytes = self._pending_bytes
        return (self.log_queue.length() + self.span_queue.length(), pending, pending_bytes)

    # ---------------------------------------------------------------- ingest
    def offer(self, kind: str, level: int, data: bytes) -> bool:
        """Offer one encoded record without blocking; ``False`` when dropped."""
        if self.is_closing():
            self.stats.inc("dropped_queue")
            return False
        queue = self.span_queue if kind == "span" else self.log_queue
        allow_reserve = level >= WARN
        if not queue.push((level, data), allow_reserve=allow_reserve):
            self.stats.inc("dropped_queue")
            self._wake()
            return False
        self.stats.inc("enqueued")
        self._wake()
        return True

    def take_dropped_marker(self) -> int:
        """Pop the number of drops to attach to the next WARN+ record.

        Implements docs/sdk-design.md §1.3 ("丢弃计数 ... 以 fields.dropped 附在
        下一批的一条 WARN 日志中").
        """
        snapshot = self.stats.snapshot()
        dropped = (
            snapshot.get("dropped_queue", 0)
            + snapshot.get("dropped_retry", 0)
            + snapshot.get("dropped_rejected", 0)
        )
        with self._lock:
            pending = dropped - self._last_dropped
            if pending <= 0:
                return 0
            self._last_dropped = dropped
            return pending

    # ------------------------------------------------------------------ tick
    def _tick(self) -> bool:
        """Run one scheduler pass; return whether more ready work remains."""
        now = self.hooks.clock()
        with self._cv:
            closing = self._closing
            deadline = self._close_deadline
            waiters = list(self._flush_waiters)
            # While a flush/close is pending, queued records are sent even if
            # their batch is not full/expired yet.
            draining = closing or bool(waiters)
            # Each pending waiter is allowed exactly one forced retry round.
            force_retry = closing or any(waiter.force for waiter in waiters)
        if closing and deadline is not None and now >= deadline:
            self._abandon()
            with self._cv:
                self._finish_locked()
            return False

        # 1. Retry batches whose backoff elapsed. A forced round snapshots the
        # pending list so every batch that was pending when the round started is
        # attempted at most once; batches re-queued or split (413) during the
        # round wait for the next one.
        if force_retry:
            snapshot = list(self._pending)
            for batch in snapshot:
                if self._past_deadline():
                    break
                if not self._remove_pending(batch):
                    continue
                self._dispatch(batch, forced=True)
                now = self.hooks.clock()
        else:
            while self._pending and not self._past_deadline():
                batch = self._pending[0]
                if batch.next_at > now:
                    break
                self._shift_pending()
                self._dispatch(batch, forced=False)
                now = self.hooks.clock()
        if force_retry and not closing:
            # Consume the one-shot force flag for the waiters we served.
            with self._cv:
                for waiter in waiters:
                    waiter.force = False

        # 2. Build and send fresh batches. A 401/403 pause suppresses new work
        # unless we are flushing/closing (so Close always terminates).
        if draining or now >= self._paused_until:
            self._fill_and_send(draining, now)

        # 3. Drain (Flush) requests complete once everything queued at request
        # time was handed off (pending retries are not awaited).
        with self._cv:
            waiters = self._flush_waiters
            idle = (
                not waiters
                or (
                    self._cur is None
                    and self._carry is None
                    and self.log_queue.length() == 0
                    and self.span_queue.length() == 0
                )
            )
            if idle and waiters:
                self._flush_waiters = []
                for waiter in waiters:
                    waiter.event.set()

        # 4. Shut down when everything is delivered (or abandoned).
        if closing:
            idle = (
                self._cur is None
                and self._carry is None
                and not self._pending
                and self.log_queue.length() == 0
                and self.span_queue.length() == 0
            )
            if idle:
                with self._cv:
                    self._finish_locked()
                return False
            if self._past_deadline():
                self._abandon()
                with self._cv:
                    self._finish_locked()
                return False

        self._maybe_diagnose()
        return self._has_ready_work()

    def _has_ready_work(self) -> bool:
        """Whether the next tick can make progress without waiting."""
        now = self.hooks.clock()
        with self._cv:
            draining = bool(self._flush_waiters)
            if any(waiter.force for waiter in self._flush_waiters):
                return True
            cur = self._cur
            carry = self._carry
            pending_next = self._pending[0].next_at if self._pending else None
        if self.log_queue.length() or self.span_queue.length():
            return True
        if cur is None and carry is not None:
            return True
        if draining and (cur is not None or carry is not None):
            return True
        if pending_next is not None and pending_next <= now:
            return True
        if cur is not None and now - cur.created >= self.cfg.flush_interval:
            return True
        return False

    def _fill_and_send(self, forced: bool, now: float) -> None:
        if self._cur is None:
            if self._carry is not None:
                kind, level, data = self._carry
                self._carry = None
                self._cur = Batch(
                    kind, new_batch_id(), [data], len(data), self.hooks.clock()
                )
            else:
                picked = self._pop_entry()
                if picked is None:
                    return
                kind, level, data = picked
                self._cur = Batch(
                    kind, new_batch_id(), [data], len(data), self.hooks.clock()
                )
        batch = self._cur
        while len(batch.items) < self.cfg.batch_max_records and self._carry is None:
            picked = self._pop_entry(batch.kind)
            if picked is None:
                break
            _, _, data = picked
            if batch.size + len(data) > self.cfg.batch_max_bytes and batch.items:
                self._carry = picked
                break
            batch.items.append(data)
            batch.size += len(data)
        full = (
            len(batch.items) >= self.cfg.batch_max_records
            or batch.size >= self.cfg.batch_max_bytes
        )
        expired = now - batch.created >= self.cfg.flush_interval
        if full or expired or forced:
            self._cur = None
            self._dispatch(batch, forced=forced)

    def _pop_entry(self, kind: Optional[str] = None) -> Optional[Tuple[str, int, bytes]]:
        kinds: Sequence[str]
        if kind is not None:
            kinds = (kind,)
        else:
            kinds = ("span", "log") if self._prefer_span else ("log", "span")
        for candidate in kinds:
            queue = self.span_queue if candidate == "span" else self.log_queue
            entry = queue.pop()
            if entry is not None:
                level, data = entry
                self._prefer_span = candidate != "span"
                return candidate, level, data
        return None

    # -------------------------------------------------------------- dispatch
    def _dispatch(self, batch: Batch, forced: bool) -> None:
        body = build_body(batch.kind, batch.id, self.resource, batch.items)
        path = SPANS_PATH if batch.kind == "span" else LOGS_PATH
        result = self._post(path, body, batch.id)
        self._handle(batch, result, forced)

    def _post(self, path: str, body: bytes, batch_id: str) -> Result:
        if self.hooks.post is not None:
            try:
                return self.hooks.post(path, body, batch_id)
            except Exception as exc:  # pragma: no cover - test hook failure
                return Result(error="post hook: %s: %s" % (type(exc).__name__, exc))
        if self.transport is None:  # pragma: no cover - always configured
            return Result(error="no transport configured")
        return self.transport.post(path, body, batch_id, self.cfg.timeout)

    def _handle(self, batch: Batch, result: Result, forced: bool) -> None:
        count = len(batch.items)
        if result.ok:
            self.stats.inc("sent_batches")
            self.stats.inc("sent_records", count)
            if result.rejected:
                self.stats.inc("dropped_rejected", result.rejected)
                self.stats.set_last_error(
                    "%d record(s) rejected by the collector" % result.rejected
                )
            return
        status = result.status
        if status == 400:
            self.stats.inc("dropped_rejected", count)
            self.stats.set_last_error("batch dropped: %s" % result.describe())
        elif status in (401, 403):
            self.stats.inc("dropped_rejected", count)
            self._paused_until = self.hooks.clock() + self.hooks.auth_pause
            self.stats.set_last_error(
                "batch dropped and sender paused: %s" % result.describe()
            )
        elif status == 413:
            self._split_too_large(batch)
        elif status in (408, 429):
            if status == 429:
                delay = result.retry_after or self.hooks.retry_after_default
                self.stats.set_last_error(
                    "rate limited (%s), retrying in %.2fs"
                    % (result.describe(), delay)
                )
            else:
                delay = result.retry_after
                self.stats.set_last_error(
                    "request timeout (%s), retrying" % result.describe()
                )
            self._schedule_retry(batch, delay, result.describe())
        elif status == 0 or status >= 500 or result.error:
            # Network errors and server faults are transient.
            self.stats.set_last_error("retrying: %s" % result.describe())
            self._schedule_retry(batch, 0.0, result.describe())
        else:
            # Other 4xx (404/405/415/422/...) are not retryable.
            self.stats.inc("dropped_rejected", count)
            self.stats.set_last_error(
                "batch rejected by the collector: %s" % result.describe()
            )

    def _split_too_large(self, batch: Batch) -> None:
        if len(batch.items) <= 1:
            self.stats.inc("dropped_rejected", 1)
            self.stats.set_last_error("record dropped: too large for the collector")
            return
        mid = len(batch.items) // 2
        now = self.hooks.clock()
        for half in (batch.items[:mid], batch.items[mid:]):
            size = sum(len(item) for item in half)
            part = Batch(
                batch.kind,
                new_batch_id(),
                list(half),
                size,
                batch.created,
                attempts=batch.attempts,
                next_at=now,
            )
            self.stats.inc("retry_count")
            self._push_pending(part)

    def _schedule_retry(self, batch: Batch, delay: float, reason: str = "") -> None:
        if self._closing:
            # Shutting down: never reschedule, otherwise Close could hang on a
            # broken collector.
            self.stats.inc("dropped_retry", len(batch.items))
            return
        batch.attempts += 1
        if batch.attempts > self.cfg.max_retries:
            self.stats.inc("dropped_retry", len(batch.items))
            message = "batch dropped after %d retries" % self.cfg.max_retries
            if reason:
                message += ": " + reason
            self.stats.set_last_error(message)
            return
        now = self.hooks.clock()
        age = now - batch.created
        if age > self.cfg.max_retry_age:
            self.stats.inc("dropped_retry", len(batch.items))
            message = "batch dropped: older than %.0fs" % self.cfg.max_retry_age
            if reason:
                message += ": " + reason
            self.stats.set_last_error(message)
            return
        if delay <= 0:
            delay = self.backoff(batch.attempts)
        elif self.hooks.max_backoff > 0:
            # Never let a hostile/huge Retry-After stall the sender for hours.
            delay = min(delay, self.hooks.max_backoff)
        if now + delay > batch.created + self.cfg.max_retry_age:
            self.stats.inc("dropped_retry", len(batch.items))
            message = "batch dropped: retry delay exceeds max retry age"
            if reason:
                message += ": " + reason
            self.stats.set_last_error(message)
            return
        batch.next_at = now + delay
        self.stats.inc("retry_count")
        self._push_pending(batch)

    def backoff(self, attempt: int) -> float:
        """Return ``base * 2**(attempt-1)`` with ±20% jitter, capped at 30s."""
        base = self.hooks.backoff_base or 0.2
        delay = base * (2.0 ** max(0, attempt - 1))
        delay *= 0.8 + 0.4 * self.hooks.rnd.random()
        if self.hooks.max_backoff > 0:
            delay = min(delay, self.hooks.max_backoff)
        return max(0.001, delay)

    def _push_pending(self, batch: Batch) -> None:
        index = len(self._pending)
        while index > 0 and self._pending[index - 1].next_at > batch.next_at:
            index -= 1
        self._pending.insert(index, batch)
        self._pending_bytes += batch.size
        if batch.items:
            per_record = float(batch.size) / float(len(batch.items))
            if self._avg_rec_bytes == 0:
                self._avg_rec_bytes = per_record
            else:
                self._avg_rec_bytes = self._avg_rec_bytes * 0.8 + per_record * 0.2
        budget = int(2 * float(self.cfg.queue_size) * max(1.0, self._avg_rec_bytes))
        budget = max(budget, self.cfg.batch_max_bytes)
        while self._pending_bytes > budget and len(self._pending) > 1:
            oldest = self._pending.pop(0)
            self._pending_bytes -= oldest.size
            self.stats.inc("dropped_retry", len(oldest.items))
            self.stats.set_last_error("retry batch dropped: memory budget exceeded")
        self._wake()

    def _shift_pending(self) -> Batch:
        batch = self._pending.pop(0)
        self._pending_bytes -= batch.size
        return batch

    def _remove_pending(self, batch: Batch) -> bool:
        """Remove *batch* by identity from the retry list, if still pending."""
        try:
            index = self._pending.index(batch)
        except ValueError:
            return False
        removed = self._pending.pop(index)
        self._pending_bytes -= removed.size
        return True

    def _past_deadline(self) -> bool:
        deadline = self._close_deadline
        return deadline is not None and self.hooks.clock() >= deadline

    def _abandon(self) -> None:
        dropped = 0
        for queue in (self.log_queue, self.span_queue):
            dropped += len(queue.clear())
        if self._cur is not None:
            dropped += len(self._cur.items)
            self._cur = None
        if self._carry is not None:
            dropped += 1
            self._carry = None
        dropped += sum(len(batch.items) for batch in self._pending)
        self._pending = []
        self._pending_bytes = 0
        if dropped:
            self.stats.inc("dropped_retry", dropped)

    # ---------------------------------------------------------- diagnostics
    def _maybe_diagnose(self) -> None:
        interval = self.hooks.monitor_interval
        if not interval or interval <= 0:
            return
        now = self.hooks.clock()
        if now - self._last_monitor < interval:
            return
        self._last_monitor = now
        snapshot = self.stats.snapshot()
        dropped = (
            snapshot.get("dropped_queue", 0)
            + snapshot.get("dropped_retry", 0)
            + snapshot.get("dropped_rejected", 0)
        )
        last_error = snapshot.get("last_error", "")
        with self._lock:
            # The monitor keeps its own baseline so a WARN+ record consuming
            # fields.dropped cannot silence the periodic summary.
            if (
                dropped <= self._last_monitor_dropped
                and last_error == self._last_error
            ):
                return
            self._last_monitor_dropped = dropped
            self._last_error = last_error
        stream = self.hooks.stderr if self.hooks.stderr is not None else sys.stderr
        try:
            stream.write(
                "golog: self-monitor service=%s enqueued=%d dropped_queue=%d "
                "dropped_retry=%d dropped_rejected=%d sent_batches=%d "
                "sent_records=%d retries=%d internal_errors=%d last_error=%r\n"
                % (
                    getattr(self.resource, "service", ""),
                    snapshot.get("enqueued", 0),
                    snapshot.get("dropped_queue", 0),
                    snapshot.get("dropped_retry", 0),
                    snapshot.get("dropped_rejected", 0),
                    snapshot.get("sent_batches", 0),
                    snapshot.get("sent_records", 0),
                    snapshot.get("retry_count", 0),
                    snapshot.get("internal_errors", 0),
                    last_error,
                )
            )
            stream.flush()
        except Exception:  # pragma: no cover - stderr replaced/closed
            pass
