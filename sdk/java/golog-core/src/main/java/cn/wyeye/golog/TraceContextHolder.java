package cn.wyeye.golog;

import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;

/**
 * Thread-local current {@link TraceContext} (docs/protocol.md §7).
 *
 * <p>The current context is what {@link Golog#log(LogEvent)} uses to annotate
 * records with {@code trace_id}/{@code span_id} when the event does not carry
 * them. Use {@link #attach(TraceContext)} with try-with-resources to set a
 * context temporarily:</p>
 *
 * <pre>{@code
 * try (Scope ignored = TraceContextHolder.attach(ctx)) {
 *     Golog.get().log(LogEvent.of(Level.INFO, "hello"));
 * }
 * }</pre>
 *
 * <p>For asynchronous work capture the context with {@link #wrap(Runnable)},
 * {@link #wrap(Callable)} or {@link #wrap(Executor)}.</p>
 */
public final class TraceContextHolder {

    private static final ThreadLocal<TraceContext> CURRENT = new ThreadLocal<TraceContext>();
    private static final CopyOnWriteArrayList<ContextListener> LISTENERS =
            new CopyOnWriteArrayList<ContextListener>();

    private TraceContextHolder() {
    }

    /**
     * The current context of this thread.
     *
     * @return a valid context, or {@code null} when none is attached
     */
    public static TraceContext current() {
        TraceContext ctx = CURRENT.get();
        return ctx != null && ctx.isValid() ? ctx : null;
    }

    /**
     * Makes {@code ctx} current for the calling thread and returns a scope that
     * restores the previous context. {@code null} clears the context.
     */
    public static Scope attach(TraceContext ctx) {
        return new ScopeImpl(CURRENT.get(), ctx);
    }

    /** Clears the context; the returned scope restores it. */
    public static Scope clear() {
        return attach(null);
    }

    /**
     * Registers a listener notified on every context change (used by the
     * logback/log4j2 integrations to mirror ids into MDC/ThreadContext).
     */
    public static void addListener(ContextListener listener) {
        if (listener != null) {
            LISTENERS.addIfAbsent(listener);
        }
    }

    /** Removes a previously registered listener; unknown listeners are ignored. */
    public static void removeListener(ContextListener listener) {
        if (listener != null) {
            LISTENERS.remove(listener);
        }
    }

    /**
     * Wraps a task so that it runs with the context captured now. The executor
     * thread's own context is restored afterwards.
     */
    public static Runnable wrap(final Runnable task) {
        if (task == null) {
            return null;
        }
        final TraceContext captured = current();
        return new Runnable() {
            @Override
            public void run() {
                Scope scope = attach(captured);
                try {
                    task.run();
                } finally {
                    scope.close();
                }
            }
        };
    }

    /** Wraps a callable so that it runs with the context captured now. */
    public static <T> Callable<T> wrap(final Callable<T> task) {
        if (task == null) {
            return null;
        }
        final TraceContext captured = current();
        return new Callable<T>() {
            @Override
            public T call() throws Exception {
                Scope scope = attach(captured);
                try {
                    return task.call();
                } finally {
                    scope.close();
                }
            }
        };
    }

    /**
     * Wraps an executor so that every task runs with the context that was
     * current when {@code execute()} was called (captured at submit time).
     */
    public static Executor wrap(final Executor delegate) {
        if (delegate == null) {
            return null;
        }
        return new Executor() {
            @Override
            public void execute(Runnable command) {
                delegate.execute(wrap(command));
            }
        };
    }

    /** Sets the context and notifies listeners. */
    static void set(TraceContext next) {
        TraceContext normalized = (next != null && next.isValid()) ? next : null;
        TraceContext previous = CURRENT.get();
        if (normalized == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(normalized);
        }
        if (previous == null && normalized == null) {
            return;
        }
        if (previous != null && previous.equals(normalized)) {
            return;
        }
        notifyListeners(previous, normalized);
    }

    /** Restores a previously captured context (used by span scopes). */
    static void restore(TraceContext context) {
        set(context);
    }

    private static void notifyListeners(TraceContext previous, TraceContext current) {
        for (ContextListener listener : LISTENERS) {
            try {
                listener.onContextChange(previous, current);
            } catch (Throwable ignored) {
                // A broken listener must never break logging or tracing.
            }
        }
    }

    /** Scope that restores the context that was current before {@link #attach}. */
    private static final class ScopeImpl implements Scope {

        private final TraceContext previous;
        private boolean closed;

        ScopeImpl(TraceContext previous, TraceContext next) {
            this.previous = previous;
            set(next);
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            set(previous);
        }
    }
}
