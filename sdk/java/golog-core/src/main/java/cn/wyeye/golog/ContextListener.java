package cn.wyeye.golog;

/**
 * Listener notified whenever the {@linkplain TraceContextHolder current
 * tracing context} of a thread changes.
 *
 * <p>It exists so that logging integrations can mirror {@code trace_id} and
 * {@code span_id} into the framework's own context (logback {@code MDC},
 * log4j2 {@code ThreadContext}). Listeners are called on the thread that
 * changed the context and must be fast; a listener that throws is ignored and
 * never breaks logging.</p>
 */
public interface ContextListener {

    /**
     * Called after the context of the current thread changed.
     *
     * @param previous the context before the change, {@code null} if none
     * @param current  the new context, {@code null} when the context was cleared
     */
    void onContextChange(TraceContext previous, TraceContext current);
}
