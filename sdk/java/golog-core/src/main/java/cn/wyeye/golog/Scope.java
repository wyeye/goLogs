package cn.wyeye.golog;

/**
 * A closable scope that restores the previous tracing context when
 * {@link #close()} is called. Intended for try-with-resources:
 *
 * <pre>{@code
 * try (Scope ignored = span.makeCurrent()) {
 *     // logs here carry span's trace_id / span_id
 * }
 * }</pre>
 *
 * <p>{@link #close()} never throws and is idempotent.</p>
 */
public interface Scope extends AutoCloseable {

    /** Restores the previous context. Safe to call more than once. */
    @Override
    void close();
}
