package cn.wyeye.golog;

import java.io.PrintWriter;
import java.io.StringWriter;

/**
 * The protocol {@code error} object of a log record (docs/protocol.md §2.2):
 * {@code type}, {@code message} and {@code stack}. All three are optional but
 * at least one must be non-empty for the object to be sent.
 */
public final class ErrorInfo {

    /** Protocol limit for {@code error.stack} (32 KiB). */
    public static final int MAX_STACK_BYTES = Limits.MAX_STACK_BYTES;

    private final String type;
    private final String message;
    private final String stack;

    /**
     * Creates an error object; {@code stack} is truncated to 32 KiB.
     *
     * @param type    error class/type name, e.g. {@code java.sql.SQLTimeoutException}
     * @param message error message
     * @param stack   stack trace text (cause chain included)
     */
    public ErrorInfo(String type, String message, String stack) {
        this.type = type;
        this.message = message;
        this.stack = Limits.truncateUtf8(stack, MAX_STACK_BYTES);
    }

    /** Error class/type name, or {@code null}. */
    public String type() {
        return type;
    }

    /** Error message, or {@code null}. */
    public String message() {
        return message;
    }

    /** Stack trace text (cause chain included), or {@code null}. */
    public String stack() {
        return stack;
    }

    /** True when at least one component is set (the object would be sent). */
    public boolean isEmpty() {
        return (type == null || type.isEmpty())
                && (message == null || message.isEmpty())
                && (stack == null || stack.isEmpty());
    }

    /**
     * Builds the protocol error object from a {@link Throwable}. The stack
     * trace is rendered by {@link Throwable#printStackTrace(PrintWriter)} so
     * the cause chain and suppressed exceptions are included, and is truncated
     * to 32 KiB.
     */
    public static ErrorInfo fromThrowable(Throwable t) {
        if (t == null) {
            return null;
        }
        StringWriter sw = new StringWriter(1024);
        PrintWriter pw = new PrintWriter(sw);
        try {
            t.printStackTrace(pw);
            pw.flush();
        } finally {
            pw.close();
        }
        return new ErrorInfo(t.getClass().getName(), t.getMessage(),
                Limits.truncateUtf8(sw.toString(), MAX_STACK_BYTES));
    }

    @Override
    public String toString() {
        return "ErrorInfo{type=" + type + ", message=" + message + '}';
    }
}
