package cn.wyeye.golog.internal;

import cn.wyeye.golog.ErrorInfo;
import cn.wyeye.golog.Level;

import java.util.List;

/**
 * SDK-internal canonical form of one log record before JSON encoding. Its
 * shape mirrors the {@code records} form of the conformance vectors, which is
 * why the encoder can be driven directly by tests.
 */
public final class WireLog {

    /** Event time, UTC epoch microseconds. */
    public long tsUs;
    /** Severity, never {@code null}. */
    public Level level = Level.INFO;
    /** Log body, may be empty. */
    public String msg = "";
    /** 32 char lowercase hex trace id, or {@code null}. */
    public String traceId;
    /** 16 char lowercase hex span id, or {@code null}. */
    public String spanId;
    /** Logger name, or {@code null}. */
    public String logger;
    /** Thread name, or {@code null}. */
    public String thread;
    /** Caller, or {@code null}. */
    public String caller;
    /** Final fields (masked/limited), or {@code null}. */
    public List<Field> fields;
    /** Structured error, or {@code null}. */
    public ErrorInfo error;
}
