package cn.wyeye.golog;

/** Span status of the goLogs protocol (docs/protocol.md §3). */
public enum SpanStatus {

    /** No explicit status (default, omitted on the wire). */
    UNSET,
    /** The operation succeeded. */
    OK,
    /** The operation failed. */
    ERROR
}
