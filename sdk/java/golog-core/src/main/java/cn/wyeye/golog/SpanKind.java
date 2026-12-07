package cn.wyeye.golog;

/** Span kind of the goLogs protocol (docs/protocol.md §3). */
public enum SpanKind {

    /** In-process operation (default). */
    INTERNAL,
    /** Server side of an inbound call. */
    SERVER,
    /** Client side of an outbound call. */
    CLIENT,
    /** Message producer. */
    PRODUCER,
    /** Message consumer. */
    CONSUMER
}
