package cn.wyeye.golog.internal;

import cn.wyeye.golog.Level;

/** Sink for finished spans; implemented by the pipeline, may be {@code null}. */
public interface SpanSink {

    /** Encodes and enqueues one finished span. */
    void submitSpan(WireSpan span, Level level);

    /** Head sampling ratio for root spans. */
    double traceSampleRatio();

    /** Whether unsampled ERROR spans are reported anyway. */
    boolean alwaysReportErrorSpans();

    /** Field names to mask in span attributes. */
    java.util.List<String> maskKeys();

    /** Whether the sink currently accepts spans. */
    boolean accepting();
}
