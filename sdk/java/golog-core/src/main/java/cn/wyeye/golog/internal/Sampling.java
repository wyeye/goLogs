package cn.wyeye.golog.internal;

import cn.wyeye.golog.TraceContext;

/** Deterministic head sampling (docs/protocol.md §7). */
public final class Sampling {

    private Sampling() {
    }

    /**
     * Decides root sampling deterministically from the trace id so every
     * service seeing the same trace id makes the same decision.
     *
     * @param traceId 32 lowercase hex characters
     * @param ratio   sampling ratio in {@code [0,1]}
     */
    public static boolean sample(String traceId, double ratio) {
        if (ratio >= 1.0d) {
            return true;
        }
        if (ratio <= 0.0d) {
            return false;
        }
        if (traceId == null || traceId.length() < 16) {
            return true;
        }
        try {
            long value = Long.parseUnsignedLong(traceId.substring(0, 16), 16);
            return (value >>> 1) < (long) (ratio * 9.223372036854775808E18);
        } catch (NumberFormatException e) {
            return true;
        }
    }

    /** Convenience overload for a context's trace id. */
    public static boolean sample(TraceContext ctx, double ratio) {
        return ctx != null && sample(ctx.traceId(), ratio);
    }
}
