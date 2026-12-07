package cn.wyeye.golog.internal;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Sender clock edge cases (System.nanoTime() may be negative). */
class SenderTest {

    @Test
    void pauseUsesAnExplicitFlagNotAZeroSentinel() {
        long base = Long.MIN_VALUE;
        assertTrue(Sender.pauseActive(true, base, base + 1_000_000L),
                "a pause must be active even when nanoTime is negative");
        assertFalse(Sender.pauseActive(true, base + 2_000_000L, base + 1_000_000L));
        assertFalse(Sender.pauseActive(false, base, base + 1_000_000L));
    }
}
