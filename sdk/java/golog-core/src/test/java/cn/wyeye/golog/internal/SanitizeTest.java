package cn.wyeye.golog.internal;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link Sanitize}: URL credentials are dropped and the scan stays linear. */
class SanitizeTest {

    @Test
    void stripsQueryFragmentAndUserinfoPassword() {
        String message = "GET http://user:hunter2@h:8080/p?token=SECRET#frag failed; "
                + "retry /p?token=SECRET failed";
        assertEquals("GET http://user@h:8080/p failed; retry /p failed",
                Sanitize.message(message));
        assertEquals("boom", Sanitize.message("boom"));
        assertEquals("a/b?not-a-url", Sanitize.message("a/b?not-a-url"));
        assertNull(Sanitize.message(null));
        assertEquals("", Sanitize.message(""));
    }

    @Test
    void longWordRunsAreScannedLinearly() {
        StringBuilder sb = new StringBuilder(256 * 1024);
        for (int i = 0; i < 256 * 1024; i++) {
            sb.append('a');
        }
        long started = System.nanoTime();
        String clean = Sanitize.message(sb.toString());
        long elapsedMillis = (System.nanoTime() - started) / 1_000_000L;
        assertTrue(elapsedMillis < 1000L,
                "sanitizing a 256k word run took " + elapsedMillis + " ms");
        assertEquals(8192, clean.length(), "input is bounded before the scan");
    }

    @Test
    void inputPastTheBoundIsDroppedSoNoCredentialLeaks() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 8192 - 5; i++) {
            sb.append('x');
        }
        sb.append(" http://h/p?token=SECRET");
        String clean = Sanitize.message(sb.toString());
        assertFalse(clean.contains("SECRET"), clean);
        assertTrue(clean.length() <= 8192, "bounded output, length " + clean.length());
    }
}
