package cn.wyeye.golog.internal;

import java.security.SecureRandom;
import java.util.Locale;

/**
 * Id generation: ULID-style batch ids, W3C trace/span ids and lowercase hex.
 *
 * <p>Ids are random (unpredictable). Batch ids are 26 Crockford base32
 * characters encoding a 48-bit millisecond timestamp plus 80 random bits, so
 * they sort by creation time and are unique enough for the Collector's
 * {@code (app, batch_id)} de-duplication window (docs/protocol.md §5).</p>
 */
public final class Ids {

    private static final char[] CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ".toCharArray();
    private static final char[] LOWER_HEX = "0123456789abcdef".toCharArray();
    private static final SecureRandom RANDOM = new SecureRandom();

    private Ids() {
    }

    /** Generates a new ULID-shaped batch id (26 characters). */
    public static String newBatchId() {
        long millis = System.currentTimeMillis();
        byte[] random = new byte[10];
        RANDOM.nextBytes(random);
        byte[] b = new byte[16];
        b[0] = (byte) (millis >>> 40);
        b[1] = (byte) (millis >>> 32);
        b[2] = (byte) (millis >>> 24);
        b[3] = (byte) (millis >>> 16);
        b[4] = (byte) (millis >>> 8);
        b[5] = (byte) millis;
        System.arraycopy(random, 0, b, 6, 10);
        return encodeCrockford(b);
    }

    /**
     * Encodes 16 bytes as 26 Crockford base32 characters: the 128-bit input is
     * treated as a 130-bit number with two leading zero bits (the ULID layout).
     */
    static String encodeCrockford(byte[] b) {
        char[] out = new char[26];
        for (int c = 0; c < 26; c++) {
            int value = 0;
            for (int k = 0; k < 5; k++) {
                int bit = c * 5 + k - 2;
                int one = 0;
                if (bit >= 0) {
                    one = (b[bit >>> 3] >>> (7 - (bit & 7))) & 1;
                }
                value = (value << 1) | one;
            }
            out[c] = CROCKFORD[value];
        }
        return new String(out);
    }

    /** Random, non-zero 128-bit trace id as 32 lowercase hex characters. */
    public static String newTraceId() {
        return hex(randomNonZero(16));
    }

    /** Random, non-zero 64-bit span id as 16 lowercase hex characters. */
    public static String newSpanId() {
        return hex(randomNonZero(8));
    }

    private static byte[] randomNonZero(int bytes) {
        byte[] b = new byte[bytes];
        while (true) {
            RANDOM.nextBytes(b);
            for (byte value : b) {
                if (value != 0) {
                    return b;
                }
            }
        }
    }

    /** Lowercase hex encoding of {@code bytes}. */
    public static String hex(byte[] bytes) {
        char[] out = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int b = bytes[i] & 0xFF;
            out[i * 2] = LOWER_HEX[b >>> 4];
            out[i * 2 + 1] = LOWER_HEX[b & 0x0F];
        }
        return new String(out);
    }

    /** Normalizes a hex id to lowercase, or returns {@code null} if malformed. */
    public static String normalizeHex(String id, int length) {
        if (id == null) {
            return null;
        }
        String s = id.trim();
        if (s.length() != length) {
            return null;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean hexChar = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
                    || (c >= 'A' && c <= 'F');
            if (!hexChar) {
                return null;
            }
        }
        return s.toLowerCase(Locale.ROOT);
    }
}
