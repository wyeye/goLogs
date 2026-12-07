package cn.wyeye.golog.internal;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;

/** Shared helpers for the SDK test suite. */
public final class TestSupport {

    private TestSupport() {
    }

    /** Restores tunables and shuts down any registered client. */
    public static void resetTuning() {
        Tuning.reset();
    }

    /**
     * Locates {@code sdk/testdata/protocol/serialization.json} by walking up
     * from {@code user.dir} (the module directory under Maven).
     */
    public static File conformanceFile() {
        File dir = new File(System.getProperty("user.dir", ".")).getAbsoluteFile();
        while (dir != null) {
            File candidate = new File(dir, "sdk/testdata/protocol/serialization.json");
            if (candidate.isFile()) {
                return candidate;
            }
            dir = dir.getParentFile();
        }
        throw new IllegalStateException("conformance vectors not found from user.dir="
                + System.getProperty("user.dir"));
    }

    /** Reads a file as UTF-8 text. */
    public static String readFile(File file) throws IOException {
        try (InputStream in = new FileInputStream(file)) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int n;
            while ((n = in.read(buf)) > 0) {
                out.write(buf, 0, n);
            }
            return new String(out.toByteArray(), Encoder.UTF_8);
        }
    }

    /** Sleeps without checked exceptions. */
    public static void sleep(long millis) {
        try {
            Thread.sleep(Math.max(0L, millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
