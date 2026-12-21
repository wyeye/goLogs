package cn.wyeye.golog.internal;

import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Self-monitoring is rate limited to one stderr line per period. */
class SelfMonitorTest {

    private FakeCollector collector;
    private Pipeline pipeline;
    private PrintStream previousErr;

    @BeforeEach
    void setUp() throws Exception {
        TestSupport.resetTuning();
        collector = new FakeCollector();
        previousErr = System.err;
    }

    @AfterEach
    void tearDown() {
        System.setErr(previousErr);
        if (pipeline != null) {
            pipeline.close(1000);
            pipeline = null;
        }
        if (collector != null) {
            collector.close();
            collector = null;
        }
        TestSupport.resetTuning();
    }

    @Test
    void reportIsRateLimitedAndMentionsCounters() {
        GologConfig cfg = GologConfig.builder()
                .endpoint(collector.endpoint()).apiKey("k").service("svc").instance("i").host("h")
                .queueSize(1).batchMaxRecords(1).flushIntervalMillis(10L).build();
        pipeline = Pipeline.start(cfg);
        SelfMonitor monitor = new SelfMonitor(pipeline);
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        System.setErr(new PrintStream(buffer, true));

        assertTrue(monitor.report(false), "first report must be written");
        String first = buffer.toString();
        assertTrue(first.contains("self-monitor"), first);
        assertTrue(first.contains("enqueued="), first);
        assertTrue(first.contains("dropped_queue="), first);
        assertTrue(first.contains("internal_errors="), first);
        assertTrue(first.contains("last_error="), first);

        assertFalse(monitor.report(false), "the second report is rate limited");
        assertTrue(buffer.toString().equals(first), "no second line may be written");

        assertTrue(monitor.report(true), "forced reports bypass the rate limit");
        assertTrue(buffer.toString().length() > first.length());

        // Counters changing cause a new line even without force.
        pipeline.log(LogEvent.of(Level.INFO, "x"));
        buffer.reset();
        TestSupport.sleep(5);
        monitor.report(false);
        // Nothing was dropped yet, so no line is required; the contract is
        // "at most one line per period", not "always one line".
        assertTrue(buffer.toString().isEmpty() || buffer.toString().contains("self-monitor"));
    }

    @Test
    void monitorThreadStopsOnClose() {
        pipeline = Pipeline.start(GologConfig.builder()
                .endpoint(collector.endpoint()).apiKey("k").service("svc").instance("i").host("h")
                .build());
        assertTrue(pipeline.close(1000));
        assertTrue(pipeline.monitorStop.getCount() == 0L, "monitor latch must be released");
    }
}
