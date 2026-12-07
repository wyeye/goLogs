package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.info.BuildProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests of the client auto-configuration and of the property binding. */
class GologAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    GologAutoConfiguration.class, GologInactiveAutoConfiguration.class));

    @AfterEach
    void tearDown() {
        Golog.shutdown(0L);
    }

    @Test
    void staysInactiveWithoutEndpoint() {
        runner.withPropertyValues("golog.api-key=key", "golog.service=svc").run(context -> {
            assertThat(context).doesNotHaveBean(Golog.class);
            assertThat(context).hasSingleBean(GologProperties.class);
            assertThat(context).hasSingleBean(GologInactiveAutoConfiguration.class);
            assertFalse(Golog.isInitialized(), "no client must be initialised");
        });
    }

    @Test
    void staysInactiveWhenDisabled() {
        runner.withPropertyValues("golog.enabled=false", "golog.endpoint=http://127.0.0.1:1",
                "golog.api-key=key", "golog.service=svc").run(context -> {
            assertThat(context).doesNotHaveBean(Golog.class);
            assertFalse(Golog.isInitialized());
        });
    }

    @Test
    void createsClientAndShutdownBean() {
        runner.withPropertyValues("golog.endpoint=http://127.0.0.1:1",
                "golog.api-key=key", "golog.service=svc", "golog.instance=i7").run(context -> {
            assertThat(context).hasSingleBean(Golog.class);
            assertThat(context).hasSingleBean(GologShutdown.class);
            assertThat(context).doesNotHaveBean(GologInactiveAutoConfiguration.class);

            Golog client = context.getBean(Golog.class);
            assertSame(client, Golog.get(), "the bean must be the process-wide client");
            assertEquals("http://127.0.0.1:1", client.config().endpoint());
            assertEquals("key", client.config().apiKey());
            assertEquals("svc", client.config().service());
            assertEquals("i7", client.config().instance());
            assertEquals(5000L, context.getBean(GologShutdown.class).timeoutMillis());
        });
    }

    @Test
    void shutdownTimeoutIsConfigurable() {
        runner.withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                "golog.service=svc", "golog.shutdown-timeout=2s").run(context ->
                assertEquals(2000L, context.getBean(GologShutdown.class).timeoutMillis()));
    }

    @Test
    void bindsEveryCoreOption() {
        runner.withPropertyValues(
                "golog.endpoint=http://127.0.0.1:1/",
                "golog.api-key=key",
                "golog.service=order-svc",
                "golog.instance=pod-1",
                "golog.env=prod",
                "golog.version=1.2.3",
                "golog.host=app-1",
                "golog.min-level=WARN",
                "golog.batch-max-records=42",
                "golog.batch-max-bytes=4096",
                "golog.flush-interval=250ms",
                "golog.queue-size=99",
                "golog.compress=none",
                "golog.timeout=3s",
                "golog.max-retries=2",
                "golog.max-retry-age=30s",
                "golog.trace-sample-ratio=0.25",
                "golog.always-report-error-spans=false",
                "golog.mask-keys=password,token",
                "golog.capture-caller=always",
                "golog.shutdown-hook=false"
        ).run(context -> {
            Golog client = context.getBean(Golog.class);
            assertEquals("http://127.0.0.1:1", client.config().endpoint());
            assertEquals("order-svc", client.config().service());
            assertEquals("pod-1", client.config().instance());
            assertEquals("prod", client.config().env());
            assertEquals("1.2.3", client.config().version());
            assertEquals("app-1", client.config().host());
            assertEquals(Level.WARN, client.config().minLevel());
            assertEquals(42, client.config().batchMaxRecords());
            assertEquals(4096, client.config().batchMaxBytes());
            assertEquals(250L, client.config().flushIntervalMillis());
            assertEquals(99, client.config().queueSize());
            assertEquals(cn.wyeye.golog.Compress.NONE, client.config().compress());
            assertEquals(3000L, client.config().timeoutMillis());
            assertEquals(2, client.config().maxRetries());
            assertEquals(30000L, client.config().maxRetryAgeMillis());
            assertEquals(0.25d, client.config().traceSampleRatio(), 0.0001d);
            assertFalse(client.config().alwaysReportErrorSpans());
            assertEquals(Arrays.asList("password", "token"), client.config().maskKeys());
            assertEquals(cn.wyeye.golog.CallerMode.ALWAYS, client.config().captureCaller());
            assertFalse(client.config().shutdownHook());
        });
    }

    @Test
    void serviceDefaultsToSpringApplicationName() {
        runner.withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                "spring.application.name=billing-svc").run(context -> {
            Golog client = context.getBean(Golog.class);
            assertEquals("billing-svc", client.config().service());
        });
    }

    @Test
    void envDefaultsToFirstActiveProfile() {
        runner.withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                "golog.service=svc", "spring.profiles.active=staging,debug").run(context -> {
            Golog client = context.getBean(Golog.class);
            assertEquals("staging", client.config().env());
        });
    }

    @Test
    void invalidConfigurationFailsFast() {
        runner.withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                "golog.service=svc", "golog.min-level=LOUD").run(context -> {
            assertThat(context).hasFailed();
            Throwable failure = context.getStartupFailure();
            assertNotNull(failure);
            assertTrue(hasCause(failure, IllegalArgumentException.class),
                    "expected an IllegalArgumentException in " + failure);
        });
    }

    @Test
    void sendsRecordsToTheCollector() {
        try (cn.wyeye.golog.internal.FakeCollector collector = BootTestSupport.collector()) {
            runner.withPropertyValues("golog.endpoint=" + collector.endpoint(),
                    "golog.api-key=key", "golog.service=svc", "golog.flush-interval=20ms").run(context -> {
                Golog client = context.getBean(Golog.class);
                client.log(LogEvent.builder().level(Level.INFO).message("hello starter").build());
                BootTestSupport.flush(client);
                assertThat(BootTestSupport.logs(collector, client)).isNotEmpty();
            });
        }
    }

    @Test
    void flushesQueuedRecordsOnContextClose() {
        try (cn.wyeye.golog.internal.FakeCollector collector = BootTestSupport.collector()) {
            runner.withPropertyValues("golog.endpoint=" + collector.endpoint(),
                    "golog.api-key=key", "golog.service=svc",
                    // A huge flush interval: only the graceful shutdown can deliver.
                    "golog.flush-interval=10m", "golog.shutdown-timeout=3s").run(context -> {
                Golog client = context.getBean(Golog.class);
                client.log(LogEvent.builder().level(Level.WARN).message("last words").build());
                assertTrue(BootTestSupport.logsFrom(collector).isEmpty(),
                        "the sender must not have flushed yet");
            });
            // The context is closed here: GologShutdown flushed the queue.
            org.assertj.core.api.Assertions.assertThat(BootTestSupport.logsFrom(collector))
                    .anyMatch(record -> "last words".equals(record.get("msg")));
        }
    }

    @Test
    void activesOnlyWhenEnabledPropertyIsNotFalse() throws Exception {
        ConditionalOnProperty conditional = GologAutoConfiguration.class
                .getAnnotation(ConditionalOnProperty.class);
        assertNotNull(conditional);
        assertEquals("golog", conditional.prefix());
        assertTrue(conditional.matchIfMissing());
        assertEquals(1, conditional.name().length);
        assertEquals("enabled", conditional.name()[0]);
    }

    // --- property conversion ------------------------------------------------

    @Test
    void toConfigUsesSpringDefaults() {
        GologProperties properties = new GologProperties();
        properties.setEndpoint("http://127.0.0.1:9");
        properties.setApiKey("key");

        MockEnvironment environment = new MockEnvironment()
                .withProperty("spring.application.name", "catalog-svc");
        Properties buildInfo = new Properties();
        buildInfo.setProperty("version", "9.9.9");
        buildInfo.setProperty("artifact", "catalog");
        buildInfo.setProperty("name", "catalog");
        buildInfo.setProperty("group", "com.example");
        buildInfo.setProperty("time", "2024-01-01T00:00:00Z");
        BuildProperties buildProperties = new BuildProperties(buildInfo);

        cn.wyeye.golog.GologConfig config = properties.toConfig(environment, buildProperties);
        assertEquals("catalog-svc", config.service());
        assertEquals("9.9.9", config.version());
        assertEquals("", config.env(), "no active profile means an empty environment label");
        assertEquals(Duration.ofSeconds(1).toMillis(), config.flushIntervalMillis());
        assertEquals(GologPropertiesDefaults.EXPECTED_EXCLUDES,
                properties.getWeb().getExcludePaths().size(),
                "the default exclude list is exposed");
    }

    @Test
    void toConfigRejectsAMissingService() {
        GologProperties properties = new GologProperties();
        properties.setEndpoint("http://127.0.0.1:9");
        properties.setApiKey("key");
        assertThrows(IllegalArgumentException.class,
                () -> properties.toConfig(new MockEnvironment(), null));
    }

    @Test
    void explicitEnvironmentAndVersionWin() {
        GologProperties properties = new GologProperties();
        properties.setEndpoint("http://127.0.0.1:9");
        properties.setApiKey("key");
        properties.setService("explicit-svc");
        properties.setEnv("qa");
        properties.setVersion("0.0.1");
        MockEnvironment environment = new MockEnvironment().withProperty("spring.application.name", "other");
        assertEquals("explicit-svc", properties.toConfig(environment, null).service());
        assertEquals("qa", properties.toConfig(environment, null).env());
        assertEquals("0.0.1", properties.toConfig(environment, null).version());
    }

    @Test
    void emptyExcludeListIsExposedAsEmpty() {
        GologProperties properties = new GologProperties();
        properties.getWeb().setExcludePaths(java.util.Collections.<String>emptyList());
        assertTrue(properties.getWeb().getExcludePaths().isEmpty());
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
        Throwable current = failure;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** Expected default exclude path count (kept here so the test is self-documenting). */
    private static final class GologPropertiesDefaults {
        static final int EXPECTED_EXCLUDES =
                cn.wyeye.golog.servlet.jakarta.GologFilter.DEFAULT_EXCLUDE_PATHS.length;
    }
}
