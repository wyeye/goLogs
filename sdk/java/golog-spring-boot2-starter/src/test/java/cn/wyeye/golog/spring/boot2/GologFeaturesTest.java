package cn.wyeye.golog.spring.boot2;

import ch.qos.logback.classic.LoggerContext;
import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Level;
import cn.wyeye.golog.LogEvent;
import cn.wyeye.golog.Scope;
import cn.wyeye.golog.Span;
import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.internal.FakeCollector;
import cn.wyeye.golog.logback.GologAppender;
import cn.wyeye.golog.spring.Traced;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests of the {@code @Traced} aspect, async propagation, actuator endpoint and appender wiring. */
class GologFeaturesTest {

    private final ApplicationContextRunner baseRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(GologAutoConfiguration.class))
            .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                    "golog.service=svc");

    @AfterEach
    void tearDown() {
        Golog.shutdown(0L);
    }

    // --- @Traced ------------------------------------------------------------

    @Test
    void tracedCreatesASpanAndKeepsTheResult() {
        try (FakeCollector collector = BootTestSupport.collector()) {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(
                            GologAutoConfiguration.class, GologAopAutoConfiguration.class))
                    .withPropertyValues(endpointProperties(collector))
                    .withUserConfiguration(AopConfig.class)
                    .run(context -> {
                        TracedService service = context.getBean(TracedService.class);
                        assertEquals("ok:42", service.work(42));

                        Map<String, Object> span = BootTestSupport.onlySpan(collector,
                                context.getBean(Golog.class));
                        assertEquals("service.work", span.get("name"));
                        assertNull(span.get("status"));
                    });
        }
    }

    @Test
    void tracedRecordsExceptionsAndRethrows() {
        try (FakeCollector collector = BootTestSupport.collector()) {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(
                            GologAutoConfiguration.class, GologAopAutoConfiguration.class))
                    .withPropertyValues(endpointProperties(collector))
                    .withUserConfiguration(AopConfig.class)
                    .run(context -> {
                        TracedService service = context.getBean(TracedService.class);
                        assertThrows(IllegalStateException.class, service::fail);

                        Map<String, Object> span = BootTestSupport.onlySpan(collector,
                                context.getBean(Golog.class));
                        assertEquals("service.fail", span.get("name"));
                        assertEquals("ERROR", span.get("status"));
                        assertEquals("java.lang.IllegalStateException",
                                BootTestSupport.attrs(span).get("error.type"));
                    });
        }
    }

    @Test
    void tracedKeepsTheSpanOpenForACompletableFuture() {
        try (FakeCollector collector = BootTestSupport.collector()) {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(
                            GologAutoConfiguration.class, GologAopAutoConfiguration.class))
                    .withPropertyValues(endpointProperties(collector))
                    .withUserConfiguration(AopConfig.class)
                    .run(context -> {
                        Golog client = context.getBean(Golog.class);
                        TracedService service = context.getBean(TracedService.class);
                        CompletableFuture<String> pending = service.async();
                        assertTrue(BootTestSupport.spans(collector, client).isEmpty(),
                                "the span must stay open until the future completes");
                        pending.complete("done");
                        Map<String, Object> span = BootTestSupport.onlySpan(collector, client);
                        assertEquals("service.async", span.get("name"));
                    });
        }
    }

    @Test
    void tracedAspectUsesTheDefaultName() {
        try (FakeCollector collector = BootTestSupport.collector()) {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(
                            GologAutoConfiguration.class, GologAopAutoConfiguration.class))
                    .withPropertyValues(endpointProperties(collector))
                    .withUserConfiguration(AopConfig.class)
                    .run(context -> {
                        context.getBean(TracedService.class).defaultName();
                        Map<String, Object> span = BootTestSupport.onlySpan(collector,
                                context.getBean(Golog.class));
                        assertTrue(String.valueOf(span.get("name")).endsWith(".defaultName"),
                                "expected the class.method default name, got " + span.get("name"));
                    });
        }
    }

    @Test
    void aspectIsRegisteredWhenAspectJIsPresent() {
        // AspectJ is on the test classpath; the aspect bean exists exactly when
        // the class condition matches.
        baseRunner.withConfiguration(AutoConfigurations.of(GologAopAutoConfiguration.class))
                .run(context -> assertThat(context).hasSingleBean(TracedAspect.class));
    }

    // --- async propagation --------------------------------------------------

    @Test
    void taskDecoratorCarriesTheContextIntoTheWorkerThread() throws Exception {
        GologTaskDecorator decorator = new GologTaskDecorator();
        final AtomicReference<TraceContext> captured = new AtomicReference<TraceContext>();
        final AtomicReference<TraceContext> parent = new AtomicReference<TraceContext>();
        try (FakeCollector collector = BootTestSupport.collector()) {
            Golog client = BootTestSupport.client(collector);
            try {
                Span span = client.tracer().startSpan("async-parent");
                Runnable wrapped;
                try (Scope ignored = span.makeCurrent()) {
                    parent.set(span.context());
                    wrapped = decorator.decorate(() -> captured.set(TraceContextHolder.current()));
                } finally {
                    span.end();
                }
                Thread worker = new Thread(wrapped, "golog-test-worker");
                worker.start();
                worker.join(5000L);
            } finally {
                client.close(1000L);
            }
        }
        assertEquals(parent.get(), captured.get());
        assertNull(TraceContextHolder.current(), "the submitting thread context is untouched");
    }

    @Test
    void taskDecoratorRestoresTheWorkerContext() throws Exception {
        GologTaskDecorator decorator = new GologTaskDecorator();
        final AtomicReference<TraceContext> after = new AtomicReference<TraceContext>();
        final AtomicReference<TraceContext> before = new AtomicReference<TraceContext>();
        Runnable task = decorator.decorate(() -> {
            // the task itself does nothing
        });
        Thread worker = new Thread(() -> {
            try (Scope ignored = TraceContextHolder.attach(
                    new TraceContext("11111111111111111111111111111111",
                            "2222222222222222", true))) {
                before.set(TraceContextHolder.current());
            }
            task.run();
            after.set(TraceContextHolder.current());
        }, "golog-test-worker-2");
        worker.start();
        worker.join(5000L);
        assertNotNull(before.get());
        assertNull(after.get(), "the captured (null) context must be restored");
        assertNotEquals(before.get(), after.get());
    }

    // --- actuator -----------------------------------------------------------

    @Test
    void endpointExposesTheCounters() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        GologAutoConfiguration.class, GologEndpointAutoConfiguration.class))
                .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                        "golog.service=svc", "golog.instance=i3")
                .run(context -> {
                    assertThat(context).hasSingleBean(GologEndpoint.class);
                    context.getBean(Golog.class).log(LogEvent.of(Level.INFO, "counted"));
                    Map<String, Object> stats = context.getBean(GologEndpoint.class).stats();
                    assertEquals("svc", stats.get("service"));
                    assertEquals("i3", stats.get("instance"));
                    assertEquals(Boolean.TRUE, stats.get("enabled"));
                    assertTrue(((Long) stats.get("enqueued")) >= 1L, "enqueued must be counted");
                    assertNotNull(stats.get("dropped_queue"));
                    assertNotNull(stats.get("sent_batches"));
                    assertNotNull(stats.get("retry_count"));
                    assertNotNull(stats.get("last_error"));
                });
    }

    // --- logging integration ------------------------------------------------

    @Test
    void logbackAppenderIsAttachedAndDetached() {
        LoggerContext loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
        ch.qos.logback.classic.Logger root =
                loggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        try (FakeCollector collector = BootTestSupport.collector()) {
            final java.util.concurrent.atomic.AtomicReference<GologAppender> attached =
                    new java.util.concurrent.atomic.AtomicReference<GologAppender>();
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(
                            GologAutoConfiguration.class, GologLogbackAutoConfiguration.class))
                    .withPropertyValues(endpointProperties(collector))
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(GologLogbackInstaller.class);
                        GologAppender appender = ctx.getBean(GologLogbackInstaller.class).appender();
                        assertNotNull(appender, "the logback appender must be attached");
                        attached.set(appender);
                        assertTrue(isAttached(root, appender), "the appender must be on the root logger");

                        Golog client = ctx.getBean(Golog.class);
                        Span span = client.tracer().startSpan("log-parent");
                        try (Scope ignored = span.makeCurrent()) {
                            LoggerFactory.getLogger("itest.Logging").warn("inside a span");
                        } finally {
                            span.end();
                        }
                        Map<String, Object> record = null;
                        for (Map<String, Object> candidate : BootTestSupport.logs(collector, client)) {
                            if ("inside a span".equals(candidate.get("msg"))) {
                                record = candidate;
                            }
                        }
                        assertNotNull(record, "the log record must reach the collector");
                        assertEquals(span.traceId(), record.get("trace_id"));
                        assertEquals(span.spanId(), record.get("span_id"));
                    });
            // Context closed: the appender must be detached again.
            assertFalse(isAttached(root, attached.get()), "the appender must be detached on shutdown");
        }
    }

    /** True when {@code appender} is attached to {@code logger} (identity based). */
    private static boolean isAttached(ch.qos.logback.classic.Logger logger, GologAppender appender) {
        if (appender == null || logger == null) {
            return false;
        }
        java.util.Iterator<ch.qos.logback.core.Appender<ch.qos.logback.classic.spi.ILoggingEvent>> it =
                logger.iteratorForAppenders();
        while (it.hasNext()) {
            if (it.next() == appender) {
                return true;
            }
        }
        return false;
    }

    @Test
    void log4j2AppenderIsAttachedAndDetached() {
        try (FakeCollector collector = BootTestSupport.collector()) {
            Golog client = BootTestSupport.client(collector);
            // A private Log4j2 context: Boot's test classpath routes the Log4j2 API
            // to SLF4J (log4j-to-slf4j), so the global context is not a core one.
            org.apache.logging.log4j.core.LoggerContext log4jContext =
                    new org.apache.logging.log4j.core.LoggerContext("golog-itest");
            log4jContext.start(new org.apache.logging.log4j.core.config.DefaultConfiguration());
            GologLog4j2Installer installer = new GologLog4j2Installer(client, true, true);
            try {
                installer.install(log4jContext);
                assertNotNull(installer.appender(), "the log4j2 appender must be attached");
                assertTrue(log4jContext.getConfiguration().getAppenders().containsKey("GOLOG"));
            } finally {
                installer.destroy();
            }
            assertFalse(log4jContext.getConfiguration().getAppenders().containsKey("GOLOG"),
                    "the log4j2 appender must be removed on shutdown");
            log4jContext.close();
            client.close(1000L);
        }
    }

    private static String[] endpointProperties(FakeCollector collector) {
        return new String[]{
                "golog.endpoint=" + collector.endpoint(),
                "golog.api-key=key",
                "golog.service=svc",
                "golog.flush-interval=20ms",
        };
    }

    /** AOP test configuration. */
    @Configuration(proxyBeanMethods = false)
    @EnableAspectJAutoProxy(proxyTargetClass = true)
    static class AopConfig {

        @Bean
        TracedService tracedService() {
            return new TracedService();
        }
    }

    /** Bean with {@code @Traced} methods. */
    static class TracedService {

        private CompletableFuture<String> pending;

        @Traced("service.work")
        public String work(int value) {
            return "ok:" + value;
        }

        @Traced(name = "service.fail")
        public void fail() {
            throw new IllegalStateException("failure");
        }

        @Traced("service.async")
        public CompletableFuture<String> async() {
            pending = new CompletableFuture<String>();
            return pending;
        }

        @Traced
        public void defaultName() {
            // no-op
        }
    }
}
