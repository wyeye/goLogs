package cn.wyeye.golog.spring.boot2;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import cn.wyeye.golog.Golog;
import cn.wyeye.golog.internal.FakeCollector;
import cn.wyeye.golog.logback.GologAppender;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.DefaultConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Appenders must not be attached twice and must reuse an initialised client. */
class GologLoggingInstallerTest {

    @AfterEach
    void tearDown() {
        Golog.shutdown(0L);
        System.clearProperty("golog.queue-size");
    }

    @Test
    void logbackInstallerSkipsWhenTheRootAlreadyHasGolog() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        GologAppender declared = new GologAppender();
        declared.setName("GOLOG");
        declared.setContext(context);
        root.addAppender(declared);
        try (FakeCollector collector = BootTestSupport.collector()) {
            Golog client = BootTestSupport.client(collector);
            GologLogbackInstaller installer = new GologLogbackInstaller(client, true);
            installer.afterPropertiesSet();
            assertNull(installer.appender(), "an existing GOLOG appender must not be duplicated");
            assertSame(declared, root.getAppender("GOLOG"));
            assertFalse(declared.isStarted());
            installer.destroy();
        } finally {
            root.detachAppender(declared);
            declared.stop();
        }
    }

    @Test
    void logbackInstallerWithAValidClientIgnoresMalformedUnrelatedEnv() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        GologLogbackInstaller installer = null;
        try (FakeCollector collector = BootTestSupport.collector()) {
            Golog client = BootTestSupport.client(collector);
            System.setProperty("golog.queue-size", "not-a-number");
            installer = new GologLogbackInstaller(client, true);
            installer.afterPropertiesSet();
            assertNotNull(installer.appender(), "the valid client must still be instrumented");
            assertTrue(installer.appender().isStarted());
            assertTrue(isAttached(root, installer.appender()));
        } finally {
            System.clearProperty("golog.queue-size");
            if (installer != null) {
                installer.destroy();
            }
        }
    }

    @Test
    void log4j2InstallerSkipsWhenTheRootAlreadyHasGolog() {
        org.apache.logging.log4j.core.LoggerContext context =
                new org.apache.logging.log4j.core.LoggerContext("golog-dup-test");
        context.start(new DefaultConfiguration());
        org.apache.logging.log4j.core.Appender declared =
                org.apache.logging.log4j.core.appender.ConsoleAppender.newBuilder()
                        .setName("GOLOG").build();
        org.apache.logging.log4j.core.config.Configuration configuration =
                context.getConfiguration();
        configuration.addAppender(declared);
        configuration.getRootLogger().addAppender(declared, Level.ALL, null);
        context.updateLoggers();
        try (FakeCollector collector = BootTestSupport.collector()) {
            Golog client = BootTestSupport.client(collector);
            GologLog4j2Installer installer = new GologLog4j2Installer(client, true, true);
            installer.install(context);
            assertNull(installer.appender(), "an existing GOLOG appender must not be duplicated");
            assertSame(declared, configuration.getAppenders().get("GOLOG"));
            installer.destroy();
        } finally {
            context.close();
        }
    }

    @Test
    void log4j2InstallerWithAValidClientIgnoresMalformedUnrelatedEnv() {
        org.apache.logging.log4j.core.LoggerContext context =
                new org.apache.logging.log4j.core.LoggerContext("golog-env-test");
        context.start(new DefaultConfiguration());
        GologLog4j2Installer installer = null;
        try (FakeCollector collector = BootTestSupport.collector()) {
            Golog client = BootTestSupport.client(collector);
            System.setProperty("golog.queue-size", "not-a-number");
            installer = new GologLog4j2Installer(client, true, true);
            installer.install(context);
            assertNotNull(installer.appender());
            assertTrue(installer.appender().isStarted());
        } finally {
            System.clearProperty("golog.queue-size");
            if (installer != null) {
                installer.destroy();
            }
            context.close();
        }
    }

    private static boolean isAttached(Logger logger, GologAppender appender) {
        java.util.Iterator<ch.qos.logback.core.Appender<ch.qos.logback.classic.spi.ILoggingEvent>> it =
                logger.iteratorForAppenders();
        while (it.hasNext()) {
            if (it.next() == appender) {
                return true;
            }
        }
        return false;
    }
}
