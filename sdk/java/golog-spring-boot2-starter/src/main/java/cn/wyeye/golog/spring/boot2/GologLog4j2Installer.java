package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.log4j2.GologAppender;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.AbstractConfiguration;
import org.apache.logging.log4j.core.config.Configuration;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;

/**
 * Attaches the Log4j2 {@link GologAppender} to the root logger at the earliest
 * possible moment of the bean lifecycle (docs/sdk-design.md §3).
 *
 * <p>The appender is built programmatically ({@code GologAppender.newBuilder()})
 * and added to the active {@link LoggerContext}'s configuration; it mirrors
 * {@code trace_id}/{@code span_id} into the Log4j2 {@code ThreadContext},
 * reuses the starter's client and is removed on shutdown.</p>
 *
 * <p>Log4j2 is only instrumented when it really is the logging backend: if the
 * Log4j2 API is routed to another backend (the usual Boot setup with logback
 * plus {@code log4j-to-slf4j}), {@code LogManager.getContext(false)} is not a
 * core {@link LoggerContext} and the installer is a no-op. For the earliest
 * startup log statements declare the appender in {@code log4j2-spring.xml}.</p>
 */
public class GologLog4j2Installer implements InitializingBean, DisposableBean {

    /** Appender name used in the Log4j2 configuration. */
    public static final String APPENDER_NAME = "GOLOG";

    private final Golog client;
    private final boolean enabled;
    private final boolean force;

    private LoggerContext context;
    private GologAppender appender;

    /**
     * Creates the installer; whether Log4j2 is the active backend is detected at
     * start time.
     *
     * @param client the client to log to
     */
    public GologLog4j2Installer(Golog client) {
        this(client, true, false);
    }

    /**
     * Creates the installer.
     *
     * @param client  the client to log to
     * @param enabled whether programmatic attachment is enabled
     * @param force   attach even when Log4j2 is not the active backend (tests,
     *                applications that log through Log4j2 directly)
     */
    GologLog4j2Installer(Golog client, boolean enabled, boolean force) {
        this.client = client;
        this.enabled = enabled;
        this.force = force;
    }

    @Override
    public void afterPropertiesSet() {
        if (!enabled || client == null) {
            return;
        }
        try {
            if (!force && !isLog4jActive()) {
                return;
            }
            Object contextObject = LogManager.getContext(false);
            if (!(contextObject instanceof LoggerContext)) {
                // Another binding (typically log4j-to-slf4j) owns the Log4j2 API:
                // its configuration must not be touched.
                return;
            }
            install((LoggerContext) contextObject);
        } catch (Throwable ignored) {
            // Best effort: never break logging (or the application) here.
        }
    }

    /** Attaches the appender to an explicit Log4j2 context (also used by tests). */
    void install(LoggerContext ctx) {
        if (ctx == null || appender != null) {
            return;
        }
        Configuration configuration = ctx.getConfiguration();
        if (hasGologAppender(configuration)) {
            // Declared in log4j2.xml already: a second GOLOG appender would
            // report every record twice.
            return;
        }
        GologAppender.Builder builder = GologAppender.newBuilder().setName(APPENDER_NAME);
        GologConfig config = client.config();
        if (config != null) {
            builder.setEndpoint(config.endpoint())
                    .setApiKey(config.apiKey())
                    .setService(config.service())
                    .setInstance(config.instance())
                    .setEnv(config.env())
                    .setVersion(config.version())
                    .setMinLevel(config.minLevel() == null ? null : config.minLevel().name())
                    .setMaskKeys(join(config.maskKeys()))
                    .setCaptureCaller(config.captureCaller() == null ? null
                            : config.captureCaller().name().toLowerCase(java.util.Locale.ROOT))
                    .setCompress(config.compress() == null ? null
                            : config.compress().name().toLowerCase(java.util.Locale.ROOT))
                    .setTraceSampleRatio(config.traceSampleRatio())
                    .setAlwaysReportErrorSpans(config.alwaysReportErrorSpans())
                    .setEnabled(config.enabled());
        }
        GologAppender candidate = builder.build();
        candidate.start();
        if (!candidate.isStarted()) {
            candidate.stop();
            return;
        }
        configuration.addAppender(candidate);
        configuration.getRootLogger().addAppender(candidate, Level.ALL, null);
        ctx.updateLoggers();
        this.context = ctx;
        this.appender = candidate;
    }

    @Override
    public void destroy() {
        GologAppender target = appender;
        LoggerContext ctx = context;
        appender = null;
        context = null;
        if (target == null || ctx == null) {
            return;
        }
        try {
            Configuration configuration = ctx.getConfiguration();
            configuration.getRootLogger().removeAppender(APPENDER_NAME);
            if (configuration instanceof AbstractConfiguration) {
                ((AbstractConfiguration) configuration).removeAppender(APPENDER_NAME);
            }
            ctx.updateLoggers();
        } catch (Throwable ignored) {
            // ignore
        }
        try {
            target.stop();
        } catch (Throwable ignored) {
            // ignore
        }
    }

    /** The attached appender, or {@code null} when Log4j2 is not instrumented. */
    public GologAppender appender() {
        return appender;
    }

    private static boolean hasGologAppender(Configuration configuration) {
        if (configuration == null || configuration.getRootLogger() == null) {
            return false;
        }
        java.util.Map<String, org.apache.logging.log4j.core.Appender> appenders =
                configuration.getRootLogger().getAppenders();
        if (appenders == null) {
            return false;
        }
        for (org.apache.logging.log4j.core.Appender appender : appenders.values()) {
            if (appender instanceof GologAppender || APPENDER_NAME.equals(appender.getName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isLog4jActive() {
        try {
            Class<?> factory = org.slf4j.LoggerFactory.getILoggerFactory().getClass();
            String name = factory.getName();
            return name.startsWith("org.apache.logging.log4j") || name.contains("Log4j");
        } catch (Throwable t) {
            return false;
        }
    }

    private static String join(java.util.List<String> values) {
        if (values == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        for (String value : values) {
            if (value == null || value.trim().isEmpty()) {
                continue;
            }
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(value.trim());
        }
        return sb.toString();
    }
}
