package cn.wyeye.golog.spring.boot3;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import cn.wyeye.golog.logback.GologAppender;
import org.slf4j.ILoggerFactory;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;

/**
 * Attaches a {@link GologAppender} to the logback root logger at the earliest
 * possible moment of the bean lifecycle (docs/sdk-design.md §3).
 *
 * <p>The appender <em>reuses</em> the starter's {@link Golog} client (it detects
 * that {@link Golog#isInitialized()} and does not initialise a second client)
 * and registers its {@code ContextListener}, so {@code trace_id}/{@code span_id}
 * appear in {@code MDC} and {@code %X{trace_id}} works in the application's
 * pattern. It is detached and stopped on context shutdown; the client itself is
 * closed by {@link GologShutdown}.</p>
 *
 * <p>Log statements emitted <em>before</em> this bean is created (early
 * {@code ApplicationContext} initialisation, {@code ApplicationEnvironmentPreparedEvent})
 * cannot be captured programmatically — declare the appender in
 * {@code logback-spring.xml} for those (see {@code sdk/java/README.md}).</p>
 */
public class GologLogbackInstaller implements InitializingBean, DisposableBean {

    private static final String APPENDER_NAME = "GOLOG";

    private final Golog client;
    private final boolean enabled;

    private Logger rootLogger;
    private GologAppender appender;

    /**
     * Creates the installer.
     *
     * @param client  the client to log to
     * @param enabled whether programmatic attachment is enabled
     */
    public GologLogbackInstaller(Golog client, boolean enabled) {
        this.client = client;
        this.enabled = enabled;
    }

    @Override
    public void afterPropertiesSet() {
        if (!enabled || client == null) {
            return;
        }
        try {
            ILoggerFactory factory = LoggerFactory.getILoggerFactory();
            if (!(factory instanceof LoggerContext)) {
                return;
            }
            LoggerContext context = (LoggerContext) factory;
            Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
            if (hasGologAppender(root)) {
                // A GOLOG appender declared in logback.xml already receives
                // every record; attaching a second one would duplicate them.
                return;
            }
            GologAppender candidate = new GologAppender();
            candidate.setName(APPENDER_NAME);
            GologConfig config = client.config();
            if (config != null) {
                candidate.setEndpoint(config.endpoint());
                candidate.setApiKey(config.apiKey());
                candidate.setService(config.service());
                candidate.setInstance(config.instance());
                candidate.setEnv(config.env());
                candidate.setVersion(config.version());
                candidate.setMinLevel(config.minLevel() == null ? null : config.minLevel().name());
                candidate.setMaskKeys(join(config.maskKeys()));
                candidate.setCaptureCaller(config.captureCaller() == null
                        ? null : config.captureCaller().name().toLowerCase(java.util.Locale.ROOT));
                candidate.setCompress(config.compress() == null
                        ? null : config.compress().name().toLowerCase(java.util.Locale.ROOT));
                candidate.setTraceSampleRatio(config.traceSampleRatio());
                candidate.setAlwaysReportErrorSpans(config.alwaysReportErrorSpans());
                candidate.setEnabled(config.enabled());
            }
            candidate.setContext(context);
            candidate.start();
            if (!candidate.isStarted()) {
                return;
            }
            root.addAppender(candidate);
            this.rootLogger = root;
            this.appender = candidate;
        } catch (Throwable ignored) {
            // Attaching the appender is best effort: the application still logs
            // to its console appenders and the SDK keeps working.
        }
    }

    @Override
    public void destroy() {
        Logger root = rootLogger;
        GologAppender target = appender;
        rootLogger = null;
        appender = null;
        if (root != null && target != null) {
            try {
                root.detachAppender(target);
            } catch (Throwable ignored) {
                // ignore
            }
        }
        if (target != null) {
            try {
                target.stop();
            } catch (Throwable ignored) {
                // ignore
            }
        }
    }

    /** The attached appender, or {@code null} when logback is not active. */
    public GologAppender appender() {
        return appender;
    }

    private static boolean hasGologAppender(Logger root) {
        if (root == null) {
            return false;
        }
        java.util.Iterator<Appender<ILoggingEvent>> it = root.iteratorForAppenders();
        while (it.hasNext()) {
            Appender<ILoggingEvent> appender = it.next();
            if (appender instanceof GologAppender || APPENDER_NAME.equals(appender.getName())) {
                return true;
            }
        }
        return false;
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
