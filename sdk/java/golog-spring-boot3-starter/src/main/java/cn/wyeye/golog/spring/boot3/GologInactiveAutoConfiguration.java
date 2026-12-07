package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.core.env.Environment;

/**
 * Reports once, at startup, that the goLogs starter is configured but inactive.
 *
 * <p>This is the "no endpoint ⇒ starter stays inactive" contract of
 * docs/sdk-design.md §3: the collector URL is mandatory, so a missing
 * {@code golog.endpoint} must not fail the application, but it must be
 * visible. Exactly one info line is logged; nothing else is registered.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnMissingBean(Golog.class)
@EnableConfigurationProperties(GologProperties.class)
public class GologInactiveAutoConfiguration {

    private static final Log LOG = LogFactory.getLog(GologInactiveAutoConfiguration.class);

    /**
     * Logs the reason why the SDK stays inactive.
     *
     * @param properties  the (unused) properties, so that they are bound and
     *                    visible in the actuator env endpoint
     * @param environment the environment used for the diagnostic message
     */
    public GologInactiveAutoConfiguration(GologProperties properties, Environment environment) {
        String reason;
        if (!properties.isEnabled()) {
            reason = "golog.enabled=false";
        } else if (properties.getEndpoint() == null || properties.getEndpoint().trim().isEmpty()) {
            reason = "golog.endpoint is not set";
        } else {
            reason = "no Golog client bean";
        }
        LOG.info("goLogs SDK is inactive (" + reason
                + "); set golog.endpoint (or GOLOG_ENDPOINT) and golog.api-key"
                + " to ship logs and traces. Active profiles: "
                + String.join(",", environment.getActiveProfiles()));
    }
}
