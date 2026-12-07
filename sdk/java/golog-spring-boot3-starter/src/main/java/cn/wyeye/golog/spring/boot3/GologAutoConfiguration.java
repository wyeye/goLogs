package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.GologConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.info.BuildProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

/**
 * Creates the goLogs client from {@code golog.*} properties
 * (docs/sdk-design.md §3).
 *
 * <p>The starter only activates when {@code golog.enabled} is not {@code false}
 * <em>and</em> {@code golog.endpoint} is configured; without an endpoint
 * {@link GologInactiveAutoConfiguration} logs a single info line and nothing is
 * started. An application that defines its own {@link Golog} bean keeps it.</p>
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "golog", name = "enabled", matchIfMissing = true)
@EnableConfigurationProperties(GologProperties.class)
public class GologAutoConfiguration {

    /**
     * The process-wide client.
     *
     * <p>{@link Golog#initOrReuse} is used instead of {@link Golog#init}: an
     * appender declared in {@code logback-spring.xml} initialises the client
     * while logging bootstraps (before this bean exists), and {@code init} would
     * shut that client down and orphan the appender. When the appender's
     * configuration matches {@code golog.*} the client is shared; when it
     * differs, the configured client replaces it (and the appender picks the new
     * one up per record). Either way code that calls {@link Golog#get()}
     * (appenders, filters, helper classes) sees the same instance.</p>
     */
    @Bean(destroyMethod = "")
    @ConditionalOnProperty(prefix = "golog", name = "endpoint")
    @ConditionalOnMissingBean(Golog.class)
    public Golog golog(GologProperties properties, Environment environment,
                       ObjectProvider<BuildProperties> buildProperties) {
        GologConfig config = properties.toConfig(environment, buildProperties.getIfAvailable());
        return Golog.initOrReuse(config);
    }

    /** Flushes and closes the client on context shutdown. */
    @Bean
    @ConditionalOnBean(Golog.class)
    @ConditionalOnMissingBean(GologShutdown.class)
    public GologShutdown gologShutdown(Golog client, GologProperties properties) {
        return new GologShutdown(client, properties.getShutdownTimeout());
    }
}
