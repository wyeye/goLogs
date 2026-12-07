package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Attaches the Log4j2 appender to the root logger when Log4j2 is the active
 * logging system (docs/sdk-design.md §3).
 *
 * <p>Only active when Log4j2 core and
 * {@code cn.wyeye.golog.log4j2.GologAppender} are on the classpath and
 * {@code golog.appender.enabled} is not {@code false}. The installer checks the
 * active SLF4J binding before touching the Log4j2 configuration.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"org.apache.logging.log4j.core.LoggerContext",
        "cn.wyeye.golog.log4j2.GologAppender"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.appender", name = "enabled", matchIfMissing = true)
public class GologLog4j2AutoConfiguration {

    /** Programmatic appender attachment for Log4j2. */
    @Bean
    @ConditionalOnMissingBean(name = "gologLog4j2Installer")
    public GologLog4j2Installer gologLog4j2Installer(Golog client, GologProperties properties) {
        return new GologLog4j2Installer(client, properties.getAppender().isEnabled(), false);
    }
}
