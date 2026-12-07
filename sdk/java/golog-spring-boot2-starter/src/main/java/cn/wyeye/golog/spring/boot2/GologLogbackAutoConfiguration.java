package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Attaches the logback appender to the root logger when logback is the active
 * logging system (docs/sdk-design.md §3).
 *
 * <p>Only active when {@code ch.qos.logback.classic.LoggerContext} and
 * {@code cn.wyeye.golog.logback.GologAppender} are on the classpath and
 * {@code golog.appender.enabled} is not {@code false}. The installer itself
 * checks that logback is really the SLF4J binding.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"ch.qos.logback.classic.LoggerContext",
        "cn.wyeye.golog.logback.GologAppender"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.appender", name = "enabled", matchIfMissing = true)
public class GologLogbackAutoConfiguration {

    /** Programmatic appender attachment for logback. */
    @Bean
    @ConditionalOnMissingBean(name = "gologLogbackInstaller")
    public GologLogbackInstaller gologLogbackInstaller(Golog client, GologProperties properties) {
        return new GologLogbackInstaller(client, properties.getAppender().isEnabled());
    }
}
