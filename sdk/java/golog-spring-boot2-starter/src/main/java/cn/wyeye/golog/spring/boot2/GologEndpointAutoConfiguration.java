package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers the read-only {@code /actuator/golog} endpoint when Spring Boot
 * Actuator is on the classpath (docs/sdk-design.md §1.8).
 *
 * <p>Expose it explicitly: {@code management.endpoints.web.exposure.include=golog}.
 * Disable with {@code management.endpoint.golog.enabled=false}.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"org.springframework.boot.actuate.endpoint.annotation.Endpoint",
        "org.springframework.boot.actuate.endpoint.annotation.ReadOperation"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "management.endpoint.golog", name = "enabled", matchIfMissing = true)
public class GologEndpointAutoConfiguration {

    /** The {@code golog} actuator endpoint. */
    @Bean
    @ConditionalOnMissingBean(GologEndpoint.class)
    public GologEndpoint gologEndpoint(Golog client) {
        return new GologEndpoint(client);
    }
}
