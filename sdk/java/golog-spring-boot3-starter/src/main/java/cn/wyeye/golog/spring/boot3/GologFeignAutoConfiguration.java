package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * OpenFeign propagation and CLIENT spans (docs/sdk-design.md §3).
 *
 * <p>Two beans: a {@code feign.RequestInterceptor} that propagates the current
 * context (works with plain {@code Feign.builder().requestInterceptor(...)}),
 * and a {@code feign.Capability} that decorates the {@code feign.Client} with
 * {@link GologFeignClient} so that CLIENT spans also get the response status.
 * Spring Cloud OpenFeign applies both kinds of beans automatically.</p>
 *
 * <p>Disable with {@code golog.client.feign.enabled=false}.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"feign.RequestInterceptor", "feign.Capability", "feign.Client"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.client", name = {"enabled", "feign.enabled"},
        matchIfMissing = true)
public class GologFeignAutoConfiguration {

    /** Propagates the current tracing context into outgoing requests. */
    @Bean
    @ConditionalOnMissingBean(GologFeignInterceptor.class)
    public GologFeignInterceptor gologFeignInterceptor(Golog client) {
        return new GologFeignInterceptor(client);
    }

    /** Wraps the feign client so that CLIENT spans see the response. */
    @Bean
    @ConditionalOnMissingBean(GologFeignCapability.class)
    public GologFeignCapability gologFeignCapability(Golog client) {
        return new GologFeignCapability(client);
    }
}
