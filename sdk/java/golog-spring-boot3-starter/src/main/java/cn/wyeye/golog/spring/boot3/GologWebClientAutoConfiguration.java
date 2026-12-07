package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.reactive.function.client.WebClientCustomizer;
import org.springframework.context.annotation.Bean;

/**
 * Outbound propagation for {@code WebClient} (docs/sdk-design.md §3).
 *
 * <p>Adds the {@link GologWebClientFilter} to every {@code WebClient.Builder}
 * created by Boot. Disable with {@code golog.client.web-client.enabled=false}.
 * Reactive server requests are <em>not</em> traced in this task (no
 * {@code WebFilter}); see docs/sdk-design.md §3.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"org.springframework.web.reactive.function.client.WebClient",
        "org.springframework.boot.web.reactive.function.client.WebClientCustomizer"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.client", name = {"enabled", "web-client.enabled"},
        matchIfMissing = true)
public class GologWebClientAutoConfiguration {

    /** Applies the tracing filter to every {@code WebClient.Builder}. */
    @Bean
    @ConditionalOnMissingBean(name = "gologWebClientCustomizer")
    public WebClientCustomizer gologWebClientCustomizer(Golog client) {
        final GologWebClientFilter filter = new GologWebClientFilter(client);
        return builder -> builder.filter(filter);
    }
}
