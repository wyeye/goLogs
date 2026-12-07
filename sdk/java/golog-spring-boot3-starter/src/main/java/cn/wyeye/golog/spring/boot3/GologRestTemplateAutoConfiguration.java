package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Outbound propagation for {@code RestTemplate} (docs/sdk-design.md §3).
 *
 * <p>Every template gets the interceptor: templates built through
 * {@code RestTemplateBuilder} through the customizer, templates created with
 * {@code new RestTemplate()} through the bean post-processor. Disable with
 * {@code golog.client.rest-template.enabled=false}.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"org.springframework.web.client.RestTemplate",
        "org.springframework.boot.web.client.RestTemplateCustomizer"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.client", name = {"enabled", "rest-template.enabled"},
        matchIfMissing = true)
public class GologRestTemplateAutoConfiguration {

    /** The interceptor shared by all templates. */
    @Bean
    @ConditionalOnMissingBean(GologRestTemplateInterceptor.class)
    public GologRestTemplateInterceptor gologRestTemplateInterceptor(Golog client) {
        return new GologRestTemplateInterceptor(client);
    }

    /** Adds the interceptor to templates built by {@code RestTemplateBuilder}. */
    @Bean
    @ConditionalOnMissingBean(GologRestTemplateCustomizer.class)
    public GologRestTemplateCustomizer gologRestTemplateCustomizer(
            GologRestTemplateInterceptor interceptor) {
        return new GologRestTemplateCustomizer(interceptor);
    }

    /** Adds the interceptor to {@code RestTemplate} beans created directly. */
    @Bean
    public static GologRestTemplateBeanPostProcessor gologRestTemplateBeanPostProcessor(
            ObjectProvider<GologRestTemplateCustomizer> customizer) {
        return new GologRestTemplateBeanPostProcessor(customizer);
    }
}
