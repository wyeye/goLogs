package cn.wyeye.golog.spring.boot3;

import org.springframework.boot.web.client.RestTemplateCustomizer;
import org.springframework.web.client.RestTemplate;

/**
 * Adds {@link GologRestTemplateInterceptor} to every {@code RestTemplate} that
 * is built through Boot's {@code RestTemplateBuilder}
 * (docs/sdk-design.md §3).
 *
 * <p>Already existing templates (e.g. {@code new RestTemplate()} in a
 * {@code @Bean} method) are handled by the starter's bean post-processor; both
 * paths are idempotent, so a template carries the interceptor at most once.</p>
 */
public class GologRestTemplateCustomizer implements RestTemplateCustomizer {

    private final GologRestTemplateInterceptor interceptor;

    public GologRestTemplateCustomizer(GologRestTemplateInterceptor interceptor) {
        this.interceptor = interceptor;
    }

    @Override
    public void customize(RestTemplate restTemplate) {
        if (restTemplate == null) {
            return;
        }
        for (Object existing : restTemplate.getInterceptors()) {
            if (existing instanceof GologRestTemplateInterceptor) {
                return;
            }
        }
        restTemplate.getInterceptors().add(interceptor);
    }

    /** The interceptor added to the templates. */
    public GologRestTemplateInterceptor interceptor() {
        return interceptor;
    }
}
