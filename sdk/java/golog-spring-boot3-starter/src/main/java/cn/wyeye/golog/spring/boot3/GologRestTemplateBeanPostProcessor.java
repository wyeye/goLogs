package cn.wyeye.golog.spring.boot3;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.web.client.RestTemplate;

/**
 * Applies {@link GologRestTemplateCustomizer} to {@code RestTemplate} beans that
 * were not created through Boot's {@code RestTemplateBuilder}
 * (docs/sdk-design.md §3).
 *
 * <p>The customizer is resolved lazily so that this post-processor does not
 * force the goLogs client to be created before the bean post-processor phase is
 * complete.</p>
 */
public class GologRestTemplateBeanPostProcessor implements BeanPostProcessor {

    private final ObjectProvider<GologRestTemplateCustomizer> customizer;

    public GologRestTemplateBeanPostProcessor(ObjectProvider<GologRestTemplateCustomizer> customizer) {
        this.customizer = customizer;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (bean instanceof RestTemplate) {
            GologRestTemplateCustomizer target = customizer.getIfAvailable();
            if (target != null) {
                target.customize((RestTemplate) bean);
            }
        }
        return bean;
    }
}
