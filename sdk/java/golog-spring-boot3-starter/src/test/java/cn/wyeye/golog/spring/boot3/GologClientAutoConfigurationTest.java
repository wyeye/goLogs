package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.web.reactive.function.client.WebClientCustomizer;
import org.springframework.web.client.RestTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Tests of the outbound client integrations (bean conditions + wiring). */
class GologClientAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    GologAutoConfiguration.class,
                    GologRestTemplateAutoConfiguration.class,
                    GologWebClientAutoConfiguration.class,
                    GologFeignAutoConfiguration.class,
                    GologOkHttpAutoConfiguration.class))
            .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                    "golog.service=svc");

    @AfterEach
    void tearDown() {
        Golog.shutdown(0L);
    }

    @Test
    void registersEveryIntegration() {
        runner.run(context -> {
            assertThat(context).hasSingleBean(GologRestTemplateInterceptor.class);
            assertThat(context).hasSingleBean(GologRestTemplateCustomizer.class);
            assertThat(context).hasSingleBean(GologRestTemplateBeanPostProcessor.class);
            assertThat(context).hasSingleBean(WebClientCustomizer.class);
            assertThat(context).hasSingleBean(GologFeignInterceptor.class);
            assertThat(context).hasSingleBean(GologFeignCapability.class);
            assertThat(context).hasBean("gologOkHttpInterceptor");
        });
    }

    @Test
    void restTemplateBeanGetsTheInterceptor() {
        runner.withBean("myRestTemplate", RestTemplate.class, RestTemplate::new).run(context -> {
            RestTemplate template = context.getBean("myRestTemplate", RestTemplate.class);
            assertEquals(1, template.getInterceptors().size());
            assertThat(template.getInterceptors().get(0)).isInstanceOf(GologRestTemplateInterceptor.class);
        });
    }

    @Test
    void customizeIsIdempotent() {
        runner.run(context -> {
            RestTemplate template = new RestTemplate();
            GologRestTemplateCustomizer customizer = context.getBean(GologRestTemplateCustomizer.class);
            customizer.customize(template);
            customizer.customize(template);
            assertEquals(1, template.getInterceptors().size());
        });
    }

    @Test
    void everyIntegrationCanBeDisabled() {
        ApplicationContextRunner disabled = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        GologAutoConfiguration.class,
                        GologRestTemplateAutoConfiguration.class,
                        GologWebClientAutoConfiguration.class,
                        GologFeignAutoConfiguration.class,
                        GologOkHttpAutoConfiguration.class))
                .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                        "golog.service=svc",
                        "golog.client.enabled=true",
                        "golog.client.rest-template.enabled=false",
                        "golog.client.web-client.enabled=false",
                        "golog.client.feign.enabled=false",
                        "golog.client.ok-http.enabled=false");
        disabled.run(context -> {
            assertThat(context).doesNotHaveBean(GologRestTemplateInterceptor.class);
            assertThat(context).doesNotHaveBean(GologRestTemplateCustomizer.class);
            assertThat(context).doesNotHaveBean(WebClientCustomizer.class);
            assertThat(context).doesNotHaveBean(GologFeignInterceptor.class);
            assertThat(context).doesNotHaveBean(GologFeignCapability.class);
            assertThat(context).doesNotHaveBean("gologOkHttpInterceptor");
        });
    }

    @Test
    void everyIntegrationCanBeDisabledAtOnce() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        GologAutoConfiguration.class,
                        GologRestTemplateAutoConfiguration.class,
                        GologWebClientAutoConfiguration.class,
                        GologFeignAutoConfiguration.class,
                        GologOkHttpAutoConfiguration.class))
                .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                        "golog.service=svc", "golog.client.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(GologRestTemplateInterceptor.class);
                    assertThat(context).doesNotHaveBean(WebClientCustomizer.class);
                    assertThat(context).doesNotHaveBean(GologFeignInterceptor.class);
                    assertThat(context).doesNotHaveBean("gologOkHttpInterceptor");
                });
    }

    @Test
    void webClientCustomizerAddsTheFilter() {
        runner.run(context -> {
            WebClientCustomizer customizer = context.getBean(WebClientCustomizer.class);
            org.springframework.web.reactive.function.client.WebClient.Builder builder =
                    org.springframework.web.reactive.function.client.WebClient.builder();
            customizer.customize(builder);
            assertNotNull(builder.build());
        });
    }

    @Test
    void feignCapabilityWrapsTheClient() {
        runner.run(context -> {
            GologFeignCapability capability = context.getBean(GologFeignCapability.class);
            feign.Client delegate = new feign.Client.Default(null, null);
            feign.Client wrapped = capability.enrich(delegate);
            assertThat(wrapped).isInstanceOf(GologFeignClient.class);
            assertThat(capability.enrich(wrapped)).isSameAs(wrapped);
        });
    }
}
