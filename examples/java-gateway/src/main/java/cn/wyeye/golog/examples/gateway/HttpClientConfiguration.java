package cn.wyeye.golog.examples.gateway;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

/**
 * Outbound HTTP client of the gateway.
 *
 * <p>The {@link RestTemplate} is built by {@link RestTemplateBuilder}, so the
 * starter's {@code RestTemplateCustomizer} adds the goLogs interceptor: every
 * call creates a CLIENT span and injects the W3C {@code traceparent} header, so
 * the Go service continues the same trace.</p>
 */
@Configuration(proxyBeanMethods = false)
public class HttpClientConfiguration {

    /** Timeouts for the inventory call. */
    @Value("${inventory.timeout-ms:3000}")
    private int timeoutMs;

    /**
     * The shared outbound template.
     *
     * @param builder Spring Boot's builder (already customised by the starter)
     * @return an instrumented {@link RestTemplate}
     */
    @Bean
    public RestTemplate inventoryRestTemplate(RestTemplateBuilder builder) {
        return builder
                .requestFactory(this::requestFactory)
                .build();
    }

    private ClientHttpRequestFactory requestFactory() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(timeoutMs);
        factory.setReadTimeout(timeoutMs);
        return factory;
    }
}
