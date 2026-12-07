package cn.wyeye.golog.examples.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The order gateway of the cross-language goLogs example (Spring Boot 3.2 / JDK 17).
 *
 * <pre>
 *   java-gateway --GET /api/order/{id}--&gt; go-inventory --GET /price/{id}--&gt; py-pricing
 * </pre>
 *
 * <p>The goLogs SDK is wired by {@code golog-spring-boot3-starter}
 * (servlet filter, logback appender, RestTemplate propagation, {@code @Traced});
 * see {@code application.yaml} and {@code logback-spring.xml}.</p>
 */
@SpringBootApplication
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
