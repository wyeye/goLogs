package cn.wyeye.golog.examples.legacy;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The legacy service of the cross-language goLogs example: Spring Boot 2.7 on
 * Java 8 bytecode, instrumented with {@code golog-spring-boot2-starter}
 * (javax.servlet filter, logback appender, RestTemplate propagation).
 *
 * <pre>
 *   java-legacy --GET /legacy/order/{id}--&gt; java-gateway --&gt; go-inventory --&gt; py-pricing
 * </pre>
 */
@SpringBootApplication
public class LegacyApplication {

    /**
     * Starts the service.
     *
     * @param args Spring Boot arguments
     */
    public static void main(String[] args) {
        SpringApplication.run(LegacyApplication.class, args);
    }
}
