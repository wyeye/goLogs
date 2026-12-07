package cn.wyeye.golog.examples.legacy;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

/**
 * One endpoint that calls another URL: {@code GET /legacy/order/{id}} forwards to
 * the Boot 3 gateway, which continues the same trace.
 *
 * <p>The servlet filter creates the SERVER span and the instrumented
 * {@link RestTemplate} creates the CLIENT span, so the trace is
 * {@code java-legacy SERVER -> java-legacy CLIENT -> java-gateway SERVER ...}.</p>
 */
@RestController
public class LegacyController {

    private static final Logger log = LoggerFactory.getLogger(LegacyController.class);

    private final RestTemplate http;
    private final String gatewayUrl;

    /**
     * @param builder    Boot's RestTemplate builder (customised by the starter)
     * @param gatewayUrl base URL of the Java gateway
     * @param timeoutMs  connect/read timeout in milliseconds
     */
    public LegacyController(RestTemplateBuilder builder,
                            @Value("${gateway.url}") String gatewayUrl,
                            @Value("${gateway.timeout-ms:3000}") int timeoutMs) {
        this.http = builder
                .setConnectTimeout(Duration.ofMillis(timeoutMs))
                .setReadTimeout(Duration.ofMillis(timeoutMs))
                .build();
        this.gatewayUrl = gatewayUrl;
    }

    /**
     * Readiness probe of the example (excluded from tracing by the starter's
     * default {@code golog.web.exclude-paths}).
     *
     * @return a constant status document
     */
    @GetMapping("/healthz")
    public ResponseEntity<String> healthz() {
        return ResponseEntity.ok("{\"status\":\"ok\",\"service\":\"java-legacy\"}");
    }

    /**
     * Forwards one order request to the gateway.
     *
     * @param id order id
     * @return the gateway's JSON document (or its error status)
     */
    @GetMapping("/legacy/order/{id}")
    public ResponseEntity<String> order(@PathVariable String id) {
        log.info("legacy service forwarding order {}", id);
        // The {id} placeholder is filled by RestTemplate's URI template handler,
        // which percent-encodes the variable once (a space becomes %20).
        // URLEncoder + getForEntity(String, ...) would encode twice (%2520),
        // and URLEncoder writes a space as "+" -- wrong in a path segment.
        ResponseEntity<String> response =
                http.getForEntity(gatewayUrl + "/api/order/{id}", String.class, id);
        log.info("legacy service forwarded order {} with status {}", id,
                response.getStatusCodeValue());
        return ResponseEntity.status(response.getStatusCode())
                .contentType(MediaType.APPLICATION_JSON)
                .body(response.getBody());
    }

}
