package cn.wyeye.golog.examples.gateway;

import java.util.LinkedHashMap;
import java.util.Map;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/**
 * The gateway's public endpoint.
 *
 * <pre>
 *   GET /api/order/{id}
 *   GET /api/order/boom   (deliberate downstream failure --&gt; HTTP 502)
 * </pre>
 *
 * <p>The goLogs servlet filter creates the SERVER span for both, writes the
 * {@code X-Trace-Id} response header and records the status code (5xx marks the
 * span ERROR).</p>
 */
@RestController
public class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final OrderService orders;

    /**
     * @param orders the order assembly service
     */
    public OrderController(OrderService orders) {
        this.orders = orders;
    }

    /**
     * Readiness probe of the example (excluded from tracing by the starter's
     * default {@code golog.web.exclude-paths}).
     *
     * @return a constant status document
     */
    @GetMapping("/healthz")
    public ResponseEntity<Map<String, Object>> healthz() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "ok");
        body.put("service", "java-gateway");
        return ResponseEntity.ok(body);
    }

    /**
     * Serves one order.
     *
     * @param id      order id (use {@code boom} to exercise the error path)
     * @param request the servlet request (only used for the log line)
     * @return the order document
     */
    @GetMapping("/api/order/{id}")
    public ResponseEntity<Map<String, Object>> order(@PathVariable String id,
                                                     HttpServletRequest request) {
        log.info("received order request id={} from {}", id, request.getRemoteAddr());
        return ResponseEntity.ok(orders.assemble(id));
    }

    /**
     * Maps a downstream failure to HTTP 502 with a JSON body.
     *
     * @param e the failure
     * @return the error document
     */
    @ExceptionHandler(OrderFailedException.class)
    public ResponseEntity<Map<String, Object>> handleFailure(OrderFailedException e) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", e.getMessage());
        return ResponseEntity.status(e.status()).body(body);
    }
}
