package cn.wyeye.golog.examples.gateway;

import java.util.LinkedHashMap;
import java.util.Map;

import cn.wyeye.golog.spring.Traced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

/**
 * Assembles an order by asking the Go inventory service.
 *
 * <p>{@link Traced} starts an INTERNAL child span of the request's SERVER span;
 * the logs inside it therefore carry the trace/span ids of the request.</p>
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    /** Stock below which the order path logs a WARN. */
    private static final int LOW_STOCK_THRESHOLD = 20;

    private final RestTemplate http;
    private final String inventoryUrl;

    /**
     * @param inventoryRestTemplate the instrumented RestTemplate (see
     *                              {@link HttpClientConfiguration})
     * @param inventoryUrl          base URL of the Go inventory service
     */
    public OrderService(RestTemplate inventoryRestTemplate,
                        @Value("${inventory.url}") String inventoryUrl) {
        this.http = inventoryRestTemplate;
        this.inventoryUrl = inventoryUrl;
    }

    /**
     * Assembles the order: reserves the inventory and prices the item.
     *
     * @param orderId order id from the URL
     * @return the order document returned to the caller
     * @throws OrderFailedException when the inventory service cannot be reached
     */
    @Traced("OrderService.assemble")
    public Map<String, Object> assemble(String orderId) {
        log.info("assembling order {}", orderId);

        Map<String, Object> inventory;
        try {
            inventory = fetchInventory(orderId);
        } catch (RestClientException e) {
            // The logback appender turns the Throwable into the protocol
            // error{type,message,stack} object.
            log.error("inventory call failed for order {}", orderId, e);
            throw new OrderFailedException("inventory call failed", e);
        }

        int stock = asInt(inventory.get("stock"));
        double price = asDouble(inventory.get("price"));
        if (stock < LOW_STOCK_THRESHOLD) {
            log.warn("low stock for order {}: only {} unit(s) left (warehouse {})",
                    orderId, stock, inventory.get("warehouse"));
        } else {
            log.info("order {} is ready: stock={} price={}", orderId, stock, price);
        }

        Map<String, Object> order = new LinkedHashMap<>();
        order.put("order_id", orderId);
        order.put("status", "CONFIRMED");
        order.put("stock", stock);
        order.put("price", price);
        order.put("currency", inventory.get("currency"));
        order.put("warehouse", inventory.get("warehouse"));
        return order;
    }

    /** One traced GET against the inventory service. */
    private Map<String, Object> fetchInventory(String orderId) {
        // The {id} placeholder is filled by RestTemplate's URI template handler,
        // which percent-encodes the variable exactly once (a space becomes
        // %20). Building the URL with URLEncoder here would encode twice
        // (%20 -> %2520) and URLEncoder is for form data anyway: it writes a
        // space as "+", which is wrong inside a path segment.
        ResponseEntity<Map> response = http.getForEntity(
                inventoryUrl + "/inventory/{id}", Map.class, orderId);
        @SuppressWarnings("unchecked")
        Map<String, Object> body = response.getBody();
        if (body == null) {
            throw new IllegalStateException("inventory service returned an empty body");
        }
        return body;
    }

    private static int asInt(Object value) {
        return value instanceof Number ? ((Number) value).intValue() : 0;
    }

    private static double asDouble(Object value) {
        return value instanceof Number ? ((Number) value).doubleValue() : 0d;
    }
}
