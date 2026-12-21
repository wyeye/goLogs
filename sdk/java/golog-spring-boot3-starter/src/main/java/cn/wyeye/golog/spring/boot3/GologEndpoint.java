package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.Stats;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Read-only actuator endpoint {@code /actuator/golog}
 * (docs/sdk-design.md §1.8, §3).
 *
 * <p>Exposes the SDK counters ({@code enqueued}, {@code dropped_queue},
 * {@code dropped_retry}, {@code dropped_rejected}, {@code internal_errors}, {@code sent_batches},
 * {@code sent_records}, {@code retry_count}, {@code queued},
 * {@code last_error}) plus the effective {@code service}, {@code instance} and
 * {@code enabled} flag. Expose it with
 * {@code management.endpoints.web.exposure.include=golog}.</p>
 */
@Endpoint(id = "golog")
public class GologEndpoint {

    private final Golog client;

    public GologEndpoint(Golog client) {
        this.client = client;
    }

    /** The current counter snapshot (never throws). */
    @ReadOperation
    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<String, Object>();
        try {
            Stats stats = client.stats();
            out.put("enqueued", Long.valueOf(stats.enqueued()));
            out.put("dropped_queue", Long.valueOf(stats.droppedQueue()));
            out.put("dropped_retry", Long.valueOf(stats.droppedRetry()));
            out.put("dropped_rejected", Long.valueOf(stats.droppedRejected()));
            out.put("dropped_total", Long.valueOf(stats.droppedTotal()));
            out.put("internal_errors", Long.valueOf(stats.internalErrors()));
            out.put("sent_batches", Long.valueOf(stats.sentBatches()));
            out.put("sent_records", Long.valueOf(stats.sentRecords()));
            out.put("retry_count", Long.valueOf(stats.retries()));
            out.put("queued", Integer.valueOf(stats.queued()));
            out.put("last_error", stats.lastError());
            out.put("service", client.service());
            out.put("instance", client.config() == null ? "" : client.config().instance());
            out.put("enabled", Boolean.valueOf(client.enabled()));
        } catch (Throwable ignored) {
            out.put("error", "unavailable");
        }
        return out;
    }
}
