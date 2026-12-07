package cn.wyeye.golog.internal;

/** Sends one encoded batch to the Collector. Implementations never throw. */
public interface Transport {

    /**
     * POSTs one batch.
     *
     * @param kind    log or span batch (selects the endpoint)
     * @param batchId batch id, also sent as {@code X-Golog-Batch-Id}
     * @param body    encoded request body (uncompressed JSON)
     * @return the interpreted response, never {@code null}
     */
    PostResult post(EntryKind kind, String batchId, byte[] body);
}
