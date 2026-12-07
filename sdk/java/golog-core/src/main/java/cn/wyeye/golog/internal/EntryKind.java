package cn.wyeye.golog.internal;

/** Queue entry kind: log records and spans are sent as separate batches. */
public enum EntryKind {

    /** Log record batch ({@code POST /api/v1/ingest/logs}). */
    LOG("logs", "/api/v1/ingest/logs"),
    /** Span batch ({@code POST /api/v1/ingest/spans}). */
    SPAN("spans", "/api/v1/ingest/spans");

    private final String bodyKey;
    private final String path;

    EntryKind(String bodyKey, String path) {
        this.bodyKey = bodyKey;
        this.path = path;
    }

    /** Key of the record array in the request body ({@code logs}/{@code spans}). */
    public String bodyKey() {
        return bodyKey;
    }

    /** Collector endpoint path. */
    public String path() {
        return path;
    }
}
