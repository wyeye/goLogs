package cn.wyeye.golog.internal;

/** Immutable per-batch {@code resource} block (docs/protocol.md §2.1). */
public final class Resource {

    private final String service;
    private final String instance;
    private final String version;
    private final String env;
    private final String host;
    private final String lang;
    private final String sdk;

    /** Creates a resource block. */
    public Resource(String service, String instance, String version, String env,
                    String host, String lang, String sdk) {
        this.service = service;
        this.instance = instance;
        this.version = version;
        this.env = env;
        this.host = host;
        this.lang = lang;
        this.sdk = sdk;
    }

    /** Required service name. */
    public String service() {
        return service;
    }

    /** Required instance name. */
    public String instance() {
        return instance;
    }

    /** Application version, or empty. */
    public String version() {
        return version;
    }

    /** Environment label, or empty. */
    public String env() {
        return env;
    }

    /** Host name, or empty. */
    public String host() {
        return host;
    }

    /** Language, always {@code java}. */
    public String lang() {
        return lang;
    }

    /** SDK identifier, {@code golog-java/<version>}. */
    public String sdk() {
        return sdk;
    }

    /** Appends the JSON object; empty optional values are omitted. */
    void appendJson(StringBuilder sb) {
        sb.append('{');
        Json.appendString(sb, "service");
        sb.append(':');
        Json.appendString(sb, service);
        sb.append(',');
        Json.appendString(sb, "instance");
        sb.append(':');
        Json.appendString(sb, instance);
        appendOptional(sb, "version", version);
        appendOptional(sb, "env", env);
        appendOptional(sb, "host", host);
        appendOptional(sb, "lang", lang);
        appendOptional(sb, "sdk", sdk);
        sb.append('}');
    }

    private void appendOptional(StringBuilder sb, String name, String value) {
        if (value == null || value.isEmpty()) {
            return;
        }
        sb.append(',');
        Json.appendString(sb, name);
        sb.append(':');
        Json.appendString(sb, value);
    }
}
