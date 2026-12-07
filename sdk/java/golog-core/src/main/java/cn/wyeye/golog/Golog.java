package cn.wyeye.golog;

import cn.wyeye.golog.internal.Pipeline;
import cn.wyeye.golog.internal.Sdk;

import java.util.concurrent.atomic.AtomicReference;

/**
 * The goLogs client: entry point of the SDK.
 *
 * <p>Typical usage:</p>
 *
 * <pre>{@code
 * Golog.init(GologConfig.fromEnv().service("order-svc").build());
 * Golog.get().log(LogEvent.of(Level.INFO, "started"));
 * Golog.shutdown(5000);
 * }</pre>
 *
 * <p>Logging paths never throw, never block on the network and never grow
 * memory without bound; delivery failures are visible through {@link #stats()}
 * and the rate limited self-monitor on {@code System.err}.</p>
 */
public final class Golog {

    /** SDK version (also reported in the resource/User-Agent). */
    public static final String VERSION = Sdk.VERSION;

    private static final AtomicReference<Golog> CURRENT = new AtomicReference<Golog>();

    private final Pipeline pipeline;
    private final GologConfig config;
    private final Tracer tracer;
    private volatile Thread shutdownHook;

    private Golog(Pipeline pipeline, GologConfig config) {
        this.pipeline = pipeline;
        this.config = config;
        this.tracer = new Tracer(pipeline);
    }

    /**
     * Creates and registers the process-wide client. A previously registered
     * client is shut down first.
     *
     * @param config validated configuration (see {@link GologConfig.Builder#build()})
     * @return the new client
     * @throws IllegalArgumentException when {@code config} is {@code null}
     */
    public static Golog init(GologConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config is required");
        }
        Golog client = new Golog(Pipeline.start(config), config);
        Golog previous = CURRENT.getAndSet(client);
        if (previous != null && previous != client) {
            previous.close(previous.config == null ? 0L : previous.config.shutdownTimeoutMillis());
        }
        client.registerShutdownHook();
        return client;
    }

    /**
     * Registers {@code config} unless an equivalent client is already registered.
     *
     * <p>This is what framework integrations (the Spring Boot starters) use: an
     * appender declared in {@code logback.xml} may have initialised the client
     * during logging bootstrap, and replacing it would shut it down and orphan
     * the appender. When the registered client was created from the very same
     * configuration it is reused; when any option differs, {@link #init} runs and
     * the previous client is shut down as documented.</p>
     *
     * @param config validated configuration
     * @return the registered client (the existing one when it was reused)
     * @throws IllegalArgumentException when {@code config} is {@code null}
     */
    public static Golog initOrReuse(GologConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config is required");
        }
        Golog current = CURRENT.get();
        if (current != null && current.config != null && current.config.sameAs(config)) {
            return current;
        }
        return init(config);
    }

    /**
     * The client to report to: the registered client when {@link #init} (or
     * {@link #initOrReuse}) ran, otherwise {@code fallback}.
     *
     * <p>Log appenders resolve their target on every record with this method, so
     * a client registered later — or one that replaced theirs — is picked up
     * instead of a stale, already closed instance.</p>
     *
     * @param fallback the client owned by the caller (may be {@code null})
     * @return the live client, or {@code fallback}
     */
    public static Golog liveOr(Golog fallback) {
        Golog client = CURRENT.get();
        return client != null ? client : fallback;
    }

    /**
     * The registered client, or a disabled instance when {@link #init} was
     * never called. Never {@code null}.
     */
    public static Golog get() {
        Golog client = CURRENT.get();
        return client != null ? client : Disabled.INSTANCE;
    }

    /** True after a successful {@link #init}. */
    public static boolean isInitialized() {
        return CURRENT.get() != null;
    }

    /**
     * Shuts the registered client down: stops accepting records, drains the
     * queues best-effort, joins the sender and removes the JVM shutdown hook.
     *
     * @param timeoutMillis time budget; {@code <= 0} waits until the sender ends
     * @return true when the sender stopped within the budget
     */
    public static boolean shutdown(long timeoutMillis) {
        Golog client = CURRENT.getAndSet(null);
        if (client == null) {
            return true;
        }
        return client.close(timeoutMillis);
    }

    /**
     * True when this client is the process-wide client returned by {@link #get()}.
     * Appenders use it to decide whether <em>they</em> own the client (and must
     * shut it down) or whether it belongs to the application.
     *
     * @return true when {@code Golog.get() == this}
     */
    public boolean isRegistered() {
        return CURRENT.get() == this;
    }

    /** Configuration of this client. */
    public GologConfig config() {
        return config;
    }

    /** True when the client accepts records. */
    public boolean enabled() {
        return pipeline != null && pipeline.accepting();
    }

    /** Service name reported in the resource block. */
    public String service() {
        return config == null ? "" : config.service();
    }

    /** The tracer used for spans (never {@code null}). */
    public Tracer tracer() {
        return tracer;
    }

    /** Shorthand for {@code tracer().startSpan(name)}. */
    public Span startSpan(String name) {
        return tracer.startSpan(name);
    }

    /**
     * Submits one log event. Never throws and never blocks; records below the
     * configured minimum level, or when the queue is full, are dropped and
     * counted.
     */
    public void log(LogEvent event) {
        try {
            if (pipeline != null) {
                pipeline.log(event);
            }
        } catch (Throwable ignored) {
            // Logging must never affect the application.
        }
    }

    /**
     * Waits until everything currently queued has been handed to the
     * transport.
     *
     * @param timeoutMillis wait budget; {@code <= 0} waits without limit
     */
    public boolean flush(long timeoutMillis) {
        try {
            return pipeline == null || pipeline.flush(timeoutMillis);
        } catch (Throwable ignored) {
            return false;
        }
    }

    /**
     * Stops accepting records, drains best-effort, shuts the sender down and
     * removes the JVM shutdown hook. Idempotent.
     */
    public boolean close(long timeoutMillis) {
        boolean closed;
        try {
            closed = pipeline == null || pipeline.close(timeoutMillis);
        } catch (Throwable ignored) {
            closed = false;
        }
        // Closing the registered client also unregisters it, so that
        // Golog.get() falls back to the disabled instance.
        CURRENT.compareAndSet(this, null);
        removeShutdownHook();
        return closed;
    }

    /** Current counter snapshot. */
    public Stats stats() {
        try {
            return pipeline == null ? Stats.EMPTY : pipeline.stats();
        } catch (Throwable ignored) {
            return Stats.EMPTY;
        }
    }

    /** The registered JVM shutdown hook, or {@code null} (tests). */
    Thread shutdownHookThread() {
        return shutdownHook;
    }

    private void registerShutdownHook() {
        if (config == null || !config.shutdownHook() || !config.enabled()) {
            return;
        }
        Thread hook = new Thread(new Runnable() {
            @Override
            public void run() {
                close(config.shutdownTimeoutMillis());
            }
        }, "golog-shutdown");
        try {
            Runtime.getRuntime().addShutdownHook(hook);
            shutdownHook = hook;
        } catch (IllegalStateException ignored) {
            // The JVM is already shutting down; nothing to flush for.
        } catch (Throwable ignored) {
            // A security manager may forbid hooks; explicit close still works.
        }
    }

    private void removeShutdownHook() {
        Thread hook = shutdownHook;
        if (hook == null) {
            return;
        }
        shutdownHook = null;
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException ignored) {
            // JVM already shutting down: the hook is running/running soon.
        } catch (Throwable ignored) {
            // Ignore security manager failures.
        }
    }

    /**
     * Lazily created disabled client returned by {@link #get()} before
     * {@link #init}: it swallows every record and never starts a thread.
     */
    private static final class Disabled {

        static final Golog INSTANCE = create();

        private static Golog create() {
            GologConfig config = GologConfig.builder()
                    .endpoint("http://127.0.0.1")
                    .apiKey("disabled")
                    .service("golog-disabled")
                    .instance("disabled")
                    .host("disabled")
                    .enabled(false)
                    .build();
            return new Golog(Pipeline.start(config), config);
        }
    }
}
