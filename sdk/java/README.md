# goLogs Java SDK

Batching log/trace shipper for the goLogs Collector. Protocol version **v1**
([docs/protocol.md](../../docs/protocol.md)); behaviour follows
[docs/sdk-design.md](../../docs/sdk-design.md) and the shared conformance
vectors in [`sdk/testdata/protocol/serialization.json`](../testdata/protocol/serialization.json).

| Module | Content | Dependencies |
|---|---|---|
| `golog-core` | API, event model, bounded queue, batching, retries, HTTP transport, tracing, hand-written JSON | **none** (JDK 8+) |
| `golog-logback` | `cn.wyeye.golog.logback.GologAppender` (logback 1.2.x–1.4.x) | logback-classic `provided` |
| `golog-log4j2` | `cn.wyeye.golog.log4j2.GologAppender` plugin (log4j-core 2.17.2+) | log4j-core `provided` |
| `golog-log4j1` | `cn.wyeye.golog.log4j1.GologAppender` for the legacy log4j 1.2 API (1.2.11–1.2.17) | log4j `provided` |
| `golog-servlet-javax` | `cn.wyeye.golog.servlet.javax.GologFilter` (Tomcat 9 / Jetty 9-10 / Spring Boot 2.x) | `javax.servlet-api` 4.0 `provided` |
| `golog-servlet-jakarta` | `cn.wyeye.golog.servlet.jakarta.GologFilter` (Tomcat 10.1+ / Spring Boot 3.x) | `jakarta.servlet-api` 6.0 `provided` |
| `golog-spring-boot2-starter` | Boot 2.7 auto-configuration: client, filter, appenders, outbound propagation, `@Traced`, async, actuator | Spring Boot 2.7 `provided` |
| `golog-spring-boot3-starter` | Same for Spring Boot 3.2 (Jakarta EE 10, JDK 17+) | Spring Boot 3.2 `provided` |
| `golog-all` | Single shaded jar (also usable as the only Maven dependency for non-Boot / Boot 1.x projects): core + logback/log4j2/log4j 1.x appenders + `javax.servlet` filter. Contains **only goLogs classes**; the app keeps its own logging backend and servlet API | none extra |

`golog-core`, `golog-logback`, `golog-log4j2`, `golog-log4j1`,
`golog-servlet-javax`, `golog-spring-boot2-starter` and `golog-all` target
**Java 8** bytecode; `golog-servlet-jakarta`
and `golog-spring-boot3-starter` target **Java 17** (Jakarta EE 10). The SDK
never blocks the caller, never throws from a logging path and never grows memory
without bound.

The `jakarta` and Boot 3 modules are generated from their `javax`/Boot 2
counterparts so that behaviour stays identical:

```bash
sdk/java/golog-servlet-jakarta/generate-from-javax.sh
sdk/java/golog-spring-boot3-starter/generate-from-boot2.sh
```

## Build

```bash
cd sdk/java
# full build + tests (JDK 17, bytecode 8); also builds golog-all/target/golog-all-<version>.jar
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 mvn -B verify
# just the single jar for legacy deployments:
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 mvn -B -pl golog-all -am package -DskipTests
# run the Java 8 modules' tests on JDK 8 (source/target 8). The jakarta/Boot 3
# modules are excluded because they need JDK 17:
JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64 mvn -B test \
    -pl golog-core,golog-logback,golog-log4j2,golog-log4j1,golog-servlet-javax,golog-spring-boot2-starter
# legacy log4j 1.x: run the log4j1 module against 1.2.11 as well as the default 1.2.17
JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64 mvn -B test -pl golog-log4j1 -Dlog4j1.version=1.2.11
# optional: run the logback tests against logback 1.4.14 (needs JDK 11+):
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 mvn -B -Plogback14 test
```

On JDK 9+ the compiler uses `--release 8` so Java 9+ APIs are rejected. The
`golog-core` test JAR contains the shared fake Collector used by the appender
modules.

Coordinates:

```xml
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-core</artifactId>
  <version>0.1.0</version>
</dependency>
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-logback</artifactId>
  <version>0.1.0</version>
</dependency>
<!-- or, for Log4j2: -->
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-log4j2</artifactId>
  <version>0.1.0</version>
</dependency>
<!-- or, for the legacy log4j 1.2 API (no backend switch): -->
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-log4j1</artifactId>
  <version>0.1.0</version>
</dependency>
<!-- servlet filter for Spring Boot 2.x / javax.servlet containers: -->
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-servlet-javax</artifactId>
  <version>0.1.0</version>
</dependency>
<!-- or for Spring Boot 3.x / jakarta.servlet containers: -->
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-servlet-jakarta</artifactId>
  <version>0.1.0</version>
</dependency>
<!-- the Spring Boot starters (pick ONE, matching the Boot major version): -->
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-spring-boot2-starter</artifactId>
  <version>0.1.0</version>
</dependency>
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-spring-boot3-starter</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Core usage

```java
// configuration: explicit > system property (golog.*) > environment (GOLOG_*)
Golog.init(GologConfig.fromEnv()
        .service("order-svc")
        .env("prod")
        .build());

Golog.get().log(LogEvent.builder()
        .level(Level.ERROR)
        .message("create order failed")
        .logger("com.acme.OrderService")
        .thread(Thread.currentThread().getName())
        .field("order_id", 10086)
        .error(ErrorInfo.fromThrowable(e))
        .build());

Span span = Golog.get().startSpan("createOrder");
try (Scope ignored = span.makeCurrent()) {   // logs now carry trace_id/span_id
    span.setAttribute("order_id", id);
    callDownstream();                        // see propagation below
} finally {
    span.end();
}

Golog.shutdown(5000);                        // drains the queue, removes the hook
```

`Golog.log` (and the appenders) apply the protocol limits and masking
automatically: `msg`/`error.stack` ≤ 32 KiB, ≤ 64 fields, key ≤ 64 chars,
fields ≤ 16 KiB serialized, mask keys (`password,passwd,secret,token,
authorization,card` by default) replaced with `***` (case-insensitive, also
matching dotted suffixes such as `db.password`). Nested maps/collections/arrays
become compact JSON strings, scalar field values keep their JSON type.

## Logback

```xml
<appender name="GOLOG" class="cn.wyeye.golog.logback.GologAppender">
  <endpoint>${GOLOG_ENDPOINT}</endpoint>
  <apiKey>${GOLOG_API_KEY}</apiKey>
  <service>order-svc</service>
  <minLevel>INFO</minLevel>
  <maskKeys>password,secret</maskKeys>
  <captureCaller>auto</captureCaller>
</appender>
<root level="INFO"><appender-ref ref="GOLOG"/></root>
```

Mapping: level (`TRACE → DEBUG`, `WARN`, `ERROR`, `FATAL`), formatted message,
logger name, thread name, MDC → `fields` (`trace_id`/`span_id` become the
record ids), caller (`file.java:line`, only for WARN+ by default, configurable),
`IThrowableProxy` → `error{type,message,stack}` with the full cause chain.
The appender reuses an already initialised `Golog` (`Golog.liveOr`, resolved per
record — a client initialised later is picked up instead of a stale, closed one)
and shuts down only a client it created itself *and* that is still the
process-wide client (on `stop()`). It mirrors the current trace ids into SLF4J
`MDC` (`trace_id`, `span_id`) via a `ContextListener`, so `%X{trace_id}` works
in your own pattern.

## Log4j2

```xml
<Configuration>
  <Appenders>
    <Golog name="GOLOG" endpoint="${sys:GOLOG_ENDPOINT}" apiKey="${sys:GOLOG_API_KEY}"
           service="order-svc" minLevel="INFO" batchMaxRecords="500"/>
  </Appenders>
  <Loggers>
    <Root level="INFO" includeLocation="true"><AppenderRef ref="GOLOG"/></Root>
  </Loggers>
</Configuration>
```

Same mapping via `org.apache.logging.log4j.core.LogEvent`: ContextData →
`fields` (`trace_id`/`span_id` from the `ThreadContext`), caller when
`includeLocation="true"` and the capture policy allows it, thrown exceptions →
`error`. Trace ids are mirrored into `ThreadContext` through a
`ContextListener`. The plugin is registered by the log4j annotation processor
(`META-INF/.../Log4j2Plugins.dat`).

## Log4j 1.x (legacy)

For applications that still ship `log4j:log4j:1.2.x` and cannot switch the
backend. The appender uses only APIs present in **1.2.11 – 1.2.17**; no
`log4j.properties`/`log4j.xml` migration is needed. Put `golog-all.jar` (or
`golog-core` + `golog-log4j1`) next to the existing `log4j-1.2.x.jar`
(e.g. `WEB-INF/lib`) and add:

```properties
# minimal: endpoint, key and service come from GOLOG_* environment variables
log4j.rootLogger=INFO, GOLOG
log4j.appender.GOLOG=cn.wyeye.golog.log4j1.GologAppender
```

or spell the options out:

```properties
log4j.rootLogger=INFO, GOLOG
log4j.appender.GOLOG=cn.wyeye.golog.log4j1.GologAppender
log4j.appender.GOLOG.endpoint=http://collector.internal:8080
log4j.appender.GOLOG.apiKey=gl_prod_xxx
log4j.appender.GOLOG.service=order-svc
log4j.appender.GOLOG.minLevel=INFO
log4j.appender.GOLOG.maskKeys=password,secret
```

`log4j.xml` (`DOMConfigurator`) works the same way (also tested):

```xml
<appender name="GOLOG" class="cn.wyeye.golog.log4j1.GologAppender">
  <param name="endpoint" value="${golog.endpoint}"/>
  <param name="apiKey" value="gl_prod_xxx"/>
  <param name="service" value="order-svc"/>
</appender>
```

Mapping is the same as the other appenders: `MDC` entries become `fields`
(`trace_id`/`span_id` become the record ids), caller is captured for WARN+ by
default, `ThrowableInformation` becomes `error`, and the current trace ids are
mirrored into `MDC` through a `ContextListener`. Notes specific to log4j 1.x:

- log4j's `${...}` substitution only reads **system properties** (there is no
  `${env:...}`). Prefer omitting `endpoint`/`apiKey`/`service` and using
  `GOLOG_ENDPOINT` / `GOLOG_API_KEY` / `GOLOG_SERVICE`, or pass `-D` flags.
- `traceSampleRatio` is a string property (`0.1`), because log4j 1.x
  `PropertySetter` has no `double` conversion.
- A configured `Layout` is ignored: `msg` is `LoggingEvent.getRenderedMessage()`
  (copied `PatternLayout` blocks from other appenders do not leak timestamps or
  levels into the message).
- `activateOptions()` initialises the client; an appender added with
  `Logger.addAppender()` without activation starts lazily on the first record.
- `close()` shuts down a client it created itself; the JVM shutdown hook
  installed by `Golog.init()` still flushes queued records on normal exit.
- log4j 1.2.11 – 1.2.14 have no `LoggingEvent.getTimeStamp()`; the appender
  falls back to the append-time wall clock there (1.2.15+ uses the event time).

## Single jar (`golog-all`) for legacy and non-Boot projects

`golog-all` is a single artifact for both worlds:

- **vendored deployments** copy `golog-all-0.1.0.jar` into
  `WEB-INF/lib` instead of `golog-core` + one appender jar (+ the filter);
- **Maven projects** that are not Spring Boot (or Boot 1.x, which the starter
  does not support) declare exactly **one** dependency and get exactly one jar
  on the classpath — its published POM is dependency-reduced, so the thin
  `golog-core`/`golog-logback`/`golog-log4j2`/`golog-log4j1`/`golog-servlet-javax`
  jars are **not** pulled in transitively:

```xml
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-all</artifactId>
  <version>0.1.0</version>
</dependency>
```

Spring Boot 2.2–2.7 applications should keep using
`golog-spring-boot2-starter` (also a single dependency, but with
auto-configuration: filter registration, outbound propagation, `@Traced`,
actuator endpoint). `golog-all` contains no auto-configuration: you declare the
appender in the application's own logging configuration, exactly like below.

Build (`mvn -B verify` builds it as part of the reactor):

```
sdk/java/golog-all/target/golog-all-<version>.jar
```

It contains `golog-core`, `golog-logback`, `golog-log4j2`, `golog-log4j1` and
`golog-servlet-javax` (Java 8 bytecode). It contains **no third-party classes**:
logback, log4j 1.x, log4j2 and `javax.servlet` stay exactly as the application
already ships them. The classes that reference a logging backend are only
loaded when that backend is present and the appender is named in its
configuration, so the same jar works for all three backends. The log4j2 plugin
descriptor (`META-INF/.../Log4j2Plugins.dat`) is included and is ignored by
non-log4j2 applications.

```xml
<!-- logback: still the app's logback.xml / logback-spring.xml -->
<appender name="GOLOG" class="cn.wyeye.golog.logback.GologAppender">
  <endpoint>${GOLOG_ENDPOINT}</endpoint>
  <apiKey>${GOLOG_API_KEY}</apiKey>
  <service>order-svc</service>
</appender>
```

```properties
# log4j 1.x: still the app's log4j.properties
log4j.rootLogger=INFO, GOLOG
log4j.appender.GOLOG=cn.wyeye.golog.log4j1.GologAppender
```

The `javax.servlet` filter is in the same jar; register it in `web.xml` only if
you also want request spans (it needs Servlet 3.0+). The jar does **not** contain
the Spring Boot starters or the `jakarta.servlet` filter (JDK 17) — Spring
Boot 2.2+ users should keep the starter, Boot 3 users the thin JDK 17 modules.

Do not add `golog-all` **and** a thin appender jar to the same classpath: the
goLogs classes would be duplicated (harmless but confusing) and the log4j2
plugin would be registered twice.

## Configuration

Every option is available on the appenders with the same name and on
`GologConfig.Builder`; environment variables and system properties are read by
`GologConfig.fromEnv()`.

| Option | Builder / appender | Property | Environment | Default |
|---|---|---|---|---|
| endpoint | `endpoint(String)` | `golog.endpoint` | `GOLOG_ENDPOINT` | required |
| api key | `apiKey(String)` | `golog.api-key` | `GOLOG_API_KEY` | required |
| service | `service(String)` | `golog.service` | `GOLOG_SERVICE` | required; `[A-Za-z0-9._-]{1,128}`, not `.` or `..` |
| instance | `instance(String)` | `golog.instance` | `GOLOG_INSTANCE` | host name |
| env / version | `env`, `version` | `golog.env`, `golog.version` | `GOLOG_ENV`, `GOLOG_VERSION` | empty |
| host | `host(String)` | `golog.host` | `GOLOG_HOST` | host name |
| min level | `minLevel(String)` | `golog.min-level` | `GOLOG_MIN_LEVEL` | `INFO` |
| batch records | `batchMaxRecords(int)` | `golog.batch-max-records` | `GOLOG_BATCH_MAX_RECORDS` | 500 |
| batch bytes | `batchMaxBytes(int)` | `golog.batch-max-bytes` | `GOLOG_BATCH_MAX_BYTES` | 1 MiB |
| flush interval | `flushIntervalMillis(long)` | `golog.flush-interval` | `GOLOG_FLUSH_INTERVAL` | 1s |
| queue size | `queueSize(int)` | `golog.queue-size` | `GOLOG_QUEUE_SIZE` | 10000 |
| compress | `compress(String)` | `golog.compress` | `GOLOG_COMPRESS` | `gzip` |
| timeout | `timeoutMillis(long)` | `golog.timeout` | `GOLOG_TIMEOUT` | 5s |
| max retries | `maxRetries(int)` | `golog.max-retries` | `GOLOG_MAX_RETRIES` | 5 |
| max retry age | `maxRetryAgeMillis(long)` | `golog.max-retry-age` | `GOLOG_MAX_RETRY_AGE` | 2min |
| trace sample ratio | `traceSampleRatio(double)` | `golog.trace-sample-ratio` | `GOLOG_TRACE_SAMPLE_RATIO` | 1.0 |
| always report error spans | `alwaysReportErrorSpans(boolean)` | `golog.always-report-error-spans` | `GOLOG_ALWAYS_REPORT_ERROR_SPANS` | true |
| mask keys | `maskKeys(String)` | `golog.mask-keys` | `GOLOG_MASK_KEYS` | `password,passwd,secret,token,authorization,card` |
| enabled | `enabled(boolean)` | `golog.enabled` | `GOLOG_ENABLED` | true |
| capture caller | `captureCaller(String)` | `golog.capture-caller` | `GOLOG_CAPTURE_CALLER` | `auto` (WARN+) |
| shutdown hook | `shutdownHook(boolean)` | `golog.shutdown-hook` | `GOLOG_SHUTDOWN_HOOK` | true |
| shutdown timeout | `shutdownTimeoutMillis(long)` | `golog.shutdown-timeout` | `GOLOG_SHUTDOWN_TIMEOUT` | 5s |

Duration values accept units (`1s`, `500ms`, `2m`, `1h`) or a plain number of
seconds. Configuration is validated in `GologConfig.Builder.build()`, which
throws `IllegalArgumentException`; logging paths never throw.

## Behaviour

**Queue and drop policy.** A bounded `ArrayBlockingQueue` per record kind;
enqueueing is non-blocking. When the queue is full, `DEBUG`/`INFO` are dropped
and counted; `WARN` and above may use a 10% reserve, then they are dropped and
counted as well. Queue-full, retry and rejected drops are all combined and
reported by the rate-limited self-monitor on `System.err` (one line per 60 s)
and as `fields.dropped` on the next accepted `WARN`+ record (the marker is put
before user fields so the 64-field limit cannot drop it).

**Batching and delivery.** One daemon sender thread (`golog-sender`) batches by
records, bytes and flush interval and POSTs to `/api/v1/ingest/logs`
(`/api/v1/ingest/spans` for spans) with `Authorization: Bearer`, 
`Content-Type: application/json; charset=utf-8`, optional
`Content-Encoding: gzip`, `X-Golog-Batch-Id` and `User-Agent: golog-java/0.1.0`.
`batch_id` is a ULID-shaped generator (48-bit ms + 80 random bits).

| Response | Behaviour |
|---|---|
| `202` | delivered; `rejected[]` entries are counted, never retried |
| `400` | drop the batch, count it, no retry |
| `401`/`403` | drop the batch and pause the sender for 30 s |
| `413` | split the batch in half and retry; a single oversized record is dropped |
| `429` | retry after `Retry-After` (default 1 s); `X-Golog-Reason` is recorded |
| `5xx`/network | exponential backoff `200ms × 2^n` ±20%, capped at 30 s |
| budget exhausted | drop and count after `max_retries` / `max_retry_age` |

Retry memory is bounded (`2 × queue_size × average record size`, minimum one
batch); the oldest retry batch is dropped first. There is no disk spill in v1.

**Lifecycle.** `Golog.init` registers a JVM shutdown hook (unless disabled) that
flushes and closes the client; `Golog.shutdown` / `Golog.close` remove it.
`flush(timeout)` waits until everything queued was handed to the transport
(including pending retries), `close(timeout)` additionally stops accepting
records and joins the sender. Both are idempotent.

**Tracing.** W3C `traceparent` (strict: lowercase hex, version `00`, non-zero
ids), deterministic head sampling by trace id, `Span` with attributes, status,
`recordException`, `updateName` (thread safe, ignored after `end()`),
idempotent `end()` (monotonic duration) and `makeCurrent()`.
Logs always carry `trace_id`/`span_id`; spans are reported only when sampled,
or when they failed and `alwaysReportErrorSpans` is enabled.

**Stats.** `Golog.get().stats()` returns `enqueued`, `droppedQueue`,
`droppedRetry`, `droppedRejected`, `sentBatches`, `sentRecords`, `retries`,
`queued`, `internalErrors` and `lastError`.

## Extension points (servlet / Spring modules)

`golog-core` deliberately exposes what later integration modules need:

```java
Tracer tracer = Golog.get().tracer();

TraceContext remote = tracer.extract(name -> request.getHeader(name)); // null if absent/invalid
Span server = tracer.startServerSpan("POST /orders", remote);           // continues remote trace
try (Scope ignored = server.makeCurrent()) {
    tracer.inject(server.context(), (name, value) -> response.setHeader(name, value));
    // ... application code; logs carry trace_id/span_id
} finally {
    server.end();
}

Span client = tracer.startClientSpan("GET /inventory");  // child of current span
tracer.inject(client.context(), (name, value) -> httpRequest.setHeader(name, value));
client.end();

// Response header for browser/gateway correlation:
response.setHeader(Tracer.HEADER_TRACE_ID_RESPONSE, server.traceId());

// Mirror ids into other frameworks:
TraceContextHolder.addListener((previous, current) -> { /* ... */ });

// Async propagation:
executor.submit(TraceContextHolder.wrap(task));   // Runnable
pool.submit(TraceContextHolder.wrap(callable));   // Callable
Executor wrapped = TraceContextHolder.wrap(executor);

// Property-source binding (Spring @ConfigurationProperties style):
GologConfig cfg = GologConfig.builder()
        .set("golog.endpoint", endpoint)
        .set("golog.trace-sample-ratio", "0.1")
        .build();
```

Constants: `Tracer.HEADER_TRACEPARENT` (`"traceparent"`) and
`Tracer.HEADER_TRACE_ID_RESPONSE` (`"X-Trace-Id"`) — also available on
`TraceContext`.

`Span.context()` returns the `TraceContext` of the span;
`Tracer.currentContext()`/`currentSpan()` return the thread's current values.

## Servlet filter (Spring MVC / plain servlet, no Boot)

`golog-servlet-javax` and `golog-servlet-jakarta` contain the same class,
`cn.wyeye.golog.servlet.{javax,jakarta}.GologFilter`. Pick the module that
matches your container (`javax.servlet` for Tomcat 9 / Jetty 9-10 / Boot 2.x,
`jakarta.servlet` for Tomcat 10.1+ / Boot 3.x).

Per request it

1. extracts the strict W3C `traceparent` (an inbound trace is continued,
   otherwise a new root trace is started and sampled by
   `trace_sample_ratio`);
2. starts a **SERVER** span named `<METHOD> <route>` (provisionally the request
   URI, or your `RouteNamer`) and makes it current, so `GologAppender`, logback
   `MDC` and Log4j2 `ThreadContext` see `trace_id`/`span_id`; when the chain
   ran, the span is **renamed** to `<METHOD> <bestMatchingPattern>` (via
   `Span.updateName`) so span names stay low cardinality;
3. sets the `X-Trace-Id` response header **before** the chain runs;
4. records `http.method`, `http.target` (path only, no query/userinfo), `http.route` (when a route template is known) and `http.status_code`;
   `>= 500` and thrown exceptions mark the span ERROR (exceptions are re-thrown
   unchanged);
5. for asynchronous requests (`isAsyncStarted()`) ends the span from an
   `AsyncListener` (`onComplete`/`onError`/`onTimeout`) instead of the filter
   thread.

The filter never breaks a request: every SDK interaction is guarded by
`catch (Throwable)`, and when no client is initialised (`Golog.get()` returns
the disabled instance) it is a pass-through. Only `REQUEST` dispatches create a
span; `ASYNC`/`ERROR` dispatches belong to the original span.

### `web.xml`

```xml
<filter>
  <filter-name>golog</filter-name>
  <filter-class>cn.wyeye.golog.servlet.javax.GologFilter</filter-class>
  <!-- optional: comma separated ant-style patterns, replaces the defaults -->
  <init-param>
    <param-name>excludePaths</param-name>
    <param-value>/actuator/**,/health,/static/**,*.css,*.js</param-value>
  </init-param>
  <!-- optional: your own cn.wyeye.golog.servlet.javax.RouteNamer -->
  <init-param>
    <param-name>routeNamer</param-name>
    <param-value>com.acme.MyRouteNamer</param-value>
  </init-param>
</filter>
<filter-mapping>
  <filter-name>golog</filter-name>
  <url-pattern>/*</url-pattern>
  <dispatcher>REQUEST</dispatcher>
  <dispatcher>ASYNC</dispatcher>
</filter-mapping>
```

The filter uses `Golog.get()`, so initialise the client before the first request
(e.g. in a `ServletContextListener`) or let `GologAppender` create it from
`logback.xml`.

### Java config (`AbstractAnnotationConfigDispatcherServletInitializer`)

```java
public class WebAppInitializer extends AbstractAnnotationConfigDispatcherServletInitializer {
    @Override
    protected Filter[] getServletFilters() {
        GologFilter filter = new GologFilter();           // or new GologFilter(Golog.get())
        filter.setExcludePaths("/actuator/**", "/health", "*.css");
        filter.setRouteNamer(request -> request.getRequestURI()
                .replaceAll("[0-9a-f]{8,}", ":id"));      // low-cardinality routes
        return new Filter[]{filter};
    }
    @Override protected Class<?>[] getRootConfigClasses() { return null; }
    @Override protected Class<?>[] getServletConfigClasses() { return new Class<?>[]{WebConfig.class}; }
    @Override protected String[] getServletMappings() { return new String[]{"/"}; }
}
```

Notes:

- `http.route` and the span **name** use Spring MVC's
  `HandlerMapping.bestMatchingPattern` request attribute when it exists (it is
  only set **after** the handler mapping ran, i.e. when the span ends): the span
  is renamed to `<METHOD> <pattern>` through `Span.updateName`. Without a
  pattern the provisional name (request URI or your `RouteNamer`) is kept, so a
  `RouteNamer` still gives you pattern-like names outside Spring MVC.
- Default excludes: `/actuator/**`, `/health`, `/healthz`, `/readyz`, `/livez`,
  `/metrics`, `/favicon.ico` and the static file extensions `css, js, map, png,
  jpg, jpeg, gif, ico, svg, woff, woff2, ttf, eot`.
- `ExcludeMatcher` (same module) is the ant-style matcher used for the list: it
  supports exact paths, `*.ext` suffixes, `/prefix/**` and single-segment `*`
  wildcards.

## Spring Boot starters

Two starters, identical feature set, different baselines:

| Starter | Spring Boot | Servlet API | JDK | Auto-configuration metadata |
|---|---|---|---|---|
| `golog-spring-boot2-starter` | 2.7.18 | `javax.servlet` | 8+ | `...AutoConfiguration.imports` **and** `spring.factories` |
| `golog-spring-boot3-starter` | 3.2.5 | `jakarta.servlet` | 17+ | `...AutoConfiguration.imports` |

**Compatibility.** Only the versions in the table are built and tested against
(the BOMs pinned in `pom.xml`: `spring.boot2.version` 2.7.18,
`spring.boot3.version` 3.2.5). Spring Boot 2.4–2.6 and 3.0/3.1/3.3+ have **not**
been tested; they may work but verify in a test environment first. Logback is
tested on 1.2.13 (default) and 1.4.14 (`-Plogback14`), Log4j2 on 2.21.1 (2.17.2+
is the declared floor). Published releases are distributed via Maven Central
(see [docs/release.md](../../docs/release.md)); for local SNAPSHOT development
run `mvn -B install` here. One-page onboarding: [docs/sdk-quickstart.md](../../docs/sdk-quickstart.md).

```yaml
golog:
  endpoint: ${GOLOG_ENDPOINT}     # required, otherwise the starter stays inactive
  api-key: ${GOLOG_API_KEY}
  service: order-svc              # default: spring.application.name
  env: prod                       # default: first active profile
  trace-sample-ratio: 0.1
  web:
    exclude-paths: [/actuator/**, /health]
  client:
    rest-template: {enabled: true}
    web-client:   {enabled: true}
    feign:        {enabled: true}
    ok-http:      {enabled: true}
  appender: {enabled: true}
```

What the starter does when `golog.endpoint` is set and `golog.enabled` is not
`false`:

| Auto-configuration | Effect |
|---|---|
| `GologAutoConfiguration` | `Golog.initOrReuse(...)` → a bean (`initOrReuse` shares a client that the logging bootstrap already created from an identical configuration, instead of shutting it down); `GologShutdown` flushes/closes on context close (`golog.shutdown-timeout`, default 5s) |
| `GologInactiveAutoConfiguration` | logs **one** info line when no client could be created; nothing else is registered |
| `GologWebAutoConfiguration` | registers `GologFilter` on `/*` for `REQUEST`+`ASYNC` with `Ordered.HIGHEST_PRECEDENCE + 10` (servlet apps only) |
| `GologLogbackAutoConfiguration` / `GologLog4j2AutoConfiguration` | attaches the appender to the root logger at bean-creation time, reusing the same client; detached on shutdown |
| `GologRestTemplateAutoConfiguration` | `RestTemplateCustomizer` + `BeanPostProcessor` for every `RestTemplate` |
| `GologWebClientAutoConfiguration` | `WebClientCustomizer` adding the exchange filter |
| `GologFeignAutoConfiguration` | `feign.RequestInterceptor` (propagation) + `feign.Capability` (CLIENT spans with status) |
| `GologOkHttpAutoConfiguration` | `okhttp3.Interceptor` bean (add it to your `OkHttpClient`) |
| `GologAsyncAutoConfiguration` | `TaskDecorator` + `ThreadPoolTaskExecutorCustomizer` for Boot's `applicationTaskExecutor`/`@Async` |
| `GologAopAutoConfiguration` | `TracedAspect` for `@Traced` (requires AspectJ / `spring-boot-starter-aop`) |
| `GologEndpointAutoConfiguration` | read-only `/actuator/golog` endpoint (enqueue/drop/send counters) |

Property reference (every core option plus the integration switches; durations
accept `1s`, `500ms`, `2m` or a plain number of milliseconds):

| Property | Default | Meaning |
|---|---|---|
| `golog.enabled` | `true` | master switch |
| `golog.endpoint` | – | collector base URL (required to activate) |
| `golog.api-key` | – | ingest key |
| `golog.service` | `spring.application.name` | service name |
| `golog.instance` | host name | instance name |
| `golog.env` | first active profile | environment label |
| `golog.version` | `BuildProperties.version` | version |
| `golog.host` | host name | host in the resource block |
| `golog.min-level` | `INFO` | drop records below this level |
| `golog.batch-max-records` | `500` | records per batch (1..5000) |
| `golog.batch-max-bytes` | `1MiB` | uncompressed bytes per batch |
| `golog.flush-interval` | `1s` | partial batch flush interval |
| `golog.queue-size` | `10000` | bounded queue capacity |
| `golog.compress` | `gzip` | `gzip`/`none` |
| `golog.timeout` | `5s` | HTTP timeout per attempt |
| `golog.max-retries` | `5` | retries per batch |
| `golog.max-retry-age` | `2m` | max age of a retried batch |
| `golog.trace-sample-ratio` | `1.0` | root span sampling |
| `golog.always-report-error-spans` | `true` | report unsampled ERROR spans |
| `golog.mask-keys` | `password,passwd,secret,token,authorization,card` | masked field names |
| `golog.capture-caller` | `auto` | `auto`/`always`/`never` |
| `golog.shutdown-hook` | `true` | JVM shutdown hook inside the core |
| `golog.shutdown-timeout` | `5s` | flush budget on context close |
| `golog.web.enabled` | `true` | register the servlet filter |
| `golog.web.exclude-paths` | built-in list | ant-style exclusion list; `[]` traces everything |
| `golog.client.enabled` | `true` | master switch of all outbound integrations |
| `golog.client.rest-template.enabled` | `true` | RestTemplate interceptor |
| `golog.client.web-client.enabled` | `true` | WebClient filter |
| `golog.client.feign.enabled` | `true` | Feign interceptor + capability |
| `golog.client.ok-http.enabled` | `true` | OkHttp interceptor bean |
| `golog.appender.enabled` | `true` | attach the appender programmatically |
| `golog.async.enabled` | `true` | task decorator + executor customizer |
| `golog.aop.enabled` | `true` | `@Traced` aspect |

`META-INF/additional-spring-configuration-metadata.json` ships descriptions and
defaults, so IDEs autocomplete every property.

### Earliest log statements (`logback-spring.xml`)

The programmatic appender is attached when the beans are created; log statements
from earlier phases (environment preparation, `ApplicationContext` bootstrap)
are missed. To capture **everything**, declare the appender in
`logback-spring.xml` instead: the appender initialises the client during logging
bootstrap and the starter then **reuses** it (`Golog.initOrReuse`; identical
configuration required — any differing `golog.*` option replaces the client, and
the appender picks the new one up per record):

```xml
<configuration>
  <appender name="GOLOG" class="cn.wyeye.golog.logback.GologAppender">
    <endpoint>${GOLOG_ENDPOINT}</endpoint>
    <apiKey>${GOLOG_API_KEY}</apiKey>
    <service>${spring.application.name:-order-svc}</service>
    <minLevel>INFO</minLevel>
  </appender>
  <root level="INFO">
    <appender-ref ref="CONSOLE"/>
    <appender-ref ref="GOLOG"/>
  </root>
</configuration>
```

(and set `golog.appender.enabled=false` to avoid attaching a second appender).

### `@Traced`

```java
@Service
class OrderService {
    @Traced("OrderService.place")                       // span name
    public String place(long id) { ... }

    @Traced(name = "inventory.reserve", kind = SpanKind.CLIENT)
    public CompletableFuture<String> reserve(long sku) { ... }   // ends on completion
}
```

Exceptions mark the span ERROR and are re-thrown; the span is current while the
method runs, so logs inside carry its ids. Add `spring-boot-starter-aop` to
enable it.

### Alternative: OpenTelemetry Java Agent

If you only need traces (no goLogs-format logs), the zero-code path is the
OpenTelemetry Java Agent exporting OTLP to the Collector
([docs/sdk-design.md](../../docs/sdk-design.md) §3):

```bash
export OTEL_SERVICE_NAME=order-svc
export OTEL_EXPORTER_OTLP_ENDPOINT=https://logs.example.com
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <ingest-key>"
java -javaagent:opentelemetry-javaagent.jar -jar app.jar
```

The Collector accepts OTLP/HTTP on `/v1/logs` and `/v1/traces` and translates it
into the goLogs model ([docs/protocol.md](../../docs/protocol.md) §8). Do not run
the agent and this starter at the same time (double spans).

### Troubleshooting

- **No spans?** Check that `golog.endpoint` is set (without it the starter logs
  one info line and stays inactive), that the client is enabled
  (`golog.enabled`), and that the trace is sampled
  (`golog.trace-sample-ratio`, or the inbound `traceparent` flags `01`). Error
  spans are still reported when `always-report-error-spans=true`.
- **No logs?** `golog.min-level` drops lower levels; the bounded queue drops
  records when full (visible in `/actuator/golog` as `dropped_queue` and in the
  self-monitor line on `stderr`). Check `capture-caller` if `caller` is empty.
- **`trace_id`/`span_id` missing in your pattern?** The appender mirrors the ids
  into logback `MDC` / log4j2 `ThreadContext` under exactly `trace_id` and
  `span_id` (`%X{trace_id}` / `%X{span_id}`). The filter must run before the log
  statement (it registers them via the core `ContextListener`).
- **Async work without ids?** Use the starter's `TaskDecorator` (automatic for
  `@Async`/Boot's `ThreadPoolTaskExecutor`) or
  `TraceContextHolder.wrap(runnable)` for your own pools.
- **RestTemplate not propagated?** Templates built by `RestTemplateBuilder` and
  plain `new RestTemplate()` beans are covered; a template created outside the
  container needs `new GologRestTemplateCustomizer(interceptor).customize(rt)`.
- **Feign spans have no status?** Use `GologFeignCapability` (registered as a
  bean) so the `feign.Client` is decorated; a bare `RequestInterceptor` only
  propagates the caller's context.
- **Nothing reaches the collector?** Look at
  `/actuator/golog`: `last_error`, `dropped_*`, `sent_records`. A `401/403`
  pauses the sender for 30s, `5xx`/network errors are retried with exponential
  backoff.
- **Reactive (WebFlux) server requests?** Not traced by this task: the starter
  registers no `WebFilter`; WebClient *outbound* propagation works.

## Known limitations (v1)

- `tracestate` is propagated opaquely on inbound and outbound requests; it is
  never parsed, reordered or trimmed. (The SDK does not merge vendor lists.)
- Truncation is applied silently: the protocol v1 record schema has no
  `flags.truncated` field.
- No disk spill: records accepted into the queue are lost if the JVM dies.
- The HTTP transport uses `HttpURLConnection` only (no JDK 11 `HttpClient`
  adaptation); it is keep-alive friendly but does not implement HTTP/2.
- `caller` for logback/log4j2/log4j1 uses the framework's caller data (only computed
  when the capture policy allows it / `includeLocation="true"`).
- The core JSON reader is intentionally minimal (used for responses and tests),
  not a general-purpose parser.
- Servlet SERVER span names start as the request URI (or the configured
  `RouteNamer`) and are renamed to the Spring MVC handler pattern once the
  dispatcher ran (`Span.updateName`); `http.route` carries the same pattern.
- No WebFlux server-side filter (`WebFilter`) yet; reactive applications get the
  client-side integrations only ([docs/sdk-design.md](../../docs/sdk-design.md) §3).
- Feign: a plain `feign.RequestInterceptor` cannot observe the response, so the
  CLIENT span with status is created by `GologFeignClient`
  (via `GologFeignCapability`). Spring Cloud OpenFeign applies the starter's
  `Capability` bean; with plain `feign-core` add
  `.addCapability(new GologFeignCapability(golog))`.
- `WebClient` calls start their CLIENT span from the context of the assembling
  thread; Reactor context propagation of the goLogs thread local is not
  implemented.
- The Spring Boot starters integrate logback and log4j2 only: a Boot 2/3
  application that still runs on log4j 1.x must declare
  `golog-log4j1` explicitly in `log4j.properties` (the starter does not attach
  it).
- The log4j2 installer only instruments a real Log4j2 backend; with logback plus
  `log4j-to-slf4j` (the default Boot setup) it is a no-op.

## Conformance tests

`golog-core/src/test/java/cn/wyeye/golog/internal/ConformanceTest.java` drives the
encoder with the shared vectors (record encoding, omission rules, level
mapping, `traceparent` parsing/formatting), so all SDKs speak the same wire
format.
