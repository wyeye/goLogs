package cn.wyeye.golog.internal;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * A fake goLogs Collector for tests: an in-process {@link HttpServer} that
 * records every request and answers through a pluggable handler.
 */
public final class FakeCollector implements AutoCloseable {

    private static final Charset UTF_8 = Charset.forName("UTF-8");

    /** One received request, already decoded. */
    public static final class Request {

        /** Request path, e.g. {@code /api/v1/ingest/logs}. */
        public final String path;
        /** HTTP method. */
        public final String method;
        /** {@code Authorization} header. */
        public final String authorization;
        /** {@code X-Golog-Batch-Id} header. */
        public final String batchId;
        /** {@code User-Agent} header. */
        public final String userAgent;
        /** {@code Content-Encoding} header. */
        public final String contentEncoding;
        /** {@code Content-Type} header. */
        public final String contentType;
        /** Compressed payload as received. */
        public final byte[] payload;
        /** Uncompressed JSON body. */
        public final byte[] body;
        /** Uncompressed body text. */
        public final String bodyText;
        /** Parsed JSON body. */
        public final Map<String, Object> json;

        Request(String path, String method, String authorization, String batchId, String userAgent,
                String contentEncoding, String contentType, byte[] payload, byte[] body) {
            this.path = path;
            this.method = method;
            this.authorization = authorization;
            this.batchId = batchId;
            this.userAgent = userAgent;
            this.contentEncoding = contentEncoding;
            this.contentType = contentType;
            this.payload = payload;
            this.body = body;
            this.bodyText = new String(body, UTF_8);
            Map<String, Object> parsed;
            try {
                parsed = Json.parseObject(this.bodyText);
            } catch (RuntimeException e) {
                parsed = new LinkedHashMap<String, Object>();
            }
            this.json = parsed;
        }

        /** {@code logs} or {@code spans} of the body. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> records() {
            Object records = json.get("logs");
            if (!(records instanceof List)) {
                records = json.get("spans");
            }
            List<Map<String, Object>> out = new ArrayList<Map<String, Object>>();
            if (records instanceof List) {
                for (Object o : (List<?>) records) {
                    if (o instanceof Map) {
                        out.add((Map<String, Object>) o);
                    }
                }
            }
            return out;
        }

        /** Parsed {@code resource} block. */
        @SuppressWarnings("unchecked")
        public Map<String, Object> resource() {
            Object r = json.get("resource");
            return r instanceof Map ? (Map<String, Object>) r : new LinkedHashMap<String, Object>();
        }

        /** {@code batch_id} from the body. */
        public String bodyBatchId() {
            Object id = json.get("batch_id");
            return id == null ? null : String.valueOf(id);
        }

        /** Pattern of request fields for assertions/debugging. */
        @Override
        public String toString() {
            return method + " " + path + " batch=" + batchId + " records=" + records().size();
        }
    }

    /** Response returned by a test handler. */
    public static final class Response {

        /** HTTP status. */
        public int status = 202;
        /** Response body. */
        public String body = "";
        /** Response headers. */
        public final Map<String, String> headers = new LinkedHashMap<String, String>();

        /** A response with the given status and empty body. */
        public static Response status(int status) {
            Response r = new Response();
            r.status = status;
            return r;
        }

        /** A 202 response with an {@code accepted} count. */
        public static Response accepted(int accepted) {
            Response r = new Response();
            r.status = 202;
            r.body = "{\"accepted\":" + accepted + ",\"dropped\":0,\"rejected\":[]}";
            return r;
        }
    }

    /** Request handler. */
    public interface Handler {
        Response handle(Request request) throws Exception;
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final List<Request> requests = Collections.synchronizedList(new ArrayList<Request>());
    private volatile Handler handler;

    /** Starts the server on an ephemeral port. */
    public FakeCollector() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext("/", this::handle);
        server.start();
    }

    private void handle(HttpExchange exchange) throws IOException {
        byte[] payload;
        try (InputStream in = exchange.getRequestBody()) {
            payload = readAll(in);
        }
        String encoding = exchange.getRequestHeaders().getFirst("Content-Encoding");
        byte[] body;
        try {
            body = encoding != null && encoding.toLowerCase().contains("gzip")
                    ? HttpTransport.gunzip(payload) : payload;
        } catch (IOException e) {
            body = new byte[0];
        }
        Request request = new Request(
                exchange.getRequestURI().getPath(),
                exchange.getRequestMethod(),
                exchange.getRequestHeaders().getFirst("Authorization"),
                exchange.getRequestHeaders().getFirst("X-Golog-Batch-Id"),
                exchange.getRequestHeaders().getFirst("User-Agent"),
                encoding,
                exchange.getRequestHeaders().getFirst("Content-Type"),
                payload,
                body);
        requests.add(request);
        Response response;
        Handler h = handler;
        if (h == null) {
            response = Response.accepted(request.records().size());
        } else {
            try {
                response = h.handle(request);
            } catch (Exception e) {
                response = Response.status(500);
                response.body = "{\"error\":{\"code\":\"TEST\",\"message\":\"" + e + "\"}}";
            }
            if (response == null) {
                response = Response.accepted(request.records().size());
            }
        }
        byte[] out = response.body == null ? new byte[0] : response.body.getBytes(UTF_8);
        for (Map.Entry<String, String> header : response.headers.entrySet()) {
            exchange.getResponseHeaders().set(header.getKey(), header.getValue());
        }
        exchange.sendResponseHeaders(response.status, out.length == 0 ? -1 : out.length);
        if (out.length > 0) {
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(out);
            }
        }
        exchange.close();
    }

    private static byte[] readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = in.read(buf)) > 0) {
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    /** Base URL without trailing slash. */
    public String endpoint() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    /** Replaces the request handler. */
    public FakeCollector handler(Handler handler) {
        this.handler = handler;
        return this;
    }

    /** Snapshot of all received requests. */
    public List<Request> requests() {
        synchronized (requests) {
            return new ArrayList<Request>(requests);
        }
    }

    /** Number of received requests. */
    public int requestCount() {
        return requests.size();
    }

    /** Clears received requests and the handler override. */
    public void reset() {
        requests.clear();
        handler = null;
    }

    /** Waits until at least {@code count} requests were received. */
    public boolean awaitRequests(int count, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (requests.size() >= count) {
                return true;
            }
            sleep(2);
        }
        return requests.size() >= count;
    }

    /** Waits until at least one request was received and returns the first. */
    public Request awaitFirstRequest(long timeoutMillis) {
        awaitRequests(1, timeoutMillis);
        List<Request> snapshot = requests();
        return snapshot.isEmpty() ? null : snapshot.get(0);
    }

    /** Total number of log/span records received across all batches. */
    public int recordsReceived() {
        int total = 0;
        for (Request r : requests()) {
            total += r.records().size();
        }
        return total;
    }

    /** Convenience: sleeps without checked exceptions in tests. */
    public static void sleep(long millis) {
        try {
            Thread.sleep(Math.max(0L, millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
        try {
            executor.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
