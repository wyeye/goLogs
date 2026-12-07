package cn.wyeye.golog.spring.boot3;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Tiny HTTP server used to test the outbound client integrations: records the
 * received method, path and headers, and answers with a configurable status.
 */
final class RecordingHttpServer implements AutoCloseable {

    /** One received request. */
    static final class Record {
        final String method;
        final String path;
        final Map<String, String> headers;
        final Map<String, List<String>> headerValues;

        Record(String method, String path, Map<String, String> headers,
               Map<String, List<String>> headerValues) {
            this.method = method;
            this.path = path;
            this.headers = headers;
            this.headerValues = headerValues;
        }

        String header(String name) {
            List<String> values = headerValues(name);
            return values.isEmpty() ? null : values.get(0);
        }

        int headerCount(String name) {
            return headerValues(name).size();
        }

        private List<String> headerValues(String name) {
            for (Map.Entry<String, List<String>> entry : headerValues.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
                    return entry.getValue();
                }
            }
            return Collections.emptyList();
        }
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final List<Record> requests = Collections.synchronizedList(new ArrayList<Record>());
    private volatile int status = 200;

    RecordingHttpServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext("/", this::handle);
        server.start();
    }

    private void handle(HttpExchange exchange) throws IOException {
        Map<String, String> headers = new LinkedHashMap<String, String>();
        Map<String, List<String>> headerValues = new LinkedHashMap<String, List<String>>();
        for (Map.Entry<String, List<String>> entry : exchange.getRequestHeaders().entrySet()) {
            if (!entry.getValue().isEmpty()) {
                List<String> values = new ArrayList<String>(entry.getValue());
                headerValues.put(entry.getKey(), values);
                headers.put(entry.getKey(), values.get(0));
            }
        }
        requests.add(new Record(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
                headers, headerValues));
        byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
        exchange.close();
    }

    void status(int status) {
        this.status = status;
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    int port() {
        return server.getAddress().getPort();
    }

    List<Record> requests() {
        synchronized (requests) {
            return new ArrayList<Record>(requests);
        }
    }

    Record awaitRequest(long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            List<Record> snapshot = requests();
            if (!snapshot.isEmpty()) {
                return snapshot.get(0);
            }
            BootTestSupport.sleep(5);
        }
        throw new AssertionError("no request received within " + timeoutMillis + "ms");
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
