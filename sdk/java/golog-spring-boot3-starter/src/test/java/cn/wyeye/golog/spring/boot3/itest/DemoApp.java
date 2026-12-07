package cn.wyeye.golog.spring.boot3.itest;

import cn.wyeye.golog.TraceContext;
import cn.wyeye.golog.TraceContextHolder;
import cn.wyeye.golog.spring.Traced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import java.util.concurrent.CompletableFuture;

/**
 * Minimal Spring Boot application used by the starter integration test. It is
 * not a {@code @Configuration} of the module (component scanning is limited to
 * this package).
 */
@SpringBootApplication
@EnableAsync
class DemoApp {
}

/** Controller exercising the servlet filter, RestTemplate, @Traced and @Async. */
@RestController
class HelloController {

    private static final Logger LOG = LoggerFactory.getLogger(HelloController.class);

    private final RestTemplate restTemplate;
    private final OrderService orderService;
    private final AsyncWorker asyncWorker;
    private final Environment environment;

    HelloController(RestTemplateBuilder builder, OrderService orderService, AsyncWorker asyncWorker,
                    Environment environment) {
        this.restTemplate = builder.build();
        this.orderService = orderService;
        this.asyncWorker = asyncWorker;
        this.environment = environment;
    }

    /**
     * The random port is only published when the web server starts, i.e. after
     * this bean is created; resolve it lazily per request.
     */
    private String baseUrl() {
        return "http://127.0.0.1:" + environment.getProperty("local.server.port");
    }

    /** Plain endpoint that logs. */
    @GetMapping("/hello")
    String hello() {
        LOG.info("hello from controller");
        return "hello";
    }

    /** Calls {@code /hello} on the same application (CLIENT -> SERVER in one trace). */
    @GetMapping("/call")
    String call() {
        String body = restTemplate.getForObject(baseUrl() + "/hello", String.class);
        String order = orderService.place(7L);
        return "call:" + body + ":" + order;
    }

    /** Runs a {@code @Async} task and returns the trace id seen on the worker thread. */
    @GetMapping("/async")
    String async() {
        CompletableFuture<String> future = asyncWorker.work();
        return "async:" + future.join();
    }
}

/** Traced service (INTERNAL span through the {@code @Traced} aspect). */
@Service
class OrderService {

    @Traced("OrderService.place")
    public String place(long id) {
        return "order-" + id;
    }
}

/** Async worker that reports the trace context it sees. */
@Service
class AsyncWorker {

    private static final Logger LOG = LoggerFactory.getLogger(AsyncWorker.class);

    @Async
    public CompletableFuture<String> work() {
        TraceContext context = TraceContextHolder.current();
        String traceId = context == null ? "none" : context.traceId();
        LOG.info("async work in trace {}", traceId);
        return CompletableFuture.completedFuture(traceId);
    }
}
