# goLogs cross-language examples

Four services that talk to one `golog-server` and to each other:

| Directory | Stack |
|---|---|
| [`java-gateway`](java-gateway) | Spring Boot 3.2.5 / JDK 17, `golog-spring-boot3-starter` |
| [`java-legacy`](java-legacy) | Spring Boot 2.7.18 / JDK 8 bytecode + JDK 8 runtime, `golog-spring-boot2-starter` |
| [`go-inventory`](go-inventory) | Go `net/http` + the Go SDK (slog handler, middleware, client transport) |
| [`py-pricing`](py-pricing) | Flask + the Python SDK (logging handler, Flask integration) |

How to run each service by hand, what to look at in the UI, and what
`make e2e` asserts: see [docs/examples.md](../docs/examples.md).
