# SDK 接入一页纸

面向业务方：从拿到 Key 到确认日志进来，一页走完。细节见各 SDK README（[Go](../sdk/go/README.md) / [Java](../sdk/java/README.md) / [Python](../sdk/python/README.md) / [Node.js](../sdk/node/README.md)）与 [sdk-design.md](sdk-design.md)；Java 若可以挂 OTel Agent，优先看 [protocol.md](protocol.md) §8 的零代码方案。

## 1. 签发采集 Key（平台管理员）

```bash
TOKEN=<console_token>; API=https://<collector>/api/v1
APP=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"order-svc"}' $API/apps | jq -r .id)
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"env":"prod"}' $API/apps/$APP/keys | jq -r .plaintext     # gl_prod_xxx
```

- Key 明文**只在创建时返回一次**，丢了只能吊销重签（`DELETE /apps/{id}/keys/{keyId}`）。
- 业务方拿到后放进配置中心/Secret，不要进代码仓库。

## 2. 必需配置（三项）

| 配置 | 环境变量 | 说明 |
|---|---|---|
| endpoint | `GOLOG_ENDPOINT` | Collector 基址，`http(s)://host:port`（不含 `/api/v1`） |
| api_key | `GOLOG_API_KEY` | 第 1 步的 Key |
| service | `GOLOG_SERVICE` | 服务名，1..128 字符 `[A-Za-z0-9._-]`；控制台按它聚合 |

建议同时设置 `GOLOG_VERSION`（发布版本，会出现在服务的实例列表里）。`GOLOG_ENV` 可选：目前服务端只把它存进服务实例元数据，控制台和查询接口**暂不展示、也不能按它筛选**；要区分环境，请用不同的 `service` 名，或为各环境单独创建应用/Key。Spring Boot 用 `golog.endpoint` / `golog.api-key` / `golog.service`，环境变量同样生效；缺 endpoint 时 starter **不启用**（不会报错，容易误以为接通）。

## 3. 依赖与最小代码

### 获取方式与发布渠道

发布流程与首次打标配置见 [release.md](release.md)。

| 语言 | 公网安装（推荐） | 本地源码安装（开发调试） |
|---|---|---|
| Go | `go get github.com/wyeye/goLogs/sdk/go@v0.1.0`（Gin 适配：`github.com/wyeye/goLogs/sdk/go/middleware/gin@v0.1.0`） | `go get github.com/wyeye/goLogs/sdk/go@<commit>` 或本地 `replace` |
| Java | Maven Central：`io.github.wyeye:*:0.1.0`（单 jar 下载见 GitHub Releases） | 在 `sdk/java` 执行 `mvn -B install`（JDK 17）装入本地仓库 |
| Python | PyPI：`pip install golog-sdk`（可选 extras：`[flask]`/`[django]`/`[fastapi]`/`[requests]`/`[httpx]`/`[aiohttp]`） | `pip install ./sdk/python` |
| Node.js | GitHub Packages：`npm i @wyeye/golog-sdk`（`.npmrc` 需 `@wyeye:registry=https://npm.pkg.github.com` 与带 `read:packages` 权限的 `//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}`，公开包同样需要 Token；核心零依赖，pino/Fastify/Express/fetch 适配用子路径导入。免登录可选 `sdk/node/v0.1.0` Release 的 `wyeye-golog-sdk-0.1.0.tgz`，包名与导入路径仍为 `@wyeye/golog-sdk`） | `cd sdk/node && npm ci && npm run build && npm pack`，再 `npm install <生成的 wyeye-golog-sdk-0.1.0.tgz>` |

### Go（Go ≥ 1.23）

完整的最小可运行示例（`net/http`；先 `export GOLOG_ENDPOINT=... GOLOG_API_KEY=... GOLOG_SERVICE=order-svc`）：

```go
package main

import (
	"log"
	"log/slog"
	"net/http"
	"time"

	golog "github.com/wyeye/goLogs/sdk/go"
	"github.com/wyeye/goLogs/sdk/go/middleware/nethttp"
)

func main() {
	cfg, err := golog.ConfigFromEnv() // 读 GOLOG_*；也可直接构造 golog.Config{...}
	if err != nil {
		log.Fatal(err)
	}
	cl, err := golog.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close(5 * time.Second) // 必须自己写，见 §4（注意 log.Fatal/os.Exit 会跳过 defer）
	slog.SetDefault(slog.New(cl.Handler()))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
		slog.WarnContext(r.Context(), "hello goLogs") // WARN+ 秒级可查，用于验证接通
		w.Write([]byte("ok"))
	})

	// 路由名取自 ServeMux 模式（如 "GET /ping"）
	log.Println(http.ListenAndServe(":8081", nethttp.Middleware(cl)(mux)))
}
```

Gin 只需换中间件（独立 module：`go get github.com/wyeye/goLogs/sdk/go/middleware/gin`），路由名取自 `c.FullPath()`，如 `/orders/:id`：

```go
import gologgin "github.com/wyeye/goLogs/sdk/go/middleware/gin"

r := gin.New()
r.Use(gologgin.Middleware(cl))
```

- 使用 chi/gorilla 等非 ServeMux 路由时，`nethttp.Middleware` 必须加 `WithRouteFunc(...)` 返回路由模板，否则 span 名退化为原始路径（`/orders/12345`），名称基数会爆。
- 出站调用用 `golog.WrapTransport(http.DefaultTransport)` 传播 `traceparent`。

### Java

Java 有三条路径，**先按项目类型选一条**（不要混用，尤其不要同时放 starter 和 `golog-all`）：

| 项目类型 | 依赖（groupId `io.github.wyeye`） | JDK | 接入方式 |
|---|---|---|---|
| **A. Spring Boot 2.x**（2.2–2.7，测试基线 2.7.18） | `golog-spring-boot2-starter` | 8+ | 加依赖 + `application.yml`，自动装配 |
| **B. Spring Boot 3.x**（测试基线 3.2.5） | `golog-spring-boot3-starter` | **17+** | 同上 |
| **C. 非 Boot**（Spring MVC / 纯 Servlet / 老 WAR / Boot 1.x） | `golog-all`（单 jar） | 8+ | 在日志配置里声明 appender，请求 span 需手动注册 filter |
| 只要链路、不改应用 | OTel Java Agent（见 D） | 8+ | 启动参数，零代码 |

三条路径的版本号都用同一个（当前 `0.1.0`）。通用前提：`GOLOG_ENDPOINT` / `GOLOG_API_KEY` / `GOLOG_SERVICE` 已作为环境变量注入。

#### A. Spring Boot 2.x

```xml
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-spring-boot2-starter</artifactId>
  <version>0.1.0</version>
</dependency>
```

```yaml
# application.yml
golog:
  endpoint: ${GOLOG_ENDPOINT}          # 必填；缺失时 starter 静默不启用
  api-key: ${GOLOG_API_KEY}
  service: order-svc                   # 缺省取 spring.application.name
  version: 1.4.2                       # 可选；缺省取 BuildProperties.version
```

#### B. Spring Boot 3.x

与 A 完全一致，只把依赖换成 `golog-spring-boot3-starter`（`jakarta.servlet`，要求 JDK 17+）；`application.yml` 同上。

```xml
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-spring-boot3-starter</artifactId>
  <version>0.1.0</version>
</dependency>
```

#### A / B 的 starter 自动做了什么

不用写代码，`golog.endpoint` 配置后自动完成：

- 注册请求 Filter（`/*`），生成 SERVER span，响应头回写 `X-Trace-Id`；默认排除 `/actuator/**`、`/health`、静态资源。
- 把 appender 挂到 root logger（支持 logback 和 log4j2），日志自动带 `trace_id`/`span_id`。
- 出站传播 `traceparent`：`RestTemplate`、`WebClient`、Feign 自动生效；OkHttp 需把 starter 提供的 `okhttp3.Interceptor` bean 加到自己的 `OkHttpClient`。
- `@Async` / Boot 默认线程池自动透传上下文；`@Traced` 需要加 `spring-boot-starter-aop`。
- 暴露 `/actuator/golog`（计数与 `last_error`，用于 §5 自检）。

注意：

- 编程方式挂载的 appender 要等 Bean 创建后才生效，**启动早期**（环境准备、容器初始化阶段）的日志会漏。要抓全，改在 `logback-spring.xml` 里声明 `GologAppender`，并设 `golog.appender.enabled=false` 避免重复挂载（见 Java README “Earliest log statements”）。
- 不要和 OTel Java Agent 同时开启，会产生重复 span。
- Spring Boot WebFlux 的**服务端**请求目前不会生成 span（WebClient 出站传播可用）。
- 只测试过 Boot 2.7.18 / 3.2.5，其余小版本先在测试环境验证。

#### C. 非 Boot 项目（`golog-all` 单 jar）

Maven 项目只加**一个**依赖（发布 POM 已去掉传递依赖，classpath 上只有这一个 goLogs jar）：

```xml
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-all</artifactId>
  <version>0.1.0</version>
</dependency>
```

无 Maven 的老 WAR：把 `golog-all-<version>.jar` 放进 `WEB-INF/lib`（下载自 GitHub Releases，或在 `sdk/java` 执行 `mvn -B -pl golog-all -am package`，产物在 `golog-all/target/`）。

`golog-all` 只包含 goLogs 自己的类：core、logback/log4j2/log4j 1.x 三种 appender、`javax.servlet` Filter。**没有自动装配**，应用保留自己的日志后端，在对应的日志配置里声明 appender 即可（以下三选一，endpoint/key/service 缺省读 `GOLOG_*` 环境变量）：

```xml
<!-- logback：logback.xml -->
<appender name="GOLOG" class="cn.wyeye.golog.logback.GologAppender">
  <endpoint>${GOLOG_ENDPOINT}</endpoint>
  <apiKey>${GOLOG_API_KEY}</apiKey>
  <service>order-svc</service>
</appender>
<root level="INFO"><appender-ref ref="GOLOG"/></root>
```

```xml
<!-- log4j2：log4j2.xml，需 log4j-core 2.17.2+ -->
<Appenders>
  <Golog name="GOLOG" service="order-svc"/>   <!-- endpoint/apiKey 缺省读 GOLOG_* 环境变量 -->
</Appenders>
<Loggers>
  <Root level="INFO" includeLocation="true"><AppenderRef ref="GOLOG"/></Root>
</Loggers>
```

```properties
# log4j 1.x（1.2.11–1.2.17）：log4j.properties，不用换日志后端
log4j.rootLogger=INFO, GOLOG
log4j.appender.GOLOG=cn.wyeye.golog.log4j1.GologAppender
```

这样日志已经可以上报。**如果还要请求链路（span）和日志里的 `trace_id`**，再注册 Servlet Filter（需要 Servlet 3.0+，`javax.servlet`，即 Tomcat 9 / Jetty 9-10）：

```xml
<!-- web.xml -->
<filter>
  <filter-name>golog</filter-name>
  <filter-class>cn.wyeye.golog.servlet.javax.GologFilter</filter-class>
</filter>
<filter-mapping>
  <filter-name>golog</filter-name>
  <url-pattern>/*</url-pattern>
  <dispatcher>REQUEST</dispatcher>
  <dispatcher>ASYNC</dispatcher>
</filter-mapping>
```

Java Config 方式（Spring MVC 的 `AbstractAnnotationConfigDispatcherServletInitializer`）在 `getServletFilters()` 里返回 `new GologFilter()` 即可，排除路径、路由命名等见 Java README “Servlet filter”。Filter 用 `Golog.get()`：客户端必须在第一个请求前已初始化（上面的 appender 会在日志初始化时创建；不用 appender 时，在 `ServletContextListener` 里调 `Golog.init(...)`），否则 Filter 直通、不生成 span。

C 的限制与注意：

- `golog-all` **不含** `jakarta.servlet` Filter 和 Spring Boot starter。非 Boot 但跑在 Tomcat 10.1+ / Spring 6 上（`jakarta`）时，改用细粒度模块 `golog-core` + `golog-logback`（或 `golog-log4j2`）+ `golog-servlet-jakarta`（JDK 17+）。
- 不要把 `golog-all` 和细粒度 appender jar 放在同一 classpath（类重复，log4j2 插件会注册两次）。
- 非 Boot 项目没有自动出站传播：调用下游时需手动携带 `traceparent`，或使用 core API（`Golog.get().startSpan(...)`），见 Java README “Core usage”。
- log4j 1.x 的 `${...}` 只读系统属性（没有 `${env:...}`），所以示例里直接省略 endpoint/key/service，由 `GOLOG_*` 环境变量提供；`Layout` 配置会被忽略。

#### D. 零代码：OpenTelemetry Java Agent

不想改应用、主要需要链路时，可以直接挂 OTel Agent 导出 OTLP（协议见 [protocol.md](protocol.md) §8）。日志不是 goLogs 原生格式，需要统一的字段/脱敏/调用位置时用 A/B/C。**不要与 A/B 的 starter 同时使用。**

```bash
export OTEL_SERVICE_NAME=order-svc
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=https://<collector>
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <ingest-key>"
java -javaagent:opentelemetry-javaagent.jar -jar app.jar
```

#### Java 接通后自检

- Boot：访问 `/actuator/golog` 看 `last_error`、`dropped_*`、`sent_records`（需在 `management.endpoints.web.exposure.include` 中暴露 `golog`）；非 Boot：代码里调 `Golog.get().stats()`。
- `401/403` 会让发送线程暂停 30 秒；`5xx`/网络错误按指数退避重试。
- 没有 span：检查 `golog.endpoint` 是否生效、`golog.trace-sample-ratio` 是否被调低；没有日志：检查 `golog.min-level`、队列是否写满（`dropped_queue`）。
- 更多细节与完整配置项见 [Java README](../sdk/java/README.md)。

### Python（3.8+）

```python
import logging
import golog

golog.init()               # 读 GOLOG_*
golog.install()            # 挂到 root logger

logging.getLogger(__name__).warning("hello goLogs")   # WARN+ 秒级可查，用于验证接通
```

再按框架挂入站中间件（先 `pip install golog-sdk[flask|django|fastapi]`）。三种适配都要在 `golog.init()` 之后启用：

```python
# Flask
from golog.contrib.flask import GologFlask
GologFlask(app)

# FastAPI / Starlette
from golog.contrib.starlette import GologASGIMiddleware
app.add_middleware(GologASGIMiddleware)

# Django：settings.py
MIDDLEWARE = ["golog.contrib.django.GologMiddleware", ...]
```

无框架的 WSGI 应用用 `golog.contrib.wsgi.GologWSGIMiddleware`；出站 `requests`/`httpx`/`aiohttp` 的 `traceparent` 传播见 Python README。

### Node.js（20+）

```ts
import * as golog from '@wyeye/golog-sdk';

golog.init();                                   // 读 GOLOG_*
golog.defaultClient()!.warn('hello goLogs');    // WARN+ 秒级可查，用于验证接通
```

接入 pino / Fastify / Express / 出站 `fetch`（都要在 `golog.init()` 之后启用）：

```ts
import pino from 'pino';
import { createPinoStream, pinoMixin } from '@wyeye/golog-sdk/pino';
import { gologFastify } from '@wyeye/golog-sdk/fastify';       // Express/Connect：@wyeye/golog-sdk/http 的 gologMiddleware()
import { instrumentFetch } from '@wyeye/golog-sdk/fetch';

instrumentFetch();                                       // 出站 fetch → CLIENT span + traceparent
const app = Fastify({
  logger: { mixin: pinoMixin, stream: pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]) },
});
await app.register(gologFastify, { ignorePaths: ['/health'] });
```

注意：只有写进 pino（或直接调用 `client.error(...)` 等）的日志才会上报，`console.log` 不会；没有自动挂载 root logger 的机制。详见 [Node README](../sdk/node/README.md)。

## 4. 生命周期（容易漏）

| 语言 | 关停时 flush |
|---|---|
| Go | **不会自动**。必须 `defer cl.Close(5*time.Second)`；`os.Exit`/`log.Fatal` 会跳过 defer，需要在退出前显式 `Close`。漏了 = 每次发布/重启丢队列尾部数据 |
| Java | JVM shutdown hook + Spring `DisposableBean` 自动处理 |
| Python | `atexit` 自动处理；gunicorn/uvicorn 多进程在 worker 启动钩子里 `init()` |
| Node.js | 事件循环自然排空时（`beforeExit`）自动 flush；**`process.exit()`、`SIGTERM`/`SIGINT` 默认处理、崩溃都不会**。在自己的信号处理里 `await golog.shutdown()` 再退出；cluster/worker 每个进程各自 `init()` |

## 5. 确认接通

1. 应用启动后打一条 **WARN 或 ERROR** 日志（秒级可查；INFO 要等封存，见 §6）。
2. 控制台“服务”列表出现该 `service`；或 API：
   ```bash
   curl -s -H "Authorization: Bearer $TOKEN" \
     "$API/services?from=$(date -u -d '-15 min' +%FT%TZ)&to=$(date -u -d '+1 min' +%FT%TZ)"
   ```
3. SDK 自检计数：Go `cl.Stats()`；Java `Golog.get().stats()`；Python `golog.stats()`；Node.js `client.stats()`（字段为下划线风格）。重点看 `dropped_queue` / `dropped_retry` / `dropped_rejected`（Go 为同名驼峰字段）是否为 0，`last_error` 是否为空（`401/403` 通常是 Key 错误或已被吊销）。

## 6. 预期管理

- **INFO/DEBUG 不是立即可搜**：冷路径按 ≤5 分钟封存，封存后才能在历史检索中查到；WARN 及以上秒级可查；Live Tail 实时。
- **v1 无磁盘 spill**：进程崩溃（OOM/kill -9）时，队列内尚未发出的日志会丢；Collector 长时间不可用时队列写满后丢 DEBUG/INFO（WARN+ 有预留）。
- SDK 永不阻塞业务线程、永不向业务抛异常，代价就是上面两点；丢弃量可从 stats 看到。

## 7. 常见问题

| 现象 | 常见原因 | 处理 |
|---|---|---|
| 控制台没有该服务，`stats().last_error` 为 `401`/`403` | Key 写错、已吊销、环境不对，或应用被禁用 | 核对 `GOLOG_API_KEY`（形如 `gl_<env>_<32位>`），必要时让管理员重签；SDK 不会重试 401/403，只退避降频 |
| 控制台没有该服务，`last_error` 是 `404` 或连接错误 | `GOLOG_ENDPOINT` 多写了 `/api/v1`（SDK 会自己拼 `/api/v1/ingest/...`，路径会重复），或地址/端口不通 | 只写基址 `http(s)://host:port`，再从应用所在机器 `curl <endpoint>/readyz` 验证连通 |
| Spring Boot 启动正常但没有任何日志 | 缺 `golog.endpoint` 时 starter 静默不启用 | 确认 `GOLOG_ENDPOINT` 已注入；不要和 OTel Java Agent 同时开启 |
| 只有 INFO/DEBUG 查不到，WARN+ 能查到 | 冷路径要封存后才能历史检索（≤5 分钟） | 等待，或用 Live Tail 看实时；见 §6 |
| 每次发布/重启丢最后几秒日志（Go） | 没有 `defer cl.Close(...)`，或用了 `os.Exit`/`log.Fatal` 跳过 defer | 退出前显式 `Close` |
| `stats().dropped_queue` 增长 | 产生速度超过发送速度，或 Collector 不可达导致队列写满 | 先看 `last_error`；必要时调大 `QUEUE_SIZE`、调高 `MIN_LEVEL`（只报 WARN+），WARN+ 有预留队列 |
| 收到 `429`，`X-Golog-Reason: rate` / `quota` | 应用被限流 / 日配额用尽 | SDK 按 `Retry-After` 退避重试（封顶 30s），超过重试上限的批次会丢弃（`dropped_retry`）；联系管理员调整配额，或降低日志量 |
| 收到 `429`，`X-Golog-Reason: backpressure` | 服务端缓冲水位高，或用错 Key 的客户端洪峰触发了鉴权卸载 | 同样按 `Retry-After` 退避；若持续出现，先确认 Key 是否正确，再联系平台侧 |
| 收到 `422 SERVICE_LIMIT_EXCEEDED` | 该应用下的服务名数量达到上限（默认 500），常见于把实例号、请求 ID 拼进 `service` | `service` 只放稳定的服务名，实例用 `GOLOG_INSTANCE`；让管理员清理不再使用的服务 |
| 收到 `413` | 单批超过 4 MiB（压缩后）/16 MiB（解压后）/5000 条，或前置代理限制了请求体 | SDK 会拆批重试；若是网关/Nginx 拦的，把请求体上限放宽到至少 4 MiB |
| 日志里的敏感字段显示为 `***` | 字段名命中 `mask_keys`（默认含 `password`、`secret`、`token`、`authorization`、`card`，不区分大小写） | 这是预期行为；需要增减字段名时设置 `GOLOG_MASK_KEYS`（逗号分隔） |

服务端侧的故障处置见 [operations.md](operations.md) §7，错误码与重试语义见 [protocol.md](protocol.md) §4.2。

## 8. 兼容矩阵

| 项 | 已测试 | 未测试 |
|---|---|---|
| Go | 1.23+（模块 `go 1.23`） | < 1.23 不再支持 |
| Java 运行时 | JDK 8 / 17（核心与 Boot 2 模块 JDK 8+，Boot 3 模块 JDK 17+）；CI：JDK 17 `verify` + JDK 8 模块测试 | JDK 11 / 21 |
| Spring Boot 2 starter | **2.7.18** | 2.4–2.6 |
| Spring Boot 3 starter | **3.2.5** | 3.0 / 3.1 / 3.3+ |
| logback | 1.2.13、1.4.14 | 其余 1.2–1.4 小版本 |
| log4j2 | 2.21.1 | 2.17.2+ 为声明下限 |
| log4j 1.x | 1.2.11、1.2.17（单测）；1.2.16（真实 jar 手测） | 1.2.12–1.2.15 未测（API 相同） |
| Python | CI 矩阵：**3.10 / 3.12 / 3.13**；声明支持 3.8+ | 3.8 / 3.9 / 3.11 / 3.14 |
| Node.js | CI 矩阵：**Node 20 / 22 / 24**；Node 24 本地实测（含对真实服务端的端到端）；pino 9、Fastify 5 | Node 18；Fastify 4、pino 8 |

“未测试”表示没有跑过测试，不代表一定不可用；业务方使用这些版本请先在测试环境验证，并把结果反馈给平台侧补充矩阵。
