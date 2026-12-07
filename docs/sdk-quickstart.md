# SDK 接入一页纸

面向业务方：从拿到 Key 到确认日志进来，一页走完。细节见各 SDK README（[Go](../sdk/go/README.md) / [Java](../sdk/java/README.md) / [Python](../sdk/python/README.md)）与 [sdk-design.md](sdk-design.md)；Java 若可以挂 OTel Agent，优先看 [protocol.md](protocol.md) §8 的零代码方案。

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

建议同时设置 `GOLOG_ENV` / `GOLOG_VERSION`（部署标签）。Spring Boot 用 `golog.endpoint` / `golog.api-key` / `golog.service`，环境变量同样生效；缺 endpoint 时 starter **不启用**（不会报错，容易误以为接通）。

## 3. 依赖与最小代码

### 获取方式与发布渠道

发布流程与首次打标配置见 [release.md](release.md)。

| 语言 | 公网安装方式（发版后） | 源码安装（发版前 / 本地开发） |
|---|---|---|
| Go | `go get github.com/wyeye/goLogs/sdk/go@v0.1.0`（Gin 适配：`github.com/wyeye/goLogs/sdk/go/middleware/gin@v0.1.0`） | `go get github.com/wyeye/goLogs/sdk/go@<commit>` 或本地 `replace` |
| Java | Maven Central：`io.github.wyeye:*`（正式版如 `0.1.0`，单 jar 下载见 GitHub Releases） | 在 `sdk/java` 执行 `mvn -B install`（JDK 17）装入本地仓库 |
| Python | PyPI：`pip install golog-sdk`（可选 extras：`[flask]`/`[django]`/`[fastapi]`/`[requests]`/`[httpx]`/`[aiohttp]`） | `pip install ./sdk/python` |

### Go（Go ≥ 1.23）

```go
cfg, err := golog.ConfigFromEnv()          // 读 GOLOG_*；也可直接构造 golog.Config{...}
if err != nil { log.Fatal(err) }
cl, err := golog.New(cfg)
if err != nil { log.Fatal(err) }
defer cl.Close(5 * time.Second)            // 必须自己写，见 §4
slog.SetDefault(slog.New(cl.Handler()))

// net/http (ServeMux)：路由名取自 ServeMux 模式
http.ListenAndServe(addr, nethttp.Middleware(cl)(mux))
// gin：路由名取自 c.FullPath()，如 /orders/:id
r := gin.New(); r.Use(gologgin.Middleware(cl))   // import gologgin ".../sdk/go/middleware/gin"
```

- 使用 chi/gorilla 等非 ServeMux 路由时，`nethttp.Middleware` 必须加 `WithRouteFunc(...)` 返回路由模板，否则 span 名退化为原始路径（`/orders/12345`），名称基数会爆。
- 出站调用用 `golog.WrapTransport(http.DefaultTransport)` 传播 `traceparent`。

### Java

```xml
<dependency>
  <groupId>io.github.wyeye</groupId>
  <artifactId>golog-spring-boot3-starter</artifactId>   <!-- Boot 2.x 用 golog-spring-boot2-starter -->
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

```yaml
golog: { endpoint: ${GOLOG_ENDPOINT}, api-key: ${GOLOG_API_KEY}, service: order-svc }
```

非 Spring 项目统一可以只加**一个**依赖 `golog-all`（core + logback/log4j2/log4j1 appender + javax filter；发布 POM 已去掉传递依赖），日志配置里按后端写 appender 即可；需要更细的模块边界时再用 `golog-core` + `golog-logback`（或 `golog-log4j2`）+ `golog-servlet-javax|jakarta`。见 Java README。

| 项目类型 | 一个依赖/文件 |
|---|---|
| Spring Boot 2.2–2.7 | `golog-spring-boot2-starter`（自带自动配置，零代码） |
| Spring Boot 1.x / 非 Boot 的 Maven 项目 | `golog-all`（1 个 jar，无自动配置） |
| 无 Maven 的老 WAR | `golog-all-<version>.jar` 放进 `WEB-INF/lib` |

**只跑 log4j 1.x 的老系统**（1.2.11–1.2.17，不用换日志后端）：只放**一个** `golog-all.jar`（含 core、三个 appender 与 javax filter，不含第三方类），`log4j.properties` 只加两行，endpoint/key/service 走 `GOLOG_*` 环境变量：

```properties
log4j.rootLogger=INFO, GOLOG
log4j.appender.GOLOG=cn.wyeye.golog.log4j1.GologAppender
```

`golog-all` 的产物：`mvn -B -pl golog-all -am package` → `sdk/java/golog-all/target/golog-all-<version>.jar`。Maven 项目两种都是一行 `<dependency>`：Boot 2.2–2.7 用 starter，其余用 `golog-all`（其发布 POM 已去掉传递依赖，classpath 上只有这一个 goLogs jar）。

### Python（3.8+）

```python
import golog
golog.init()               # 读 GOLOG_*
golog.install()            # 挂到 root logger
```

框架适配（Flask/Django/FastAPI 等）见 Python README 的 Framework adapters。

## 4. 生命周期（容易漏）

| 语言 | 关停时 flush |
|---|---|
| Go | **不会自动**。必须 `defer cl.Close(5*time.Second)`；`os.Exit`/`log.Fatal` 会跳过 defer，需要在退出前显式 `Close`。漏了 = 每次发布/重启丢队列尾部数据 |
| Java | JVM shutdown hook + Spring `DisposableBean` 自动处理 |
| Python | `atexit` 自动处理；gunicorn/uvicorn 多进程在 worker 启动钩子里 `init()` |

## 5. 确认接通

1. 应用启动后打一条 **WARN 或 ERROR** 日志（秒级可查；INFO 要等封存，见 §6）。
2. 控制台“服务”列表出现该 `service`；或 API：
   ```bash
   curl -s -H "Authorization: Bearer $TOKEN" \
     "$API/services?from=$(date -u -d '-15 min' +%FT%TZ)&to=$(date -u -d '+1 min' +%FT%TZ)"
   ```
3. SDK 自检计数：Go `cl.Stats()`；Java `Golog.get().stats()`；Python `golog.stats()`。重点看 `dropped_queue` / `dropped_retry` / `dropped_rejected`（Go 为同名驼峰字段）是否为 0，`last_error` 是否为空（`401/403` 通常是 Key 错误或已被吊销）。

## 6. 预期管理

- **INFO/DEBUG 不是立即可搜**：冷路径按 ≤5 分钟封存，封存后才能在历史检索中查到；WARN 及以上秒级可查；Live Tail 实时。
- **v1 无磁盘 spill**：进程崩溃（OOM/kill -9）时，队列内尚未发出的日志会丢；Collector 长时间不可用时队列写满后丢 DEBUG/INFO（WARN+ 有预留）。
- SDK 永不阻塞业务线程、永不向业务抛异常，代价就是上面两点；丢弃量可从 stats 看到。

## 7. 兼容矩阵

| 项 | 已测试 | 未测试 |
|---|---|---|
| Go | 1.23+（模块 `go 1.23`） | < 1.23 不再支持 |
| Java 运行时 | JDK 8 / 17（核心与 Boot 2 模块 JDK 8+，Boot 3 模块 JDK 17+） | — |
| Spring Boot 2 starter | **2.7.18** | 2.4–2.6 |
| Spring Boot 3 starter | **3.2.5** | 3.0 / 3.1 / 3.3+ |
| logback | 1.2.13、1.4.14 | 其余 1.2–1.4 小版本 |
| log4j2 | 2.21.1 | 2.17.2+ 为声明下限 |
| log4j 1.x | 1.2.11、1.2.17（单测）；1.2.16（真实 jar 手测） | 1.2.12–1.2.15 未测（API 相同） |
| Python | 声明支持 3.8+ | — |

“未测试”表示没有跑过测试，不代表一定不可用；业务方使用这些版本请先在测试环境验证，并把结果反馈给平台侧补充矩阵。
