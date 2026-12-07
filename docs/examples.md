# 跨语言示例与端到端测试

本目录的示例演示"真实的"混合技术栈如何接入 goLogs：一个 Spring Boot 3 网关
（JDK 17）、一个 Spring Boot 2 遗留服务（JDK 8 运行）、一个 Go 服务和一个
Python/Flask 服务。一次请求串起三段调用，产生**一条**链路、三个（四个）服务的
日志，并覆盖正常路径、慢路径与错误路径。

设计与协议见 [sdk-design.md](sdk-design.md)、[protocol.md](protocol.md)；查询 API
见 [api.md](api.md)；服务端配置见 [operations.md](operations.md)。

## 1. 示例拓扑

```
 curl
  │  GET /legacy/order/7            (仅演示 Boot 2 / JDK 8)
  ▼
java-legacy     Spring Boot 2.7 · JDK 8 · golog-spring-boot2-starter
  │  GET /api/order/{id}
  ▼
java-gateway    Spring Boot 3.2 · JDK 17 · golog-spring-boot3-starter
  │  GET /inventory/{id}            RestTemplate（CLIENT span + traceparent）
  ▼
go-inventory    Go · net/http · golog Go SDK（slog handler + 中间件 + WrapTransport）
  │  GET /price/{id}                http.Client（CLIENT span + traceparent）
  ▼
py-pricing      Python 3 · Flask · golog Python SDK（Handler + GologFlask）
```

| 示例 | 运行时 | 接入点 | 端点 |
|---|---|---|---|
| `examples/java-gateway` | JDK 17 / Boot 3.2.5 | servlet filter（SERVER span、`X-Trace-Id`）、logback appender、RestTemplate 拦截器、`@Traced` | `GET /api/order/{id}`、`GET /api/order/boom`、`GET /healthz` |
| `examples/java-legacy` | JDK 8 / Boot 2.7.18 | 同上（javax 版）；只用来验证 Boot 2 starter 在 JDK 8 上工作 | `GET /legacy/order/{id}`、`GET /healthz` |
| `examples/go-inventory` | Go 1.23+ | `slog` handler、`middleware/nethttp`、`golog.WrapTransport` | `GET /inventory/{id}`、`GET /inventory/boom`、`GET /healthz` |
| `examples/py-pricing` | Python 3.8+ / Flask | `golog.Handler`、`golog.contrib.flask.GologFlask` | `GET /price/{id}`、`GET /price/boom`、`GET /healthz` |

示例里的"剧本"：

* `order/42`：库存 3（go 记 WARN）、价格 199.5（py 走 50ms 慢路径并记 WARN）、
  java 记 WARN，因此**刷盘前**就能在热表里看到三个服务的 WARN 日志；
* `order/boom`：go 调用 Python 的 `/price/boom`，Python 抛异常并记 ERROR（带
  traceback），go 记 ERROR（带 SDK 栈），java 记 ERROR（RestTemplate 502），
  三个服务各有一条带 `error.stack` 的记录；
* INFO 记录默认只进 S3（冷路径，`retention.hot_min_level = WARN`），调用
  `POST /api/v1/ops/flush`（`--auto-migrate` 开发模式提供）后即可用
  `level_min=INFO` 查询。

## 2. 准备

```bash
# 共享开发基础设施（MySQL 13306 / Redis 16379 / S3 19090）
make infra-up

# 服务端二进制（bin/golog-server）+ 三个示例
make build-server
make examples-build          # Go 示例 + 两个 Java jar；Python 用下面的 venv

# Python SDK + Flask
python3 -m venv sdk/python/.venv
sdk/python/.venv/bin/pip install -e 'sdk/python[flask]'
```

Java 示例依赖本地 Maven 仓库中的 SDK 构件：

```bash
cd sdk/java && JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 mvn -B -q install -DskipTests
```

> `make examples-build` 只编译两个 Java 示例，假定 SDK 构件已安装；`make e2e`
> 会在缺失时自动安装。

## 3. 手动运行（开发服务器 + 四个服务）

### 3.1 启动服务端

```bash
make run-dev      # = bin/golog-server --config deploy/golog.example.yaml --roles all --auto-migrate
```

样例配置的监听地址是 `:8080`，控制台令牌是 `dev-console-token-change-me`，
数据写入 `golog` 库 / `golog:` 前缀 / `golog` 桶。想与别人隔离时，用环境变量覆盖
（[operations.md](operations.md) §2.1）：

```bash
export GOLOG_MYSQL_DSN='root:golog@tcp(127.0.0.1:13306)/golog_demo?parseTime=false'
export GOLOG_REDIS_PREFIX='golog:demo:'
export GOLOG_S3_BUCKET='golog-demo'
export GOLOG_CONSOLE_TOKENS='demo-console-token'
./bin/golog-server --config deploy/golog.example.yaml --roles all --auto-migrate
```

（需要先建库：`CREATE DATABASE golog_demo CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;`）

### 3.2 创建应用与采集 Key

```bash
TOKEN=demo-console-token
APP=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"demo"}' http://127.0.0.1:8080/api/v1/apps | jq -r .id)
KEY=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"env":"dev"}' http://127.0.0.1:8080/api/v1/apps/$APP/keys | jq -r .plaintext)
echo "$KEY"        # 明文只返回这一次
```

### 3.3 启动三个（四个）示例

每个终端一个；端口可以随意改（下面的默认值是示例自带的）。

```bash
# 1) Python 定价服务（最后被调用）
GOLOG_ENDPOINT=http://127.0.0.1:8080 \
GOLOG_API_KEY=$KEY \
PRICING_ADDR=127.0.0.1:8082 \
  sdk/python/.venv/bin/python examples/py-pricing/app.py

# 2) Go 库存服务
GOLOG_ENDPOINT=http://127.0.0.1:8080 \
GOLOG_API_KEY=$KEY \
INVENTORY_ADDR=127.0.0.1:8081 \
PRICING_URL=http://127.0.0.1:8082 \
  ./bin/go-inventory            # make examples-build 的产物，或 cd examples/go-inventory && go run .

# 3) Java 网关（Spring Boot 3 / JDK 17）
GOLOG_ENDPOINT=http://127.0.0.1:8080 \
GOLOG_API_KEY=$KEY \
SERVER_PORT=8083 \
INVENTORY_URL=http://127.0.0.1:8081 \
  /usr/lib/jvm/java-17-openjdk-amd64/bin/java -jar examples/java-gateway/target/java-gateway-1.0.0.jar

# 4) 遗留服务（Spring Boot 2 / 用 JDK 8 运行）
GOLOG_ENDPOINT=http://127.0.0.1:8080 \
GOLOG_API_KEY=$KEY \
SERVER_PORT=8084 \
GATEWAY_URL=http://127.0.0.1:8083 \
  /usr/lib/jvm/java-8-openjdk-amd64/bin/java -jar examples/java-legacy/target/java-legacy-1.0.0.jar
```

配置项（都有默认值，见各示例的源码/`application.yaml`）：

| 变量 | 示例 | 默认 |
|---|---|---|
| `GOLOG_ENDPOINT` / `GOLOG_API_KEY` | 全部 | 必填（缺省时仍能启动，但只写本地 stdout） |
| `GOLOG_SERVICE` | 全部 | `java-gateway` / `java-legacy` / `go-inventory` / `py-pricing` |
| `PRICING_ADDR` | py-pricing | `127.0.0.1:8082` |
| `INVENTORY_ADDR` / `PRICING_URL` | go-inventory | `127.0.0.1:8081` / `http://127.0.0.1:8082` |
| `SERVER_PORT` / `INVENTORY_URL` | java-gateway | `8083` / `http://127.0.0.1:8081` |
| `SERVER_PORT` / `GATEWAY_URL` | java-legacy | `8084` / `http://127.0.0.1:8083` |
| `GOLOG_ENV` | 全部 | `dev` |

### 3.4 发请求

```bash
# 正常链路（含 50ms 慢路径、三个服务的 WARN）
curl -i http://127.0.0.1:8083/api/order/42
#   HTTP/1.1 200
#   X-Trace-Id: 4a6e...

# 错误链路：java ERROR + go ERROR + python ERROR（都带 stack）
curl -i http://127.0.0.1:8083/api/order/boom      # 502

# 只有奇数 id 是"库存充足"的 INFO 路径
curl -s http://127.0.0.1:8081/inventory/3

# Boot 2 / JDK 8 服务把同一请求转发给网关（同一条链路）
curl -i http://127.0.0.1:8084/legacy/order/7
```

### 3.5 在 UI / API 里看什么

浏览器打开 `http://127.0.0.1:8080/`，首次会要求填控制台令牌（`demo-console-token`），
令牌只存在浏览器 localStorage。

| 看什么 | UI | API |
|---|---|---|
| 链路列表 | `/traces`（窗口选最近 15 分钟） | `GET /api/v1/traces?from=&to=` |
| 一条链路的 span 树 | `/traces/{trace_id}`：`java-gateway SERVER → INTERNAL(@Traced) → CLIENT → go-inventory SERVER → CLIENT → py-pricing SERVER`；`depth`/`offset_us`/`self_us` 是调用嵌套与耗时 | `GET /api/v1/traces/{id}?from=&to=` |
| 该链路的日志 | 链路页点 span 的"日志"（`trace_id`+`span_id` 过滤）；`/logs` 里粘贴 trace id | `GET /api/v1/logs?trace_id=...&from=&to=` |
| 实时日志 | `/logs/live`，选 `go-inventory`，再 `curl http://127.0.0.1:8081/inventory/3` | `GET /api/v1/logs/stream?service=go-inventory&token=...`（SSE） |
| 服务与用量 | `/services` | `GET /api/v1/services`、`GET /api/v1/stats/overview` |
| 分段清单（冷数据） | —（运维用） | `GET /api/v1/ops/chunks?from=&to=` |

**热路径 vs 冷路径**：默认 `retention.hot_min_level = WARN`。WARN/ERROR 一入库就能
在关系库里查到（`stats.path` 为 `hot` 或 `mixed`）；INFO 只在 S3 分段里，需要等
Chunker 封存。手动演示时可以立刻封存：

```bash
curl -s -X POST -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/ops/flush
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8080/api/v1/logs?service=java-gateway&level_min=INFO&from=$(date -u -d '-30 min' +%FT%TZ)&to=$(date -u +%FT%TZ)" | jq '.stats.path, .items[].msg'
# -> "cold"; "received order request ..." / "assembling order ..."
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8080/api/v1/ops/chunks?from=$(date -u -d '-1 hour' +%FT%TZ)&to=$(date -u +%FT%TZ)" | jq '.items[] | {service,kind,rows,state}'
```

`POST /ops/flush` 只在开发模式（`--auto-migrate` 隐含 `Dev`）注册，且只封存
Chunker 已经读到的数据：发出请求后等 1~2 秒再 flush，必要时重复一次。

## 4. `make e2e`：全自动端到端测试

```bash
make e2e          # = ./scripts/e2e.sh
```

它会在随机空闲端口上把整条链路跑一遍：

1. 编译 `bin/golog-server`、Go 示例、两个 Java 示例（SDK 构件缺失时先 `mvn install`），
   复用 `sdk/python/.venv`（或创建 `examples/py-pricing/.venv`）；
2. 使用独立隔离环境：MySQL `golog_test_t15`、Redis 前缀 `golog:test:t15:`、
   S3 桶 `golog-test-t15`，随机控制台令牌；测试结束（含失败）删除数据库、前缀下的
   键与桶（`scripts/e2e/harness` 负责清理，无需宿主机安装 mysql/redis CLI）；
3. 启动服务端（`--roles all --auto-migrate`）→ 通过管理 API 建应用与 Key →
   启动 py-pricing、go-inventory、java-gateway、java-legacy（后者用 JDK 8 运行）；
4. `scripts/e2e/check.py`（纯标准库）通过**查询 API** 断言：

| 检查 | 断言内容 |
|---|---|
| `admin-app-key` | 建应用/签 Key（明文一次返回），应用出现在列表里 |
| `gateway-order-trace` | `GET /api/order/42` 返回的 `X-Trace-Id` 合法；`/traces/{id}` 里一条链路含三个服务、根是 java-gateway SERVER、`span_count ≥ 5`、无孤儿；go/py 的 SERVER span 的父节点分别是 java-gateway / go-inventory 的 CLIENT span（CLIENT→SERVER 嵌套）；span 名是低基数模板 |
| `gateway-error-path` | `GET /api/order/boom` = 502；同一 trace_id 下三个服务各有一条 ERROR，`error.type/message/stack` 完整，链路中有 `ERROR` 状态的 span |
| `logs-hot-trace` | 刷盘**之前**用 `trace_id` 查到三个服务的 WARN 记录（`stats.path=mixed`、`scanned_segments=0`），并校验 level/logger/`file:line` caller |
| `ops-flush-chunks` | `POST /ops/flush` 后 `/ops/chunks` 至少一个 `COMMITTED` 的 log 分段（含 rows、s3_key） |
| `logs-cold-info` | `level_min=INFO&service=java-gateway` 走**冷路径**（`stats.path=cold`，扫描到分段）且含有 logger 名的 INFO 记录；随后同一 trace_id 的 `mixed` 查询补齐三个服务的 INFO 记录 |
| `services-and-stats` | `/services` 列出四个服务（含 java/go/python 三种语言、日志量 > 0）；`/stats/overview` 有点且总量 > 0 |
| `live-tail-sse` | 连 `GET /logs/stream?service=go-inventory&token=…`，触发一次请求，收到 `event: log` 且 trace_id 与响应头一致 |
| `legacy-boot2-trace` | `GET /legacy/order/7` 的链路根是 java-legacy SERVER，四个服务在一条链路上，gateway SERVER 的父是 legacy CLIENT；封存后能查到 java-legacy 的 INFO 日志与 caller |

失败时退出码非 0，日志保留在打印出的临时目录；成功时自动清理。可选环境变量：

| 变量 | 作用 |
|---|---|
| `KEEP_ARTIFACTS=1` | 保留日志（不删临时目录），同时保留数据库/前缀/桶 |
| `GOLOG_E2E_SDK_INSTALL=1` | 强制重新 `mvn install` `sdk/java` |
| `PYTHON=/path/to/python` | 指定已装好 `flask` + `golog` 的解释器 |
| `JDK17` / `JDK8` | 覆盖 JDK 路径 |

参考耗时：增量构建时约 25~30 秒（Java 构件与本机 Maven 缓存均已就绪）；冷启动
（首次 `mvn install` + `mvn package`，需要下载依赖）约 2~3 分钟。

## 5. 排障

| 现象 | 原因/处理 |
|---|---|
| 端口被占用 | 手动运行时改 `SERVER_PORT` / `INVENTORY_ADDR` / `PRICING_ADDR`；`make e2e` 自动挑空闲端口 |
| 只看到 WARN/ERROR，没有 INFO | INFO 在冷路径：先 `POST /api/v1/ops/flush`，查询带 `level_min=INFO` 且窗口 ≤24h（未指定 `service` 时 ≤6h） |
| `X-Trace-Id` 有，但链路里少了某个服务 | span 经 buffer → indexer 写热表，通常 1 秒内可见；`make e2e` 会轮询 60 秒 |
| Java 服务启动即退出 | 检查 `GOLOG_ENDPOINT` 是否可达；启动日志里 `golog-*` 的报错会打印在 stdout |
| SSE 收不到事件 | 服务端 `http.write_timeout` 必须为 0（样例配置已是 0）；URL 里的 `token` 参数是允许的（仅 `/logs/stream`） |
