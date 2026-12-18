# goLogs

[English](README.md) | 简体中文

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/wyeye/goLogs?sort=semver)](https://github.com/wyeye/goLogs/releases/tag/v0.1.0)
[![Go Reference](https://pkg.go.dev/badge/github.com/wyeye/goLogs/sdk/go.svg)](https://pkg.go.dev/github.com/wyeye/goLogs/sdk/go)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.wyeye/golog-core?label=Maven%20Central)](https://central.sonatype.com/namespace/io.github.wyeye)
[![PyPI](https://img.shields.io/pypi/v/golog-sdk?label=PyPI)](https://pypi.org/project/golog-sdk/)
[![GitHub Packages](https://img.shields.io/badge/GitHub_Packages-@wyeye%2Fgolog--sdk_0.1.0-2496ED?logo=npm&logoColor=white)](https://github.com/wyeye/goLogs/pkgs/npm/golog-sdk)
[![Container](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-2496ED?logo=docker&logoColor=white)](https://github.com/users/wyeye/packages/container/package/gologs)

**goLogs** 是一个面向多语言业务系统（**Go / Java / Python / Node.js**）的自托管日志与分布式追踪平台，涵盖 SDK 写入、Web UI 检索定位与跨服务追踪链。面向每日 **100 GB 原始日志**规模设计，**仅依赖 MySQL / GoldenDB + Redis + S3 兼容对象存储**（单机部署可用本地目录替代 S3），无需引入 Kafka、Elasticsearch 或 ClickHouse。

![goLogs 分布式链路瀑布图与跨服务调用拓扑](docs/images/ui-trace.png)

---

## 核心特性

- **极简中间件依赖**：仅需 MySQL 8.0 / GoldenDB（元数据、分段清单、热表）、Redis 7（Streams 持久缓冲、去重、配额、租约、Live Tail Pub/Sub）与 S3 兼容对象存储。单机部署可用本地目录替代对象存储（`storage.type: local`，无需 S3；约束见 [docs/operations.md](docs/operations.md) §2.3）。
- **冷热分层存储（`glseg v2`）**：
  - **全量事实来源（S3 冷层）**：所有日志与 Span 以不可变列式 `.glseg` v2 分段存储，采用列组独立 zstd 压缩、块级词元倒排索引、Bloom 过滤、谓词下推、延迟物化以及 SLRU 块缓存与分层页脚缓存（默认保留 180 天）。
  - **秒级热检索（MySQL / GoldenDB 热层）**：`WARN+` 日志与采样/错误 Span 写入按天分表（`log_hot_YYYYMMDD`、`span_hot_YYYYMMDD`），实现秒级可查（默认保留 15 天）。
- **单二进制多角色部署**：`golog-server` 通过 `go:embed` 内嵌 React Web UI；开发与小规模场景可用 `--roles all` 单进程运行，生产环境按 `collector`、`chunker`、`indexer`、`compactor`、`retention`、`query` 灵活拆分与水平扩缩容。
- **零第三方依赖核心 SDK + OTLP 兼容**：
  - **Go**：`log/slog` Handler、`net/http` 与 `gin`（独立 module）中间件、`WrapTransport` 出站传播。
  - **Java**：`golog-core`（零第三方依赖，JDK 8+）、Logback、Log4j2、传统 Log4j 1.x、`javax`/`jakarta` Servlet Filter、Spring Boot 2 & 3 Starter，以及面向传统/非 Boot 项目的单 jar 聚合包 `golog-all`。
  - **Python**：纯标准库核心（`logging.Handler`、`contextvars`、支持 `fork` 多进程安全），可选适配 Flask、Django、FastAPI/Starlette、WSGI 及 `requests`/`httpx`/`aiohttp`。
  - **Node.js**：运行时零依赖（`@wyeye/golog-sdk`，Node 20+，ESM + CJS + TypeScript 类型声明）、基于 `AsyncLocalStorage` 的上下文传播，可选适配 pino、Fastify、Express/Connect（`node:http`）与出站 `fetch`。
  - **OpenTelemetry 兼容**：Collector 原生支持 OTLP/HTTP（`/v1/logs`、`/v1/traces`，protobuf 或 JSON），全链路遵循 W3C `traceparent`/`tracestate`。
- **可离线运行的 Web 控制台**：React 18 + TypeScript + Vite 构建，静态资源全部本地打包、无外部 CDN 依赖；提供日志检索、Live Tail（SSE）、链路瀑布图与跨服务调用拓扑、日志上下文、服务概览、存储用量（关系库、S3 / 本地磁盘与 Redis 内存各用多少，库与对象存储按应用、服务拆分）与管理台。
- **面向 Agent 的 MCP 端点（可选）**：`POST /mcp` 提供只读、无状态的 MCP Streamable HTTP 服务，让 AI Agent 以与 Web 控制台完全相同的语义查询日志、上下文、链路、服务与统计，支持按令牌的 service 范围过滤、审计与限流（[AI Agent MCP 快速接入](#ai-agent-mcp-快速接入) · [docs/mcp.md](docs/mcp.md)）。
- **生产级护栏**：Go 类型层面强制所有查询必带时间范围（`TimeRange`）、查询窗口与扫描预算控制、按应用限流与日配额、DBA 预建表工具（`golog-ddl`）、死信隔离区以及从 S3 回填缺失热表的 `backfill-hot` 命令。

---

## 总体架构

![goLogs 总体架构](docs/images/architecture.png)

- **实时性**：`WARN`/`ERROR`/`FATAL` 与采样 Span 秒级可查；Live Tail 经 SSE 实时推送；`INFO`/`DEBUG` 在封存为 S3 分段后可历史检索（默认 ≤ 5 分钟，开发模式可通过 `POST /api/v1/ops/flush` 立即封存）。
- **DDD + CQRS**：服务端采用限界上下文与六边形分层（`interfaces -> application -> domain <- infrastructure`），由 `make depcheck` 在 CI 中强制校验依赖方向。

---

## Web 控制台预览

内嵌于 `golog-server` 二进制中的 React 18 + TypeScript + Vite 控制台，静态资源完全本地打包（无外部 CDN），支持浅色/深色主题与中英文切换。除首页顶部展示的分布式链路瀑布图与跨服务调用拓扑外，还提供：

### 日志检索与结构化堆栈定位
![日志检索界面](docs/images/ui-logs.png)

### 服务概览与每小时日志用量
![服务概览界面](docs/images/ui-services.png)

---

## 快速开始

### 方式一：Docker Compose 一键启动全栈

一条命令拉起 MySQL 8.0、Redis 7、S3 mock（`adobe/s3mock`）与内嵌 Web UI 的 `golog-server`：

```bash
docker compose -f deploy/docker-compose.full.yml up -d --build
curl http://127.0.0.1:8080/readyz
```

浏览器访问 **http://127.0.0.1:8080/**，输入默认开发控制台令牌：`dev-console-token-change-me`（仅限本地开发，生产部署必须更换）。

### 方式二：源码构建运行

环境要求：Docker Compose、Go 1.26+、Node.js 24+，以及下文签发 Key 命令用到的 `curl` 与 `jq`。

> 只想跑起服务与 Web UI 上述即可；`make e2e`（跨语言端到端）还需要 JDK 17 + JDK 8（默认路径 `/usr/lib/jvm/java-{17,8}-openjdk-amd64`，可用 `JDK17=`/`JDK8=` 覆盖）、Maven 与 Python 3。Go SDK 本身只要求 Go 1.23+，Go 1.26+ 仅为从源码构建服务端所需。

```bash
make infra-up            # 启动开发基础设施（MySQL :13306 / Redis :16379 / S3 mock :19090）
make web-embed           # 构建 React UI 并嵌入 server/web/dist
make build-server        # 编译静态二进制 bin/golog-server
make run-dev             # 使用 deploy/golog.example.yaml 以 --roles all --auto-migrate 启动
```

### 签发采集 Key 与跨语言端到端验证

通过管理 API 创建应用并签发采集 Key（明文仅返回一次）：

```bash
TOKEN=dev-console-token-change-me
APP=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"demo"}' http://127.0.0.1:8080/api/v1/apps | jq -r .id)
KEY=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"env":"dev"}' http://127.0.0.1:8080/api/v1/apps/$APP/keys | jq -r .plaintext)
echo "Ingest Key: $KEY"
```

运行全自动跨语言端到端验证（`java-legacy` [Boot 2 / JDK 8] → `java-gateway` [Boot 3 / JDK 17] → `go-inventory` → `py-pricing`）：

```bash
make e2e
```

手动运行步骤与控制台演示指南见 [docs/examples.md](docs/examples.md)。

---

## 接入逻辑与多语言 SDK

### 接入流程

```text
业务应用（日志框架 / HTTP 中间件 / OTLP Agent）
  ──▶ SDK 异步批量上报 / OTLP 导出（Authorization: Bearer <api_key>）
  ──▶ Collector 鉴权、去重与限流 ──▶ 落盘 Redis Streams（返回 202）
  ──▶ 热表秒级可查（WARN+ / 采样 Span）· S3 全量封存（≤5min）· Live Tail 实时推送
```

业务服务接入统一只需三步：

1. **签发采集 Key**：在 Web 控制台管理页或通过上文 Admin API 创建应用并签发 Key（明文仅返回一次，用于上报鉴权与按应用限流/配额隔离）。
2. **配置三项必填参数**：通过环境变量（推荐）或配置文件提供 `GOLOG_ENDPOINT`（Collector 基址，**不含** `/api/v1`）、`GOLOG_API_KEY`、`GOLOG_SERVICE`（控制台按服务名聚合；建议补充 `GOLOG_VERSION`；`GOLOG_ENV` 可选，目前仅存为实例元数据，控制台暂不展示或筛选）。
3. **接入 SDK 或零代码 OTLP，并验证接通**：按语言引入原生 SDK（上报至 `/api/v1/ingest/logs` 与 `/api/v1/ingest/spans`）或直接挂载 OTel Agent（导出至 `/v1/logs` 与 `/v1/traces`）。启动后打印一条 `WARN`/`ERROR` 日志，秒级即可在控制台“服务”与“日志”页确认接通。

**最小接入示例**：

- **Go**（`slog` + 入站中间件 + 出站传播）：
  ```go
  cfg, err := golog.ConfigFromEnv()
  if err != nil { log.Fatal(err) }
  cl, err := golog.New(cfg)
  if err != nil { log.Fatal(err) }
  defer cl.Close(5 * time.Second) // 必须显式关闭，避免退出丢尾部队列

  slog.SetDefault(slog.New(cl.Handler()))
  httpClient := &http.Client{Transport: golog.WrapTransport(cl, nil)}
  http.ListenAndServe(addr, nethttp.Middleware(cl)(mux)) // Gin 用 gologgin.Middleware(cl)
  ```
- **Java（Spring Boot 2 / 3）**：引入对应 Starter 后在 `application.yml` 配置即可自动装配 Filter、日志 Appender 与出站传播（传统非 Boot / Log4j 1.x 项目可只放单个 `golog-all` JAR 并在日志配置里声明 `GologAppender`）：
  ```yaml
  golog:
    endpoint: ${GOLOG_ENDPOINT}
    api-key: ${GOLOG_API_KEY}
    service: order-svc
  ```
- **Python**（挂到 root logger，Web/HTTP 适配见 [sdk/python/README.md](sdk/python/README.md)）：
  ```python
  import golog
  golog.init()    # 读取 GOLOG_*
  golog.install() # 挂载 golog.Handler 到 root logger
  ```
- **Node.js**（pino + Fastify + 出站 `fetch`，详见 [sdk/node/README.md](sdk/node/README.md)）：
  ```ts
  import * as golog from '@wyeye/golog-sdk';        // 装 tarball / npmjs 包时为 'golog-sdk'
  import { createPinoStream } from '@wyeye/golog-sdk/pino';
  import { gologFastify } from '@wyeye/golog-sdk/fastify';
  golog.init();                                  // 读 GOLOG_*
  // pino({}, pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]))
  await app.register(gologFastify);              // 每个请求一个 SERVER span
  ```
- **零代码 OTLP/HTTP**（如 OpenTelemetry Java Agent）：
  ```bash
  export OTEL_SERVICE_NAME=order-svc
  export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
  export OTEL_EXPORTER_OTLP_ENDPOINT=https://logs.example.com
  export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <ingest-key>"
  java -javaagent:opentelemetry-javaagent.jar -jar app.jar
  ```

### 核心机制与注意点

- **日志与链路自动关联**：入站中间件提取 W3C `traceparent`（无则按采样率新建）并同步 `trace_id`/`span_id` 到上下文/MDC，响应头自动回写 `X-Trace-Id`；出站客户端自动注入 `traceparent`。日志始终携带 `trace_id`（不受采样影响），错误 Span 默认全量上报。
- **不阻塞业务**：日志经敏感字段脱敏后写入进程内有界队列，后台线程批量 gzip 压缩并携带幂等 `batch_id` 上报与退避重试；队列满时优先丢弃 `DEBUG`/`INFO`（`WARN+` 享有预留），绝不阻塞业务或抛异常，可通过 `cl.Stats()` / `Golog.get().stats()` / `golog.stats()` / `client.stats()`（Node.js）查看丢弃与错误计数。
- **可见性预期**：Live Tail 实时推送；`WARN+` 与采样 Span 秒级可查；`INFO`/`DEBUG` 在 S3 分段封存后可历史检索（默认 ≤ 5 分钟）。
- **生命周期注意**：Java 与 Python 自动关停刷盘，Node.js 仅在事件循环自然排空时刷盘（信号处理里先 `await golog.shutdown()` 再 `process.exit()`），**Go 必须显式 `defer cl.Close(...)`**；Python 多进程（Gunicorn/Uvicorn）须在 worker 启动钩子里调用 `golog.init()`；Spring Boot 缺 `golog.endpoint` 时 Starter 静默不启用，且切勿与 OTel Java Agent 同时开启。

### 多语言 SDK 与安装

各语言 SDK 统一实现上报协议 **v1**（[docs/protocol.md](docs/protocol.md)），并通过同一套跨语言一致性测试向量校验（[`sdk/testdata/protocol/serialization.json`](sdk/testdata/protocol/serialization.json)）。

| SDK | 运行时 / 框架 | 特点 | 文档 |
|---|---|---|---|
| **Go** | Go 1.23+，`log/slog`、`net/http`、`gin`（独立 module） | 核心零第三方依赖；`WrapTransport` 出站传播 | [sdk/go/README.md](sdk/go/README.md) |
| **Java** | JDK 8 / 17，Logback、Log4j2、Log4j 1.x、Servlet（`javax`/`jakarta`）、Spring Boot 2.7 / 3.2 | `golog-core` 零依赖；老项目单 jar `golog-all`；支持 `@Traced` 与 RestTemplate/WebClient/Feign/OkHttp | [sdk/java/README.md](sdk/java/README.md) |
| **Python** | Python 3.8+，Flask、Django、FastAPI/Starlette、WSGI、`requests`/`httpx`/`aiohttp` | 纯标准库核心；`contextvars` 异步上下文；支持 `os.register_at_fork`（Gunicorn/Uvicorn） | [sdk/python/README.md](sdk/python/README.md) |
| **Node.js** | Node 20+，pino、Fastify、Express/Connect（`node:http`）、`fetch` | 运行时零依赖；`AsyncLocalStorage` 上下文；ESM + CJS + 类型声明 | [sdk/node/README.md](sdk/node/README.md) |
| **OTLP** | 任意 OpenTelemetry SDK / Java Agent | 通过 `POST /v1/logs` 与 `POST /v1/traces` 零代码接入 | [docs/protocol.md](docs/protocol.md) |

**快速安装（`v0.1.0`；Node.js SDK 发布在 GitHub Packages，其余仓库均为公网）**（自动发版说明见 [docs/release.md](docs/release.md)）：

- **Go**：`go get github.com/wyeye/goLogs/sdk/go@v0.1.0`（Gin 适配：`go get github.com/wyeye/goLogs/sdk/go/middleware/gin@v0.1.0`）
- **Java（Maven Central）**：`io.github.wyeye:golog-spring-boot3-starter:0.1.0` / `golog-spring-boot2-starter:0.1.0` / `golog-all:0.1.0`
- **Python（PyPI）**：`pip install golog-sdk`（可选扩展：`[flask]`、`[django]`、`[fastapi]`、`[requests]`、`[httpx]`、`[aiohttp]`）
- **Node.js（GitHub Packages）**：先把 `@wyeye` 指向 GitHub Packages，再安装 `@wyeye/golog-sdk@0.1.0`：

  ```bash
  echo "@wyeye:registry=https://npm.pkg.github.com" >> .npmrc
  npm install @wyeye/golog-sdk
  ```

  即使包已设为公开，GitHub Packages 仍要求一个带 `read:packages` 权限的 GitHub Token，`.npmrc` 请不要提交到 git：

  ```bash
  echo "//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}" >> .npmrc
  ```

  免登录替代方案：直接安装 `sdk/node/v0.1.0` Release 上的 tarball：`npm install https://github.com/wyeye/goLogs/releases/download/sdk/node/v0.1.0/golog-sdk-0.1.0.tgz`（该 tarball 仍使用不带 scope 的包名 `golog-sdk`，导入路径相应为 `golog-sdk`）。后续会继续发布到公网 npmjs；核心零运行时依赖，适配器位于 `@wyeye/golog-sdk/pino`、`/fastify`、`/http`、`/fetch`。
- **容器镜像（GHCR，`linux/amd64` + `linux/arm64`）**：`docker pull ghcr.io/wyeye/gologs:0.1.0`

完整接入一页纸与版本兼容矩阵见 [docs/sdk-quickstart.md](docs/sdk-quickstart.md)，SDK 详细设计见 [docs/sdk-design.md](docs/sdk-design.md)。

---

## AI Agent MCP 快速接入

`query` 角色可选开启只读、无状态的 **MCP Streamable HTTP** 端点 `POST /mcp`（默认关闭），让 AI 编程与运维 Agent 以与 Web 控制台完全一致的查询语义排查线上问题。

### 1. 在 `golog.yaml` 中启用 `query.mcp`

```yaml
query:
  mcp:
    enabled: true
    max_result_bytes: 65536       # 单次返回字节上限，超限时从列表尾部裁剪并附带 truncated=true 与翻页提示
    default_limit: 20             # 省略 limit 时的默认页大小
    rate_limit_per_min: 60        # 每 token 每分钟 tools/call 次数（0 = 不限）
    tokens:
      - name: ci-agent            # 审计日志标识（绝不打印令牌明文）
        token: "replace-with-a-real-16+-char-token" # 或 token_file: /etc/golog/mcp-agent.token
        apps: ["order-platform"]  # 展开为该应用下注册的服务（["*"] 表示全权限）
        services: ["pay-svc"]     # 与 apps 取并集；apps 与 services 至少填一个
```

### 2. 配置 Claude Code / Cursor 或任意 Streamable HTTP MCP 客户端

```json
{
  "mcpServers": {
    "golog": {
      "type": "http",
      "url": "https://golog.example.com/mcp",
      "headers": {
        "Authorization": "Bearer <mcp_token>"
      }
    }
  }
}
```

或通过 Claude Code CLI 一行添加：

```bash
claude mcp add --transport http golog https://golog.example.com/mcp \
  --header "Authorization: Bearer <mcp_token>"
```

### 3. 9 个只读工具与安全护栏

- **9 个只读工具**：`search_logs`、`get_log`、`get_log_context`、`search_traces`、`get_trace`、`list_services`、`list_service_instances`、`stats_overview`、`get_server_time`。
- **内置护栏**：独立于控制台令牌的专属 Bearer 鉴权、强制按令牌配置 `apps`/`services` 服务白名单、强制时间范围与查询窗口上限、按令牌限流（`rate_limit_per_min`）、结果字节上限尾部裁剪（`max_result_bytes`）与游标翻页提示、Origin 校验防 DNS rebinding，以及每次调用的结构化审计日志（`access audit: mcp tools/call`）。

完整协议细节、作用域规则与安全说明见 **[docs/mcp.md](docs/mcp.md)**（[English](docs/mcp.en.md)）。

---

## 生产部署概览

生产环境由 DBA 使用 `golog-ddl` 预建表（应用数据库账号仅需 DML 权限），并按角色拆分部署：

```bash
# 生成静态表与未来 N 天热表 DDL 供 DBA 执行
golog-ddl plan --dialect mysql --tz Asia/Shanghai --from 2026-01-01 --days 30 --with-static

# 或由持有独立 DDL 账号的定时任务直接建表（只建不删、幂等）
golog-ddl apply --dialect mysql --dsn "$DDL_DSN" --tz Asia/Shanghai --days 7

# 上线前校验配置并排查不安全默认值
golog-server config-check --config /etc/golog/golog.yaml

# 按角色独立启停与扩缩容
golog-server --config /etc/golog/golog.yaml --roles collector
golog-server --config /etc/golog/golog.yaml --roles chunker,indexer,query
golog-server --config /etc/golog/golog.yaml --roles compactor,retention
```

完整部署指南、配置项参考、Prometheus 指标、安全加固与故障处置手册见 [docs/operations.md](docs/operations.md)。

---

## 仓库目录

| 路径 | 内容 |
|---|---|
| [`server/`](server/) | Go 服务端（`golog-server`、`golog-ddl`、`golog-loadgen`）、DDD 限界上下文、`glseg v2` 编解码、SQL 迁移与内嵌 UI 宿主 |
| [`sdk/go/`](sdk/go/) | Go SDK（核心、`middleware/nethttp`、`middleware/gin`） |
| [`sdk/java/`](sdk/java/) | Java Maven 多模块 SDK（`core`、`logback`、`log4j2`、`log4j1`、`servlet-javax/jakarta`、`spring-boot2/3-starter`、`golog-all`） |
| [`sdk/python/`](sdk/python/) | Python SDK（`golog-sdk`）及可选框架适配器 |
| [`sdk/node/`](sdk/node/) | Node.js SDK（GitHub Packages 上的 `@wyeye/golog-sdk`），含 pino / Fastify / Express / fetch 适配器 |
| [`web/`](web/) | React 18 + TypeScript + Vite 控制台及无依赖 Mock API（`npm run mock`） |
| [`examples/`](examples/) | 跨语言微服务示例（`java-legacy`、`java-gateway`、`go-inventory`、`py-pricing`） |
| [`deploy/`](deploy/) | 多阶段 `Dockerfile`、`docker-compose.yml`、`docker-compose.full.yml`、`golog.example.yaml` |
| [`scripts/`](scripts/) | DDD 依赖检查（`depcheck.sh`）、端到端测试（`e2e.sh`）、压测脚本（`loadtest.sh`） |
| [`docs/`](docs/README.md) | 架构、领域模型、协议、API、`glseg v2`、存储、运维与性能压测文档 |

---

## 项目状态与验证

- **已完成**：服务端全部角色、Go / Java / Python / Node.js 四语言 SDK、内嵌 Web UI、跨语言示例、单元/竞态/集成测试（`make ci`）以及全链路端到端验证（`make e2e`）。
- **合成数据容量压测**（[docs/loadtest.md](docs/loadtest.md)）：单进程 `--roles all` 通过 2,300 条/秒持续 10 分钟（约合 200 GB/天）+ 12,000 条/秒峰值（以及 40,000 条/秒短时上探），S3 分段清单与热表零丢失核对一致。
- **待真实生产环境验证**：GoldenDB 真实可写库兼容性 spike（[docs/ddl/goldendb/README.md](docs/ddl/goldendb/README.md)）与真实业务日志样本验证（压缩比、词元索引/Bloom 饱和率、真实 S3 并发 Range GET 延迟）。

---

## 文档导航

完整索引请见 **[docs/README.md](docs/README.md)**。

| 主题 | 文档 |
|---|---|
| 架构与存储 | [docs/architecture.md](docs/architecture.md) · [docs/storage.md](docs/storage.md) · [docs/glseg.md](docs/glseg.md) · [docs/ddl/mysql/](docs/ddl/mysql/) |
| 上报协议、查询 API 与 MCP | [docs/protocol.md](docs/protocol.md) · [docs/api.md](docs/api.md) · [docs/mcp.md](docs/mcp.md)（[English](docs/mcp.en.md)） |
| SDK 接入与示例 | [docs/sdk-quickstart.md](docs/sdk-quickstart.md) · [docs/sdk-design.md](docs/sdk-design.md) · [docs/examples.md](docs/examples.md) |
| 运维、压测与发布 | [docs/operations.md](docs/operations.md) · [docs/loadtest.md](docs/loadtest.md) · [docs/release.md](docs/release.md) |

---

## 参与贡献与安全

- 欢迎提 Issue 和 Pull Request！本地环境搭建、DDD 依赖检查与测试命令请参阅 [CONTRIBUTING.md](CONTRIBUTING.md)。
- 如发现安全漏洞，请遵循 [SECURITY.md](SECURITY.md) 私下披露。

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源。
