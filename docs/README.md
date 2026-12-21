# goLogs 文档索引

项目首页见 [README.md](../README.md) / [README.zh-CN.md](../README.zh-CN.md)。

## 架构与存储

| 文档 | 内容 | 目标读者 |
|---|---|---|
| [architecture.md](architecture.md) | 总体架构、写入/查询路径、角色分工、安全、可观测性与核心配置 | 后端 / 架构 |
| [storage.md](storage.md) | 关系库（MySQL / GoldenDB）与 S3 分层存储、DBA 预建模式、容量预算 | 后端 / DBA |
| [glseg.md](glseg.md) | `glseg v2` S3 列式分段格式、块级倒排索引、Bloom 与提交协议 | 后端 |
| [ddl/mysql/](ddl/mysql/) | MySQL 8.0 元数据表与日表 DDL 模板 | DBA / 后端 |
| [ddl/goldendb/README.md](ddl/goldendb/README.md) | GoldenDB 方言差异与生产兼容性验证清单 | DBA / 后端 |

## 协议与 API

| 文档 | 内容 | 目标读者 |
|---|---|---|
| [protocol.md](protocol.md) | 上报协议 v1、字段限额、OTLP/HTTP 映射、W3C 链路传播 | SDK / 业务接入 |
| [api.md](api.md) | 查询与管理 HTTP API、窗口策略、游标分页、Live Tail SSE、错误码 | 前端 / 后端 |
| [mcp.md](mcp.md) · [English](mcp.en.md) | 面向 AI Agent 的只读 MCP Streamable HTTP 端点（`POST /mcp`）、工具清单、令牌作用域与限流 | AI Agent / 后端 / 运维 |

## SDK 与示例

| 文档 | 内容 | 目标读者 |
|---|---|---|
| [sdk-quickstart.md](sdk-quickstart.md) | SDK 接入一页纸：Key、配置、依赖、生命周期、验证与兼容矩阵 | 业务接入 |
| [sdk-design.md](sdk-design.md) | Go / Java / Python / Node.js SDK 统一行为规范与模块设计 | SDK 开发 / 业务接入 |
| [examples.md](examples.md) | Java (Boot 2/3) → Go → Python 跨语言示例与 `make e2e` 说明 | 所有人 |
| [Go SDK README](../sdk/go/README.md) | Go SDK 配置、中间件（`net/http`、`gin`）与行为详情 | Go 接入 |
| [Java SDK README](../sdk/java/README.md) | Java 多模块 SDK、Logback/Log4j2/Log4j 1.x、Servlet、Spring Boot Starter、`golog-all` | Java 接入 |
| [Python SDK README](../sdk/python/README.md) | Python SDK 配置、Flask/Django/FastAPI/WSGI 与出站 HTTP 适配 | Python 接入 |
| [Node.js SDK README](../sdk/node/README.md) | Node.js SDK（GitHub Packages 上的 `@wyeye/golog-sdk`）配置、pino/Fastify/Express/fetch 适配与 `AsyncLocalStorage` 上下文 | Node.js 接入 |
| [Web UI README](../web/README.md) | React 18 + TypeScript + Vite 前端架构、本地 Mock API 与嵌入式构建 | 前端 |

## 运维、压测与发布

| 文档 | 内容 | 目标读者 |
|---|---|---|
| [operations.md](operations.md) | 角色拆分部署、容器化、配置参考、Redis/DBA 要求、指标告警与故障 Runbook | 运维 / SRE |
| [loadtest.md](loadtest.md) | `golog-loadgen` 压测方法、合成负载结果与容量规划结论 | 运维 / 后端 |
| [release.md](release.md) | 公网发布手册：Go Modules、Maven Central、PyPI、GitHub Releases 与 GHCR | 维护者 |

---

### 推荐阅读顺序

- **业务接入方**：[sdk-quickstart.md](sdk-quickstart.md) → 对应语言 SDK README → [examples.md](examples.md) → [protocol.md](protocol.md)
- **运维 / DBA**：[architecture.md](architecture.md) → [operations.md](operations.md) → [storage.md](storage.md) → [ddl/mysql/](ddl/mysql/) · [ddl/goldendb/README.md](ddl/goldendb/README.md)
- **后端贡献者**：[architecture.md](architecture.md) → [protocol.md](protocol.md) → [api.md](api.md) → [storage.md](storage.md) → [glseg.md](glseg.md) → [CONTRIBUTING.md](../CONTRIBUTING.md)
