# 运维手册（golog-server）

本文覆盖部署、配置项、Redis/关系库（DBA）要求与常见故障处置。设计与数据模型见
[architecture.md](architecture.md)、[storage.md](storage.md)。

## 1. 部署形态

`golog-server` 是单一二进制，用 `--roles` 选择角色：

| 角色 | 职责 | 可扩展性 |
|---|---|---|
| `collector` | 校验/采样/配额/雪花 ID/写 DurableBuffer、Live Tail 发布 | 无状态，≥2 副本，前置 LB |
| `chunker` | 消费 buffer，封存 S3 glseg 分段并提交清单 | 按分区抢占 Redis 租约，可多副本 |
| `indexer` | 消费 buffer，写 `log_hot_*` / `span_hot_*` | 按分区抢占租约，可多副本 |
| `compactor` | 合并小分段、清理孤儿对象 | 单例（Redis 租约） |
| `retention` | 过期清单/S3 删除、日表巡检 | 单例（Redis 租约） |
| `query` | 查询/管理 API、Live Tail SSE、Web UI | 无状态，可多副本 |

开发/小规模部署可用 `--roles all` 单进程。生产推荐至少拆成
`collector` 与 `chunker,indexer,query` 两组（两组之间只通过 MySQL/Redis/S3 协作，
可分别扩缩容）：

```bash
# 采集进程
golog-server --config /etc/golog/golog.yaml --roles collector
# 消费与查询进程
golog-server --config /etc/golog/golog.yaml --roles chunker,indexer,query
# 单例任务（可独立进程，也可并入上面的组）
golog-server --config /etc/golog/golog.yaml --roles compactor,retention
```

所有进程必须共享同一 MySQL schema、Redis 实例与前缀、S3 bucket 与 `bucket_tz`。

### 1.1 容器

可直接拉取预构建的公开多架构镜像（支持 `linux/amd64` 与 `linux/arm64`），也可从源码自行构建：

```bash
docker pull ghcr.io/wyeye/gologs:0.1.0                           # 公开多架构镜像（x86_64 / arm64）
docker build -f deploy/Dockerfile -t golog-server:dev .          # make docker-image
docker compose -f deploy/docker-compose.full.yml up -d --build   # 全套开发栈
```

镜像多阶段构建：Node 构建 `web/` → Go 静态二进制（`CGO_ENABLED=0`，UI 通过
`go:embed` 打入）→ Alpine 非 root 运行，`HEALTHCHECK` 调 `/healthz`（子路径部署时用
`-e GOLOG_HEALTHCHECK_PATH=/gologs/healthz` 覆盖，见 §2.4）。
生产挂载配置与令牌文件，不把 secret 写进镜像：

```bash
docker run -d --name golog \
  -p 8080:8080 \
  -v /etc/golog/golog.yaml:/etc/golog/golog.yaml:ro \
  -v /etc/golog/console-tokens:/etc/golog/console-tokens:ro \
  -e GOLOG_MYSQL_DSN='golog:…@tcp(mysql:3306)/golog' \
  -e GOLOG_REDIS_PASSWORD='…' \
  -e GOLOG_S3_ACCESS_KEY='…' -e GOLOG_S3_SECRET_KEY='…' \
  golog-server:1.0.0
```

升级/回滚：滚动重启各副本；`collector` 与消费/查询组可以独立滚动。分段格式带
`format_version`（当前写入 `glseg v2`，详见 [glseg.md](glseg.md)），未来升级格式版本时新版本须兼容读取既有分段。

### 1.2 进程启动顺序（单进程内部）

1. 读取并严格校验 YAML（未知键即启动失败），应用 `GOLOG_*` 环境变量覆盖；
2. 初始化结构化日志（stdout，不写回本系统）；
3. 打开 MySQL，校验静态表与未来 `ddl_lookahead_days` 天的日表。**静态表**缺失在
   生产是启动失败（打印 DBA 命令；`--auto-migrate` 仅开发用）；**热日表**缺失只是
   WARN（日志 `hot day tables are missing; continuing`），进程继续启动：`/readyz`
   的 `day_tables` 为非关键告警并发布 `golog_hot_missing_tables`，Indexer 对该批退避
   重试（超过 `indexer.missing_table_skip_after` 后跳过并记录缺口待回放）。否则一次
   晚到的 DBA 建表会把所有热表角色打成崩溃循环（[storage.md](storage.md) §4.2）；
   配置了 `database.ddl_dsn` 时，启动会先用该 DDL 账号补建缺失的日表（见 §4“进程内自动建日表”），
   仍建不出来的才按上面的 WARN 处理；
4. 写入/校验 `sys_meta`（`schema_version`、`bucket_tz`，不一致拒绝启动）；
5. 连接 Redis（Ping）；
6. 需要分段的角色按 `storage.type` 创建对象存储客户端：`s3`（默认，`s3.create_bucket`
   仅在开发时自动建桶）或 `local`（本地目录，见 §2.3）；
7. 通过 Redis 租约认领雪花节点位（10 位，`golog:node:{<n>}` 与实例键
   `golog:node:{<n>}:i`，花括号是 Redis Cluster 哈希标签），持续续期。两个键分别保存
   owner（`node.id`）和本进程随机 `instance` 令牌：同一 `node.id` 的第二个进程不会
   “复用”已占用的节点位（避免两个进程共享同一节点位而生成重复 ID），而是顺延到下一
   个空闲位；
8. 装配角色组件（含 DurableBuffer Trimmer 循环），起后台循环，最后开始监听 HTTP。

任一关键步骤失败退出码为 1，日志给出原因。启动失败不会留下半初始化状态（已打开
的客户端会被关闭，节点位租约被释放）。

### 1.3 优雅退出

信号本身**不**直接取消任何请求或后台循环（`appCtx`/请求 base context 都从
`context.WithoutCancel(信号 ctx)` 派生），退出顺序完全由 `Shutdown` 编排，因此收到
`SIGTERM` 时在途请求仍能正常完成：

`SIGINT`/`SIGTERM` 触发 → HTTP `Shutdown`（停止接受新连接；在途请求在
`http.shutdown_timeout`，默认 30s 内完成）→ 排空窗口结束后取消请求 base context
（关闭 Live Tail/SSE）→ 取消后台循环（Chunker 封存打开的分段、HotIndexer 提交最后
一批、usage 聚合器做最终落库）并等待它们退出 → 再执行一次 `Chunker.FlushAll` →
释放节点位租约 → 关闭 MySQL/Redis → 退出。若后台任务已经致命失败，进程以非 0 退出
码结束。

关于长连接（Live Tail / SSE）：`http.Server.Shutdown` 会等待所有活动连接，而 SSE
永不自行结束。因此退出时先给普通请求 `5s` 的排空窗口，随后取消所有请求的 base
context（SSE 处理器观察到后关闭流并返回），再继续排空；排空超时只记 WARN，**不再**
把退出码置为 1。即“有 UI 开着 Live Tail 时重启”是干净退出（exit 0）。

节点位租约丢失（Redis 不可用超过 TTL 30s）时：进程先撤销雪花分配器（此后不再分配
任何记录 ID，在途请求答 `503 BACKEND_UNAVAILABLE`），再取消后台循环并退出。

## 2. 配置参考

配置样例见 `deploy/golog.example.yaml`（每一项都有注释）。要点：

| 段 | 关键项 | 说明 |
|---|---|---|
| `roles` | `all` / 列表 | 可用 `--roles` 覆盖 |
| `node.id` | 默认 `<hostname>-<pid>` | 必须全局唯一：节点位租约 owner、`usage_hourly.node_id` |
| `http` | `listen`、`base_path`、超时、TLS、`console_tokens[_file]`、`auth_disabled`、`metrics_token` | **`write_timeout` 保持 0**，否则 SSE 被切断；控制台令牌（`console_tokens`）**每个至少 12 字符**（`MinConsoleTokenLen`，等同完全管理权限）；`metrics_token` 保护 `/metrics` 与详细 `/readyz`（见 §5），设置时至少 16 字符；`base_path` 把整个 HTTP 面挂到一个 URL 前缀下（如 `/gologs`，见 §2.4） |
| `mysql` | `dsn`、`dialect`、连接池 | `dialect=mysql|goldendb` |
| `redis` | `addrs`、`master_name`、`tls`、`prefix` | 多地址无 `master_name` ⇒ cluster |
| `storage` | `type`（`s3` 默认 / `local`）、`local.dir` | 对象存储后端选择（§2.3）；`type` 为空按 `s3` 处理（向后兼容），只有 `type: s3` 才要求 `s3.endpoint`/`s3.bucket` |
| `s3` | `endpoint`（无 scheme）、`bucket`、`path_style`、`ca_file` | 生产用环境变量给密钥；`storage.type: local` 时不使用本段 |
| `buffer` | `partitions`(16)、`groups`、`trim_interval`(60s)、`max_len_approx`、`compression`、`hot_split`、`hot_max_len_approx` | 改分区数需要清空/迁移旧 Stream；`max_len_approx` 只是应急硬上限（默认 `2 × ingest.max_partition_len`，负值关闭），必须大于 `ingest.max_partition_len`；`hot_split` 是 R2 热流分离（默认 false，切换必须按 §5.1 R7 排空），`hot_max_len_approx` 是热流的应急上限（0 = 跟随 `max_len_approx`） |
| `bucket_tz` | 默认 `Asia/Shanghai` | **首启后不可更改**（写入 `sys_meta` 校验） |
| `retention` | `hot_days`(15)、`cold_days`(180)、`hot_min_level`(WARN)、janitor/巡检间隔 | |
| `ingest` | 协议限额、`spread_services`、`max_partition_len`、`max_services_per_app`(500)、`max_inflight_bytes`(256MiB，`-1` 关闭限流)、`group_commit_window`(0 = 关闭，≤50ms)、`group_commit_max_bytes`(=`entry_target_bytes`)、各开关 | 默认值即 docs/protocol.md §1.1；`batch_id` 限 1..64 字节 `[A-Za-z0-9_-]`（否则 400 `INVALID_PARAM`）；每个**落到热表列/资源字段**的 `limits.*` 字节上限**不得超过对应热表列/资源字段的 DDL 宽度**（`max_field_name_bytes` 只限制字段键名长度，仅有“必须 > 0”校验；具体列宽为 `msg`/`stack`/`fields` ≤65535，`logger`/`caller`/`name` ≤255，`thread`/`service`/`instance` ≤128，`status_message` ≤512，`resource_field` ≤255（资源字段预截断上限，见 [storage.md](storage.md) §3.3.1)），超过即启动失败——热表用 `INSERT IGNORE`，超长值会被静默截断（[storage.md](storage.md) §3.3.1） |
| `chunker` | `segment_target_raw_bytes`(64MiB)、`segment_max_age`(5m)、`block_raw_bytes`(1MiB)；内存/背压阀 `max_open_builders`(4000)、`builder_overhead_bytes`(64KiB)、`max_pending_builders`(256)、`max_pending_spool_bytes`(4GiB)；`dead_letter_prefix`(`dlq/`) | builder 数×固定开销是除 NDJSON 之外的第二道内存阀（超出提前封存最旧 builder）；待重试 builder/spool 超限则**停止读取新条目**（把 S3/清单故障变成背压，R1-003/R1-029） |
| `indexer` | `batch_rows`、`batch_wait`、租约/退避、`dead_letter_prefix`(`dlq/`)、`missing_table_skip`(true)/`missing_table_skip_after`(30m) | 死信 sink 总是启用，所以 **indexer 角色也需要 `s3.*`** 配置（与 chunker 共用一个死信区） |
| `compactor` | `min_segments`、`max_merged_raw_bytes`(256MiB)、`interval`(5m)、`settle_after`(10m)、`batch_limit`、`orphan_age`(2h)、`gc_interval`(6h)、`lease_ttl`(30s) | 合并分组为 (kind, service, 接收小时)，最旧桶优先；`gc_interval`/`lease_ttl` 直接生效在 Compactor 的 `Run` 循环（孤儿 GC 间隔、单例租约 TTL，R3-010） |
| `query` | `timeout`(30s)、`scan_budget_bytes`(5GiB)、`scan_budget_segments`(5000)、`cursor_secret`、窗口上限、`concurrency`(32)、`max_lookup_footer_reads`(32)、`max_spans_per_trace`(50000)、`max_by_trace_spans`(50000)、`max_keyword_scan_rows`(20000)、`max_limit`(1000)、`stream_write_timeout`(30s)、`max_streams`(256) | `cursor_secret` 所有 query 节点一致；三个预算决定“慢查询”是失败、截断还是跳过而不是无尽扫描；`max_limit` 的有效值是 `min(配置, 1000)`，超过 1000 启动校验失败；Live Tail 每次写+flush 都用 `stream_write_timeout`，`max_streams` 限制单节点并发 SSE（超出 503 `TOO_MANY_STREAMS` + `Retry-After`） |
| `query.mcp` | `enabled`(false)、`max_result_bytes`(65536)、`default_limit`(20)、`rate_limit_per_min`(60)、`allowed_origins`、`tokens[]{name,token/token_file,apps,services}` | 只读 MCP 端点 `POST /mcp`（[mcp.md](mcp.md)）；`enabled: true` 时至少一个令牌（`http.auth_disabled` 除外），每个令牌 `apps`/`services` 至少填一个，令牌 ≥16 字符且不得含 `change-me`；`apps: ["*"]` 为全部权限 |
| `logging` | `level`、`json` | 推荐生产 `json: true` |

### 2.1 环境变量覆盖

| 变量 | 覆盖项 |
|---|---|
| `GOLOG_CONFIG` | 默认配置文件路径（默认 `./golog.yaml`） |
| `GOLOG_MYSQL_DSN` / `GOLOG_MYSQL_DIALECT` | `mysql.dsn` / `mysql.dialect`（向后兼容别名） |
| `GOLOG_DB_DSN` / `GOLOG_DB_DRIVER` / `GOLOG_DB_SCHEMA` | `database.dsn` / `database.driver` / `database.schema`（方言中立写法；`driver` 取 `mysql`/`goldendb`/`postgres`） |
| `GOLOG_DB_DDL_DSN` | `database.ddl_dsn`（可选：只用于建日表的 DDL 账号，见 §4） |
| `GOLOG_REDIS_ADDRS`（逗号分隔）/ `GOLOG_REDIS_USERNAME` / `GOLOG_REDIS_PASSWORD` / `GOLOG_REDIS_DB` / `GOLOG_REDIS_PREFIX` | `redis.*` |
| `GOLOG_S3_ENDPOINT` / `GOLOG_S3_ACCESS_KEY` / `GOLOG_S3_SECRET_KEY` / `GOLOG_S3_BUCKET` / `GOLOG_S3_REGION` / `GOLOG_S3_USE_SSL` / `GOLOG_S3_PATH_STYLE` | `s3.*` |
| `GOLOG_STORAGE_TYPE` / `GOLOG_STORAGE_LOCAL_DIR` | `storage.type` / `storage.local.dir` |
| `GOLOG_CONSOLE_TOKENS`（逗号分隔） | `http.console_tokens` |
| `GOLOG_CURSOR_SECRET` | `query.cursor_secret` |
| `GOLOG_NODE_ID` / `GOLOG_LOG_LEVEL` / `GOLOG_HTTP_LISTEN` / `GOLOG_BUCKET_TZ` | 同名配置项 |
| `GOLOG_HTTP_METRICS_TOKEN` | `http.metrics_token`（保护 `/metrics` 与详细 `/readyz`） |
| `GOLOG_HTTP_BASE_PATH` | `http.base_path`（子路径部署，如 `/gologs`，见 §2.4） |
| `GOLOG_CHUNKER_DEAD_LETTER_PREFIX` / `GOLOG_INDEXER_DEAD_LETTER_PREFIX` | `chunker.dead_letter_prefix` / `indexer.dead_letter_prefix`（死信区前缀，默认 `dlq/`） |

YAML 字符串值支持 `${VAR}` 与 `${VAR:-default}`；未设置且无默认值是配置错误。
启动日志与 `golog-server config-check` 只输出脱敏后的配置（密码、密钥、令牌、
DSN 口令、游标密钥均为 `***redacted***`）。用 `config-check` 在发布前校验：

```bash
golog-server config-check --config /etc/golog/golog.yaml
```

### 2.2 启动告警（配置合法但不安全）

除了“不合法即启动失败”的硬校验，进程启动时还会把**合法但只适合开发环境**的配置打成 WARN（`Config.InsecureWarnings`），发布前逐条清掉：

| 告警 | 含义 | 处置 |
|---|---|---|
| `http.console_tokens still contains the example placeholder token` | 还在用样例里的 `<...>-change-me` 令牌 | 换成随机长令牌（≥12 字符），用 `GOLOG_CONSOLE_TOKENS` 或 `console_tokens_file` 注入 |
| `query.cursor_secret still contains the example placeholder secret` | 游标签名密钥是样例值（任何人可伪造分页游标） | 换成随机 32+ 字节值（`GOLOG_CURSOR_SECRET`），所有 query 节点一致 |
| `s3.secret_key is the example development secret` | 用的是 compose/样例里的开发 S3 密钥 | 用环境变量注入真实密钥 |
| `http.auth_disabled is set` | query 角色不鉴权（仅当 roles 含 `query`） | 生产必须关闭（§6） |
| `http.metrics_token is empty` | `/metrics` 与详细 `/readyz` 默认开放，会泄露应用名/流量等标签 | 设置 `metrics_token`（≥16 字符）或从网络层限制访问 |
| `storage.type is local` | 本地对象存储只适用于单节点（`roles: all`）或“一个 key 只有一个写进程”的共享文件系统；角色被拆到多进程时启动即告警 | 单机部署保持 `roles: all`；多进程请改用 `storage.type: s3`，**不要用 NFS**（§2.3） |
| `query.mcp.tokens still contains the example placeholder token` | MCP 令牌还是样例占位符 | 生成随机令牌（≥16 字符）并轮换（[mcp.md](mcp.md) §4） |
| `http.auth_disabled is set: the MCP endpoint accepts every request with full access` | `/mcp` 变成匿名全权限端点 | 生产必须关闭 `auth_disabled`，只通过 `query.mcp.tokens` 授权 |

### 2.3 本地对象存储模式（storage.type: local）

不想部署 S3/MinIO 时，可以让进程把分段直接写本地目录（`storage.type: local` +
`storage.local.dir`；环境变量 `GOLOG_STORAGE_TYPE` / `GOLOG_STORAGE_LOCAL_DIR`）。
最小示例见 `deploy/golog.local.example.yaml`。约束：

- **仅单节点**：`roles: all`（同一进程既写又读）。对象写入依赖进程内互斥 + POSIX
  `rename` 原子替换，把角色拆到多个进程时只有“每个 key 恰好一个写进程”的共享文件系统
  才勉强可用，启动会打 WARN；**不推荐 NFS**（rename/fsync 语义与并发锁都不可靠），
  也不要在多个进程间共享同一个目录作为通用方案；
- **磁盘是唯一事实来源**：`data/` 丢了这个时间段就查不到了，必须纳入备份/快照策略
  （与 `chunk_manifest` 一起备份，否则清单里指向的文件可能不存在）；
- 目录布局：对象在 `<dir>/data/<key>`，用户元数据在 `<dir>/meta/<key>.json`
  （sidecar，key 已小写化），上传暂存在 `<dir>/tmp/`（启动时清理 1 小时前的残留）；
- `chunk_manifest.s3_key` 存的是**相对 key**（如
  `logs/<service>/dt=20250101/hh=03/<id>.glseg`，无前导 `/`），因此从本地模式迁移到
  S3 只是把 `<dir>/data/` 下的同一批 key 原样上传；
- `/readyz` 的对象存储检查名为 `store`（S3 与本地两种后端共用），语义仍是“一次 HEAD
  探针”；
- 冷层容量 = 本地磁盘容量：`retention.cold_days` 到期后由 Retention/Janitor 删除对象，
  不需要 S3 的 Bucket 生命周期规则；磁盘水位要留出 Compactor 合并（临时 2 倍空间）
  与暂存文件的余量。

### 2.4 子路径部署（http.base_path）

默认所有路径都在根（`/api/v1/...`、`/v1/...`、`/mcp`、`/healthz`、`/metrics` 与 UI 的
`/assets/...`）。要让整个服务挂在 `https://xxx/gologs/` 这样的前缀下，设置
`http.base_path: /gologs`（或 `GOLOG_HTTP_BASE_PATH=/gologs`），并用**同一个前缀**构建
Web UI（资源与 API 都是绝对 URL，前缀是构建期决定的）：

```bash
make web-embed GOLOG_WEB_BASE=/gologs/
# 等价于：cd web && GOLOG_WEB_BASE=/gologs/ GOLOG_WEB_OUTDIR=../server/web/dist npm run build
# 自建镜像：docker build --build-arg GOLOG_WEB_BASE=/gologs/ -f deploy/Dockerfile -t golog-server .
```

行为：

- 前缀在**进程内**剥掉，所以反向代理**必须原样转发前缀**，不要 `rewrite` 去前缀、
  也不要用带 URI 的 `proxy_pass`（如 `proxy_pass http://upstream/;`）。配错时所有请求
  都答 404 JSON（`NOT_FOUND`，message 里写明进程实际挂载的前缀）；
- 所有路由整体平移：`/gologs/api/v1/logs`、OTLP `/gologs/v1/logs`、`/gologs/mcp`、
  `/gologs/healthz`、`/gologs/readyz`、`/gologs/metrics`、UI `/gologs/assets/...`；
  根路径不再提供任何路由（`/`、`/healthz` 返回 404 JSON）；
- `/gologs`（无尾斜杠）返回 308 到 `/gologs/`（否则 SPA 的相对引用会掉出前缀）；
- 采集端 SDK 的 `endpoint` 写带前缀的基地址（如 `https://xxx/gologs`），SDK 自己拼
  `/api/v1/ingest/logs`；MCP 客户端地址变为 `https://xxx/gologs/mcp`；
- 健康检查与指标抓取路径跟着改：容器镜像的 HEALTHCHECK 用
  `GOLOG_HEALTHCHECK_PATH=/gologs/healthz` 覆盖，k8s 的 `httpGet.path`、Prometheus 的
  `metrics_path` 同理；
- 前缀只接受普通路径段（字母数字与 `-_.~`，不得有 `//`、`.`、`..`），非法值启动即失败；
- UI 的前缀是构建期固定的：同一个二进制不能同时服务两个不同前缀。若网关把 UI 与 API
  分开挂，可用 `VITE_API_BASE` 单独指定 API 地址（可为绝对 URL）；
- 启动时会比对内嵌 UI 的构建前缀与 `http.base_path`，不一致打 WARN
  （`the embedded Web UI was built for a different URL prefix`）：此时 API 正常，但页面
  会白屏（资源 404），按提示用 `GOLOG_WEB_BASE` 重新构建即可。

nginx 示例（**不剥前缀**，`proxy_pass` 不带 URI）：

```nginx
location /gologs/ {
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Host $host;
    proxy_http_version 1.1;
    proxy_buffering off;              # Live Tail（SSE）不要缓冲
    proxy_read_timeout 3600s;
}
location = /gologs { return 308 /gologs/; }
```

## 3. Redis 要求

Redis 是写入路径的关键依赖（承担 Streams 持久缓冲、去重、配额、租约与 Live Tail）：

- 必须开启 AOF：`appendonly yes`，`appendfsync everysec`（故障切换可能丢失 ≤1s 已
  ACK 数据，已接受）；
- `maxmemory-policy noeviction`：绝不淘汰 Stream 或租约键；
- 容量：峰值 6MB/s × 约 5 分钟封存延迟 + 处理余量 ≈ 3~4GB，建议 ≥16GB 专用实例；
- 高可用：standalone/sentinel（`redis.master_name`）/cluster 均支持；
- 键空间（前缀 `redis.prefix`，默认 `golog:`）：`buf:{0..P-1}`、
  `hot:{0..P-1}`（R2 热流分离开启时；与同分区的 `buf` 共享 hash tag，供 `MULTI/EXEC` 双写）、
  `lease:{<name>}` 与 `lease:{<name>}:i`（每个进程的实例令牌）、
  `node:{<n>}` 与 `node:{<n>}:i`（`n ∈ 0..1023`）、`quota:{app}:{yyyymmdd}`、
  `batch:{app}:{batch_id}:{part}`、`tail:{service}`、`tail:watch:{service}`；
- 键名里的 `{...}` 是 **Redis Cluster 哈希标签**：R2 之后流键也带标签（`golog:buf:{3}`、
  `golog:hot:{3}`，同一分区的两条流固定落在同一 slot，collector 的双写事务因此在
  cluster 模式下不会报 `CROSSSLOT`）；租约键同理，一个租约的两个键固定落在同一 slot，
  续期/释放的 Lua 脚本因此在 cluster 模式下不会报 `CROSSSLOT`（HI-06）；不要手工改动
  这些花括号；手工运维命令请带标签（`XINFO STREAM golog:buf:{3}`，而不是 `golog:buf:3`）；
- 禁止 `FLUSHALL`/`FLUSHDB`；测试环境必须用自己的前缀；
- Redis 不可用时 Collector 返回 `503`（SDK 退避重试），查询仍可工作，Live Tail 降级。

## 4. 关系库 / DBA 要求

应用账号只有 DML 权限，**所有表由 DBA 预建，或由持有 DDL 账号的定时任务 `golog-ddl apply` 建**
（[storage.md](storage.md) §4.2）。
应用启动与每小时巡检未来 `ddl_lookahead_days` 天（默认 3）的日表：

```bash
# 静态表（元数据/控制表）
golog-ddl static --dialect goldendb > golog-static.sql
# 未来 N 天的热表（日志 + span），按月批量执行
golog-ddl plan --dialect goldendb --tz Asia/Shanghai --from 2025-01-01 --days 30 --with-static
# 过期热表清理
golog-ddl expire --keep-days 15 --dsn '…' --today 2025-01-31
# 上线前自检（缺表退出码 2）
golog-ddl check --dsn '…' --lookahead 3 --tz Asia/Shanghai
# 直接建表（见下“自动建日表”）
golog-ddl apply --dsn '<DDL 账号>' --days 7 --tz Asia/Shanghai
```

方言由 `--dialect` 选择（`mysql` 默认 / `goldendb` / `postgres`）：PostgreSQL 的
`static`/`plan` 输出独立的 `CREATE INDEX IF NOT EXISTS`（索引名带日表后缀，因为 PG 的索引名
是 schema 级全局唯一的），`expire` 的 `DROP TABLE` 用双引号引用标识符，`check`/`expire --dsn`
按 `current_schema()` 列表（[ddl/postgres/README.md](ddl/postgres/README.md)）。

日表命名 `log_hot_YYYYMMDD` / `span_hot_YYYYMMDD`，按**接收时间**在 `bucket_tz` 下落
桶。缺表时：

- HotIndexer 对该批无限退避重试（位点不推进，不丢数据），指标
  `golog_hot_missing_tables > 0`，`/readyz` 的 `day_tables` 检查给出 warning（但
  HTTP 仍 200，不影响采集/查询）；
- Chunker 不受影响（S3 分段）；缺失期间的 WARN+ 数据可按需用 S3 回填（后续版本）。
- Stream 长度由进程内的 **Trimmer** 维护：每 `buffer.trim_interval`（60s）按两组
  （chunker/indexer）已确认的最小位点执行 `XTRIM MINID`，任何组未确认的条目都不会被
  删除。容量规划必须满足
  `ingest.max_partition_len > partitions × trim_interval × 峰值条目录入速率 / partitions`
  的直觉约束（即：单分区 60s 内产生的条目数应远小于 50000），否则背压会被误触发。
  该计数只统计"尚未被裁剪"的条目，已确认条目下一轮裁剪即释放。

DBA 侧还需要：MySQL 8.0 / GoldenDB（READ-COMMITTED、`lower_case_table_names=1`、
`max_allowed_packet=16M`、`utf8mb4/utf8mb4_bin`），连接池按 `mysql.max_open_conns`
规划；备份 `chunk_manifest`、`app`、`app_key`、`retention_policy` 等元数据表
（对象存储是日志唯一事实来源，日表可重建；角色用 `storage.type: local` 时同样要备份
`storage.local.dir` 整个目录，见 §2.3）。

### 自动建日表（`golog-ddl apply`）

不想每月手工评审执行 `plan` 的输出时，用定时任务以**独立的 DDL 账号**执行 `golog-ddl apply`，
`golog-server` 的应用账号仍然只有 DML：

```bash
# 先看会建什么（不执行任何语句）
golog-ddl apply --dialect goldendb --dsn '<DDL 账号 DSN>' --tz Asia/Shanghai --days 7 --dry-run
# 每天执行一次：补齐 今天..今天+6 的日表（默认 --from 为 --tz 下的今天）
golog-ddl apply --dialect goldendb --dsn '<DDL 账号 DSN>' --tz Asia/Shanghai --days 7
# 首次上线：同时建静态表并补缺失的索引/列
golog-ddl apply --dialect goldendb --dsn '<DDL 账号 DSN>' --tz Asia/Shanghai --days 7 --with-static
```

- 只会**新建**：每条语句都是 `CREATE TABLE IF NOT EXISTS`，已存在的表一律跳过；**从不 `DROP`/改表**，
  过期清理仍用 `expire` 输出脚本交人确认。重复执行是安全的；定时任务请设置不并发（K8s `concurrencyPolicy: Forbid`），PostgreSQL 并发建同名表偶尔会撞系统目录唯一键。
- 账号权限（已在 MySQL 与 PostgreSQL 上实测）：只建日表时 `CREATE` 即可。账号有 `SELECT` 时，`apply` 会先探测
  哪些表已存在，输出“新建 N / 已存在 M”并支持 `--dry-run`；**没有 `SELECT` 时**探测不可用，`apply` 退化为对
  每张表执行 `CREATE TABLE IF NOT EXISTS` 并如实说明（无法区分新建/已存在），`--dry-run` 则直接报错而不是猜。
  `--with-static` 还要 `ALTER`、`INDEX` 与 `SELECT`（补索引/列前要查目录视图，MySQL 的 `information_schema`
  只显示账号有权限的表）。该账号只放在定时任务里，不要配进 `golog-server`。
- `--tz` 必须与服务端 `bucket_tz` 一致，否则日表日期会错位。`--days` 建议 ≥ `ddl_lookahead_days + 1`
  的 2 倍，这样任务连续失败几天也不会缺表。
- 输出不含 DSN；任一语句失败时退出码为 1，已创建的表会先打印出来。
- Kubernetes CronJob 示例：`schedule: "10 0 * * *"`，容器命令 `golog-ddl apply --dsn "$DDL_DSN" --days 7`，
  `DDL_DSN` 从 Secret 注入；之后用 `golog-ddl check`（缺表退出码 2）做告警兜底。

### 进程内自动建日表（`database.ddl_dsn`，可选）

不想维护定时任务时，可以让 `golog-server` 自己补建日表，但**仍然不给应用账号 DDL 权限**：
另配一个只用于建表的 DDL 账号，写进 `database.ddl_dsn`（或环境变量 `GOLOG_DB_DDL_DSN`）：

```yaml
database:
  driver: goldendb
  dsn: "golog_app:***@tcp(db:3306)/golog"      # 应用账号：只有 DML
  ddl_dsn: "golog_ddl:***@tcp(db:3306)/golog"  # DDL 账号：只需 CREATE（见下）
retention:
  ddl_lookahead_days: 3
  ddl_watch_interval: 1h
```

- **何时建**：每个进程启动时（凡是用到热表的角色），以及 `retention` 角色每 `ddl_watch_interval`
  一轮的巡检。只补 `今天..今天+ddl_lookahead_days` 里缺的日表；`/readyz` 的探测仍然只读，
  不会因为探活触发 DDL。
- **只建不删**：只执行 `CREATE TABLE IF NOT EXISTS`；**不建静态表、不 `DROP`、不改表**。
  静态表仍由 DBA 一次性建好（`golog-ddl static`，或 `golog-ddl apply --with-static`），过期清理仍用 `expire`。
- **不持有 DDL 连接**：每次建表现开一个短连接，用完即关；`golog-server` 平时只有应用账号的连接池。
  DDL 库不可达不会让启动失败：连接超时约 5 秒（黑洞地址实测 5.0s），之后行为退回到“缺表只告警”
  （`golog_hot_missing_tables > 0`，日志 `creating hot day tables with the DDL account failed`），恢复后下一轮巡检自动补上。
- **DDL 账号的最小权限**（实测）：
  - MySQL / GoldenDB：`GRANT CREATE ON <库>.* TO ddl 账号`，不需要 `SELECT`/`INSERT`/`DROP`/`ALTER`
    （进程内建表只发 `CREATE TABLE IF NOT EXISTS`，存在性由应用账号探测）。应用账号 `GRANT SELECT, INSERT, UPDATE, DELETE`
    是库级授权，新表自动可用。
  - PostgreSQL：表归创建者所有，**必须**给应用角色配默认权限，否则应用读不到新建的日表：

    ```sql
    GRANT USAGE, CREATE ON SCHEMA public TO golog_ddl;
    ALTER DEFAULT PRIVILEGES FOR ROLE golog_ddl IN SCHEMA public
      GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO golog_app;
    ```

    PG 没有“只能建表”的权限：表的所有者天然能 `DROP` 和读取它，所以 DDL 角色对自己建的日表有这些权利
    （服务端代码从不执行）；应用角色仍然不能建表或删表。
- **多节点安全**：几个节点同时建同一张表时，失败后会重新检查，表已存在就算成功。
- **两种方式二选一即可**：已有定时 `golog-ddl apply` 的环境不必再配 `ddl_dsn`；两者同时存在也不冲突（都是幂等的）。
- `ddl_dsn` 与 `dsn` 必须是同一个库、同一方言（`driver`/`schema` 共用）；配置打印与日志中该 DSN 的密码会被脱敏。
- 写错会**启动即失败**：`golog-server config-check` 与正常启动都会解析 `ddl_dsn`（只解析、不连接），格式错误直接报
  `database.ddl_dsn: …`，而不是等到每小时巡检才在日志里发现“永远建不出表”。账号密码错误、权限不足这类连接期问题则仍是
  “只告警”，不阻止启动。

## 5. 健康检查、指标与告警

> 配置了 `http.base_path`（§2.4）时，下表的路径都加上该前缀（如 `/gologs/healthz`），
> 根路径不再响应。

| 端点 | 语义 |
|---|---|
| `GET /healthz` | 进程存活，恒 200（不触碰依赖，避免后端故障引发误杀） |
| `GET /readyz` | 依赖就绪：`mysql`、`redis`、`store`（对象存储，S3 或本地）、`buffer` 为 critical（失败 ⇒ 503）；`day_tables` 缺表为 warning（200 + `status:"warning"`）。结果缓存 2s |
| `GET /metrics` | Prometheus。**配置 `http.metrics_token` 后**：`/metrics` 需要 `Authorization: Bearer <metrics_token>`（否则 401）；匿名访问 `/readyz` 只返回聚合状态（`{"status":"ok\|warning\|failed"}`，不含检查明细与错误文本），带 token 才返回完整报告；`/healthz` 始终开放。未配置 token 时三者均开放（开发默认） |

建议告警：

| 指标 | 含义 / 处置 |
|---|---|
| `golog_buffer_pending{group,stream}`、`golog_buffer_lag{group,partition,stream}` | 消费滞后持续上涨 ⇒ 扩容 chunker/indexer 或检查 S3/MySQL。`stream="buf"` 是 chunker 要读的全量流（`hot_split=false` 时 indexer 也读它），`stream="hot"` 是 R2 热流（indexer）。**indexer 落后只体现在 `stream="hot"`**，不再拖住 `buf`；`stream="buf"` 上出现 `group="indexer"` 的系列（R2 开启时）且 pending/lag 上涨 ⇒ 有人还在跑旧模式的 indexer 或该遗留组未排空（见 §5.1 R7） |
| `golog_buffer_len{partition,stream}` | 各分区每条流的条目数；`buf` 是采集背压（`ingest.max_partition_len`）的度量对象 |
| `golog_ingest_group_commit_entries`、`golog_ingest_group_commit_wait_seconds` | R2 微批：每次 flush 合并的请求数分布、最慢贡献者的等待时间。`entries` 中位数≈1 说明没有并发可合并（窗口白加延迟），`wait` 长期贴近 `ingest.group_commit_window` 说明窗口就是主要延迟 |
| `golog_buffer_used_memory_bytes` | 接近 Redis `maxmemory` ⇒ 扩容或调查消费停滞（Collector 会 429 背压） |
| `golog_chunk_failed_total{stage}` | 上传/校验/清单失败 ⇒ 查 S3、网络、`chunk_manifest` |
| `golog_hot_missing_tables` | >0 ⇒ 立即让 DBA 建表（`golog-ddl plan`） |
| `golog_compaction_backlog` | 持续增长 ⇒ Compactor 未运行/租约丢失/磁盘慢 |
| `golog_query_duration_seconds{path}`、`golog_query_scanned_bytes` | 查询变慢 ⇒ 检查扫描预算与分段数量 |
| `golog_ingest_rejected_total`、`rate_limit`/`quota` 429 | 应用端协议错误/超额 |
| `golog_buffer_hard_trim_unacked_dropped_total` | **>0 表示丢数据**：应急硬上限删除了尚未确认的条目 ⇒ 立即提高 `buffer.max_len_approx`、排查卡住的消费者或已移除的消费组 |
| `golog_buffer_trim_errors_total` | 裁剪失败（Redis 错误）⇒ 查 Redis；不影响正确性，但 Stream 会持续增长 |
| `golog_ingest_admission_rejected_total`、`golog_ingest_inflight_bytes` | 采集侧在途字节预算（`ingest.max_inflight_bytes`）打满 ⇒ 存在慢客户端或大包洪峰，按 `Retry-After` 重试 |
| `golog_ingest_rejected_total{reason="service_limit"}` | 应用的服务名基数超 `ingest.max_services_per_app`（HTTP 422），提示其复用已有服务名 |
| `golog_ingest_rejected_total{reason="auth_busy"}` | 未知 Key 查询触发了鉴权卸载（HTTP 429 `BACKPRESSURE`，`Retry-After: 1`）：通常是 Key 洪峰/扫描或应用仍在用错的 Key（见 §7） |
| `golog_deadletter_total{stage,reason}` | 条目死信计数：**持续增长**表示有客户端在发不可解码数据（`malformed_ndjson`）、或用错了 `kind`（见 §5.1 处置） |
| `golog_cold_segment_error_total{reason}` | 冷路径跳过不可读分段的计数（`corrupt`/`not_found`/`read`/...）：零星且偶发可接受，持续增长意味着 S3 对象损坏或被提前删除（见 §5.1） |
| `golog_hot_scan_truncated_total{table}` | 热表关键字扫描达到行预算（`query.max_keyword_scan_rows`）的日表；高比例说明该日表关键词查询退化，需要收窄窗口/加 `service` 或调整预算 |
| `up`、`process_*`、`go_*` | 进程本身 |

### 5.1 告警 Runbook

以下七项通常以告警规则形式挂在 `/metrics` 上（`http.metrics_token` 已配置时告警采集需带 token）。

**R1 应急硬上限删了未确认条目（`golog_buffer_hard_trim_unacked_dropped_total` > 0）**

丢已确认之外的数据——按数据丢失事件处理。

1. 看日志：`buffer hard cap (buffer.max_len_approx) dropped entries that a consumer group had not acknowledged` 会给出 `dropped`/`unacked`/`cap`。
2. 定位被钉住的组：`golog_buffer_pending{group}` 长期不降、`golog_buffer_lag{group,partition}` 持续增长 → 该组消费者卡住（S3/MySQL 故障、缺表、`chunker.max_pending_*` 背压中）。
3. 处置：修复卡住的消费者后，临时提高 `buffer.max_len_approx`（必须 > `ingest.max_partition_len`，默认已是 2 倍），必要时把 `ingest.max_partition_len` 一起提高并确保 Redis 内存足够；若某组已永久移除，记得从 `buffer.groups` 中删除，否则它会永远钉住裁剪位点。
4. 数据修复：从 S3 分段回填（`backfill-hot`）或在 Live Tail/上游业务日志中比对缺失窗口。

**R2 死信增长（`golog_deadletter_total{stage,reason}` 增长率）**

1. 按前缀列出死信对象：`dlq/<stage>/<kind>/dt=<日期>/p<n>/`（S3 控制台或 `aws s3 ls --recursive <bucket>/dlq/`）。对象元数据里有 `golog-entry-id`、`golog-service`、`golog-dlq-reason`，能直接定位到服务与批次。
2. `reason=malformed_ndjson` 且集中在某服务：该服务的 SDK/自定义传输写坏了 NDJSON（常见：压缩声明与实际不符、手动拼 payload、双重 gzip）。让业务侧修 SDK 版本；把对象交给他们。
3. `reason=undecodable_lines`（chunker）：可能是协议版本/字段超限导致的部分行不可解；用 `jq` 抽样验证对象内容再决定是否回填。
4. `reason=unknown_kind`：上游写入了未知 `kind` 的缓冲条目（版本不匹配），先回滚该上游再清理。
5. 死信对象**不会**自动过期：确认恢复/丢弃后手工删除，否则会持续占用 S3。死信写入失败时条目**不会**马上丢掉也不会干等到重启（R3-006）：每个分区/worker 在进程内保留待重试条目并逐 tick 重试，队列同时受 **32 条**与 **8 MiB payload** 双重限制，**写到死信区后才 ACK**；超出任一上限或进程退出/丢租约的条目回到 pending（位点不推进）。Chunker 在优雅退出关闭 consumer 前还会再重试一次队列（R3-019）。因为重试在每个分区 tick 中执行且不在读取路径上阻塞（失败即停，不拖住新条目），长时间不可写（S3 故障/权限）表现为**消费滞后**（`golog_buffer_pending{group}` 上涨）而不是丢数据。

**R3 分段被跳过（`golog_cold_segment_error_total{reason}`，响应带 `segments_skipped`）**

1. `reason=not_found`：分段对象在清单仍为 COMMITTED 时被删除——检查是否有人绕过应用清空 bucket/生命周期规则早于 `cold_days + 7`，或 Janitor 的宽限期（`retention.janitor_grace_period`）被调小。
2. `reason=corrupt` / `not_glseg` / `unsupported_version`：对象内容损坏或格式版本不兼容——用 `/api/v1/ops/chunks` 找到 segment_id，`Range GET` 末尾 256 KiB 校验 trailer；损坏对象可标记过期（Janitor 会删除）并依赖 Compactor/回填重建。
3. `reason=read`：S3 5xx/超时——先看 S3 侧指标；持续出现时降低 `query.concurrency` 或增大 `s3.timeout`。
4. 单次查询只在**全部**候选分段失败时返回错误；否则结果不完整但可用，UI 显示 `segments_skipped` 提示。按 ID 点查另外受 `query.max_lookup_footer_reads` 限制（超出会返回预算错误，不会读完整个小时）。

**R4 合并积压（`golog_compaction_backlog` 持续 > 0 或增长）**

1. 确认 Compactor 在跑且持有租约：日志里应有 `compaction run finished`（debug）；`golog_compaction_backlog` 由它每轮写入。
2. 租约被别的进程占着（残留 `golog:lease:{compactor}`）→ 检查是否有僵死进程；Redis 不可用也会导致拿不到租约。
3. 单轮处理不完：积压量大时调大 `compactor.batch_limit`（每轮列举的分组数）或调小 `compactor.interval`；注意 Compactor 是单例，扩容无效。
4. 合并总是失败：看 `golog_compaction_failed_total{stage}`（`read`/`put`/`verify`/`manifest`）；`manifest` 阶段持续失败且报 `sources are no longer committed` 是 Retention 与 Compactor 抢同一个小时（`ErrSourcesChanged`，属正常竞争，不算故障，但会推迟合并）。
5. 分段数量指标参考（见 storage.md §6）：长期远高于预算说明 `min_segments`/`settle_after` 与分组设计不匹配。

**R5 节点租约丢失（日志 `snowflake node id lease lost`，采集 503 `BACKEND_UNAVAILABLE`）**

1. 含义：Redis 不可用或续期失败超过 TTL（30s）。进程会**先撤销**雪花分配器（此后在途请求答 503 可重试，不再生成可能与新 owner 冲突的 ID），再取消后台循环并退出（退出码非 0）。
2. 处置：恢复 Redis（AOF/哨兵/内存），确认 `golog:node:{*}` 租约键没有残留（TTL 到期会自动释放）；进程重启后会重新认领节点位。
3. SDK 会按 `Retry-After` 退避重试，不会丢数据（最多丢未重试成功的批）；同时检查 `golog_buffer_*` 是否因为暂停而堆积。
4. 若多个进程配了同一个 `node.id`，第二个进程会顺延到下一个空闲节点位（owner 含每进程随机 instance 令牌，不会共享租约）；日志会给 `node_id`/`owner`，对照部署清单排查。

**R6 热日表缺失被跳过（日志 `indexer skipped rows of a missing hot day table`，`golog_hot_indexer_skipped_rows_total` 增长，`golog_hot_missing_tables` > 0）**

1. 含义：某个热日表缺失超过 `indexer.missing_table_skip_after`（默认 30m）。Indexer 为了不拖死缓冲裁剪与采集背压，**跳过**了该表的行并确认缓冲条目；数据没有丢——Chunker 独立把全量写进了 S3，只是这段 WARN+ 记录暂时不在热表（冷路径查询不受影响，热表快路径查不到它们）。
2. 处置：让 DBA 补建缺失日表（`golog-ddl plan … --days <lookahead+1>`），然后回放：`golog-server backfill-hot --config … --gaps`（回放 Indexer 记录的所有区间后清除标记；加 `--dry-run` 只统计）。需要手动指定区间时用 `--from 2025-03-01T00:00:00Z --to 2025-03-02T00:00:00Z`（接收时间，RFC3339 或毫秒）。回放用 INSERT IGNORE，可重复执行。
3. 回放只会写已存在的日表；超出 `retention.hot_days` 的区间会被自动裁掉。分段超过 10 万个时会报错，按更小区间分片执行。
4. 不想要自动跳过（宁可停住也不跳）：`indexer.missing_table_skip: false`，代价是缺表期间该分区位点不推进，Redis 持续堆积直至触发背压。

**R7 indexer 拒绝启动：`buffer.ErrStreamModeSwitch`（日志 `refusing to start the indexer role`）**

1. 含义：`buffer.hot_split` 与数据现状不一致。开启时若 `buf:{p}` 上的 `indexer` 组仍有 pending/lag，或关闭时
   `hot:{p}` 上的 `indexer` 组仍有 pending/lag，说明**当前模式不读的那条流**里还有没被索引的数据。此时启动
   indexer 会让这些条目永远不会进热表，并把它们所在流的裁剪位点永久钉住，所以进程按设计拒绝启动（ERROR 日志带
   `pending`/`lag`/`stream`，错误信息里含处置步骤）。
2. 处置（排空后再切）：
   1. 先把 indexer 角色**停掉**（其余角色不受影响）；
   2. 用**旧模式**的配置启动 indexer（`hot_split` 保持切换前的值），让它把那条流读到 `pending=0` 且
      `lag=0`（看 `golog_buffer_pending{group="indexer",stream="buf|hot"}` 与 `golog_buffer_lag{...}`）；
   3. 停掉它，改配置为目标模式，**collector 与 indexer 一起**重启（同一窗口内不要混跑两种模式：混跑期间新写入的
      热记录会落到 indexer 不读的那条流，只能靠 `backfill-hot` 事后回放）；
   4. 启动成功后，旧模式那条流上的遗留 `indexer` 组会被**退订**（`XGROUP DESTROY`），所以新模式写入的条目不会
      再把它的 lag 顶起来；日志会有 `retired the drained indexer group …`。
3. 打开（`false → true`）与关闭（`true → false`）的步骤完全对称；关闭后 `hot:{p}` 里可能还留着已排空的历史条目
   （没人再读它，也不参与裁剪），再次开启时新的 indexer 会从 `0-0` 重放它们（`INSERT IGNORE` 幂等），随后被裁剪；
   确认不再需要时可以手工 `DEL golog:hot:{p}`（**仅在 indexer 已排空且当前为 `hot_split=false` 时**）。
4. 只要新模式已稳定运行，就不需要再动遗留组：护栏只在启动时检查。

## 6. 安全

- 写入：`Authorization: Bearer gl_<env>_<random>`（格式见 [protocol.md](protocol.md) §4.3），
  数据库只存 SHA-256 哈希；吊销/过期即时生效（本节点）或 ≤5s（其它节点缓存）；
- 鉴权前先做 Key 格式预检：形状不对直接 401，**不查库**；同一 Key 的并发热点查找被
  合并（singleflight）；未知 Key 查询每节点限速（持续 100 次/秒、突发 2 倍；查库前原子预留、命中后退回），耗尽后
  答 `429 BACKPRESSURE`（`Retry-After: 1`）而不打 MySQL——详见 [architecture.md](architecture.md) §8；
- 查询/管理：部署配置的控制台令牌（`http.console_tokens` / 令牌文件），每个令牌**至少
  12 字符**（启动校验）；Live Tail 的 `EventSource` 无法带 header，允许 `?token=`（只对
  `/api/v1/logs/stream` 生效，且日志会剔除该参数）；
- 管理变更审计：应用注册/修改、Key 签发/吊销、采样规则替换都会输出结构化 INFO 日志
  `msg="access audit: <op>"`（`op`、`app_id`，Key 相关操作还有 `key_id`/`key_prefix`/`env`/
  `expires_us`，**不含 Key 明文或哈希**）。查找方式：
  `journalctl -u golog-server | jq 'select(.msg|startswith("access audit"))'`（或对 stdout 的
  JSON 日志 grep `access audit`）；需要审计归档时把该 `msg` 前缀单独路由到审计存储；
- 浏览器侧硬化：所有响应带 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、
  `Referrer-Policy: no-referrer` 与 **Content-Security-Policy**（`default-src 'self'` 起手，
  只放开 UI 实际需要的源：内联 style、`data:` 图片、同源 REST/SSE，无内联脚本/外部 CDN）。
  如果反向代理/CDN 自己下发 CSP，中间件会**尊重已存在的 CSP 而不覆盖**（只在缺失时设置）；
  UI 引入外部字体/脚本时必须同步放宽策略，否则浏览器会拦掉；
- `http.auth_disabled: true` 仅供本机开发，生产禁止（启动会打 WARN，见 §2.2）；
- S3 密钥只通过环境变量/配置注入，不入库；`s3.insecure_skip_verify` 仅开发；
- 传输：进程内 TLS（`http.tls_cert/key`）或 LB 终结；
- 请求限额：压缩体 ≤4MB、解压后 ≤16MB（防压缩炸弹）。

## 7. 常见故障处置

| 现象 | 原因 | 处置 |
|---|---|---|
| 启动失败 `missing static tables` | DBA 未建静态表 | 按日志命令执行 `golog-ddl static` |
| 日志 `hot day tables are missing; continuing` / `/readyz` 的 `day_tables` 告警 | 未来日表未建（不致命，不阻止启动；缺表期间 Indexer 对该批退避重试，位点不推进） | `golog-ddl plan … --days <lookahead+1>` 交 DBA 执行；指标 `golog_hot_missing_tables` > 0 告警 |
| 启动失败 `sys_meta.bucket_tz is …` | `bucket_tz` 被改动 | 恢复原值；变更时区会割裂日表，属于不可逆操作 |
| 启动失败 `allocate snowflake node id` | 1024 个节点位被占用或 Redis 不可用 | 检查残留 `golog:node:{*}` 租约与 Redis 连接 |
| `/readyz` 503（mysql/redis/store） | 依赖不可用 | 按检查名排查；critical 检查有 3s 超时（`store` 是对象存储：S3 或本地目录） |
| `/readyz` 200 但 `status:"warning"`（`day_tables`） | 缺未来日表 | 让 DBA 建表；不影响采集/查询 |
| `429 X-Golog-Reason: quota` | 应用日配额用尽 | 调整 `app.quota_daily_bytes` 或次日恢复 |
| `429 X-Golog-Reason: backpressure` | buffer/Redis 内存水位高，或鉴权卸载（未知 Key 洪水） | 先看 `X-Golog-Reason`: `backpressure` 且 `golog_ingest_rejected_total{reason="auth_busy"}` 上涨时是鉴权卸载（Key 洪峰/扫描，或应用用错 Key，见下一行），否则扩容消费端或 Redis；SDK 会按 `Retry-After` 退避 |
| 大量 `401` 后转为 `429 BACKPRESSURE`（`message: authentication is shedding load, retry later`） | 有客户端在用形状合法但库里没有的 Key 大量试探（或应用配错 Key），每节点未知 Key 查询被限速（100/s 持续、突发 2 倍；查库前原子预留、命中后退回） | 先按 `golog_ingest_rejected_total{reason="auth_busy"}` 与采集日志定位来源 IP/应用，改对 Key 或封掉扫描；合法 Key 命中缓存不受影响，已吊销 Key 应走 401 而不是 429。格式不符的 Key 直接 401 且不查库，不会拖慢数据库 |
| 死信区不可写（S3 故障/权限）时消费滞后 | 死信写入失败后条目在进程内有限重试（每分区/worker 最多 32 条且 8 MiB payload），成功才 ACK；超出部分保持 pending；Chunker 优雅退出时再重试一次 | 修复 S3 访问后自动恢复（重试逐 tick 进行）；`golog_buffer_pending{group}` 持续上涨且日志出现 `quarantine retry failed`/`dead-letter retry queue is full` 时优先排查死信区权限与容量 |
| `503` 采集失败 | Redis 不可用 | Redis 恢复后 SDK 自动重试 |
| `503 BACKEND_UNAVAILABLE` 且日志 `node id lease lost` | 节点位租约丢失，进程正在退出 | 查 Redis；进程重启后重新认领节点位（SDK 重试不会丢数据） |
| `422 SERVICE_LIMIT_EXCEEDED` | 应用的服务名基数达到 `ingest.max_services_per_app` | 让应用复用已有服务名，或调高该应用的限额/清理不再使用的服务 |
| `400 INVALID_PARAM`（`batch_id`） | SDK 的批 ID 超过 64 字节或含非法字符 | 用 ULID/UUIDv7（26~36 字符） |
| 日志/指标显示 `segment commit failed: verify` | 上传后 Range 读校验失败 | 检查 S3 一致性与网络；Chunker 会自动重试（`upload_retries`） |
| INFO 日志刚写入查不到 | S3 需封存（`segment_max_age` ≤5min） | 用 Live Tail 看实时；响应带 `recent_gap` 警告 |
| Live Tail 断开 | 反向代理缓冲/超时 | 关闭代理缓冲（`X-Accel-Buffering: no`），`http.write_timeout: 0`；单个节点并发流受 `query.max_streams` 限制（503 `TOO_MANY_STREAMS`），先检查 `Retry-After` 与节点副本数；Live Tail 是抽样窗口（每批最多发布最新 2000 条、2s 发布超时），缺少个别记录不是故障（[api.md](api.md) §3.5） |
| 查询 `SCAN_BUDGET_EXCEEDED` | 冷扫描超预算 | 增加 `service`/`level_min` 或缩小时间窗；必要时调 `query.scan_budget_*` |
| indexer 启动失败 `buffer: hot-split mode switch would orphan buffered entries` | `buffer.hot_split` 与数据现状不一致（另一条流上还有没索引的条目） | 按 §5.1 R7 用旧模式排空后，collector 与 indexer 一起切换；不要为了让它起来而改 `buffer.groups` 或手工 `XACK` |
| 采集 202 延迟增加（p99 ≈ `ingest.group_commit_window`） | 已开启 R2 微批，窗口就是纯增加的等待 | 确认收益（`golog_ingest_group_commit_entries` 中位数 > 1、Redis 命令数下降）后再保留；否则把 `group_commit_window` 调小或设回 0（无需重启消费者） |

### 7.1 开发与测试开关（禁止用于生产）

- `--auto-migrate`：自动建静态表与未来日表，并暴露 `POST /api/v1/ops/flush`
  （强制 Chunker 封存所有打开的分段，端到端测试用）；
- `s3.create_bucket: true`：启动时创建 bucket；
- `s3.insecure_skip_verify: true`：跳过 TLS 校验；
- `http.auth_disabled: true`：关闭控制台鉴权。

### 7.2 查看存储用量

控制台“存储”页（`GET /api/v1/storage/usage`，见 [api.md](api.md) §6.5）显示关系库、对象存储（S3 / 本地目录）与 Redis 内存各用了多少，以及按应用、服务的分布，用于判断保留期（`hot_days` / `cold_days`）和配额是否合适。

- 对象存储数字来自分段清单，是 goLogs 写入对象的精确总量；如果怀疑 bucket 里有清单之外的对象（手工上传、残留的 `dead-letter/`），请用 S3 自身的容量指标核对。
- 关系库数字是引擎统计信息：刚建表或大批量写入后可能滞后，MySQL 8 默认缓存 24 小时；需要立即刷新时由 DBA 执行 `ANALYZE TABLE`。
- Redis 部分只执行 `INFO`、`XLEN` 和对已知缓冲流的 `MEMORY USAGE`，不会 `KEYS`/`SCAN`，对大实例也安全；缓冲流大小是抽样估算。`buf:{N}` 持续增长说明消费（chunker/indexer）跟不上，可对照 §5.1 的告警；“其他 key 与开销”变大且实例是共用的，多半是别的业务。
- 应用级的数据库用量是估算（按行数占比分摊热表大小）；统计热表行数要对每张日表做一次 `GROUP BY service`，所以报告缓存 60 秒，不要用高频轮询代替监控。

## 8. 容量与扩缩容速查

- Collector：无状态，按 QPS/带宽水平扩容；单节点令牌桶限流，配额跨节点精确（Redis）；
  单进程内存上限由 `ingest.max_inflight_bytes`（默认 256MiB）保护，超限答 429 背压；
  每个应用的服务名基数由 `ingest.max_services_per_app`（默认 500）限制；
- Chunker/HotIndexer：受 Redis 分区数限制（默认 16），同一分区同一时刻只有一个消费者；
  扩容到接近 16 个实例后仍不够时，需要停机调整 `buffer.partitions`（旧 Stream 需迁移）；
- Redis 缓冲容量：`buffer.compression: zstd`（真实日志 ≈3.8:1）与 `buffer.hot_split`（+约 9~11% 热流内存，
  换来 indexer 读取量按热占比下降）是两个独立手段；`segment_max_age` 直接决定驻留时长。判断是否需要
  `ingest.group_commit_window` 看 Redis 的 `instantaneous_ops_per_sec` 与采集 CPU，而不是延迟；窗口是纯增加的
  请求延迟（≤50ms），默认关闭；
- Query：无状态，扩容即可；冷查询并发由 `query.concurrency` 控制；
- Compactor/Retention：单例，多副本部署时靠 Redis 租约自动选主，故障切换 ≤30s；
- 对象存储：分段 64MiB/5min 封存，Compactor 合并到 128~256MiB；S3 的 Bucket 生命周期
  兜底设为 `cold_days + 7` 天；本地模式（§2.3）则由进程自己按 `cold_days` 删除，
  并按 §2.3 预留 Compactor 合并所需的临时空间。
