# 架构设计

## 1. 设计输入

| 输入 | 值 |
|---|---|
| 业务语言 | Go、Java（Spring MVC / Spring Boot）、Python |
| 日志量 | 每日 100GB（压缩前原始）→ 平均 ~1.2MB/s，峰值 ~6MB/s，1~2 亿条/天 |
| 关系库 | 生产 GoldenDB（MySQL 8.0.25 兼容、READ-COMMITTED、`max_allowed_packet`=16MB）；开发/CI 自建 MySQL 8.0 |
| 对象存储 | S3 兼容 |
| Redis | 可用：持久缓冲（Streams）、去重、配额计数、租约、Live Tail（Pub/Sub）、节点 ID 分配 |
| 中间件限制 | **仅 MySQL/GoldenDB、Redis、S3 三种**，不引入 Kafka 等 |
| 建表 | DBA 预建，应用账号仅 DML |
| 查询 | 必带时间范围 |

## 2. 总体架构

```mermaid
flowchart LR
  subgraph Biz[业务系统]
    GO[Go SDK]
    JV[Java SDK / OTel Agent]
    PY[Python SDK]
  end
  subgraph Server[golog-server（单二进制，按 role 启停）]
    COL[Collector<br/>鉴权/校验/采样/配额]
    BUF[(DurableBuffer<br/>Redis Streams)]
    CHK[Chunker]
    IDX[HotIndexer]
    CMP[Compactor]
    RET[Retention]
    QRY[Query API + Web UI]
  end
  DB[(GoldenDB / MySQL<br/>元数据·清单·热表)]
  S3[(S3<br/>.glseg 分段)]

  GO & JV & PY -- "HTTP JSON(gzip) / OTLP" --> COL
  COL --> BUF
  COL -. "Redis Pub/Sub<br/>Live Tail" .-> QRY
  BUF --> CHK --> S3
  CHK -- "提交清单" --> DB
  BUF --> IDX --> DB
  CMP --> S3
  CMP --> DB
  RET --> DB
  RET --> S3
  QRY --> DB
  QRY --> S3
```

### 2.1 数据面与控制面

- **数据面**（日志/ span 的流动）：Collector → DurableBuffer → Chunker / HotIndexer。依赖持久队列，不走进程内事件。
- **控制面**（状态变化通知）：进程内事件总线，如 `ChunkCommitted`、`QuotaExceeded`。接口抽象，后续可替换。

### 2.2 部署角色

`golog-server --roles=collector,chunker,indexer,query,compactor,retention`

- 开发：all-in-one 单进程。
- 生产：Collector ≥2 副本（无状态、前置 LB）；Chunker/HotIndexer 按 DurableBuffer 分区抢占 Redis 租约后消费（一个分区同一时刻只有一个消费者）；Query 可独立扩展；Compactor/Retention 为单例任务，通过 Redis 租约（`SET NX PX` + 续期）选主。
- 雪花 ID 的节点位（10 位）由进程启动时通过 Redis 租约认领（`golog:node:{0..1023}`）并持续续期，续期失败则进程**先撤销 ID 分配器（`Snowflake.Revoke`）再退出**：撤销后 `NextID` 返回 `kernel.ErrNodeLeaseLost`，Collector 对在途请求答 `503 BACKEND_UNAVAILABLE`（可重试），不再生成可能与新 owner 冲突的 ID。节点位租约的 owner 是 `<node.id>|<每个进程随机 instance>`，因此两个配置了相同 `node.id` 的进程不会共享同一个节点位（后者顺延到下一个空闲节点位）。

## 3. 写入路径

```mermaid
sequenceDiagram
  participant S as SDK
  participant C as Collector
  participant B as DurableBuffer
  participant K as Chunker
  participant O as S3
  participant D as 关系库
  participant H as HotIndexer
  S->>C: POST /api/v1/ingest/logs (gzip, batch_id)
  C->>C: 鉴权 → 解压限额 → 校验 → 规范化(时间/级别/截断)
  C->>C: 采样规则 → 配额/限流 → 分配雪花ID
  C->>B: 追加(持久化后返回)
  C-->>S: 202 {accepted, rejected[]}
  B-->>K: 消费(按 service 分区)
  K->>K: 内存聚合 → 排序 → 封存(≥阈值或≥5min)
  K->>O: PUT segment(随机 segment_id)
  K->>O: HEAD + Range 读页脚校验
  K->>D: INSERT chunk_manifest(COMMITTED)
  K->>B: 提交消费位点
  B-->>H: 消费(独立消费组)
  H->>D: 批量 INSERT IGNORE 到 log_hot_YYYYMMDD(仅热级别)
```

关键点：

1. **ACK 时机**：数据写入 DurableBuffer 后才返回 202；之后任何下游故障都可重放。
2. **ID 在 Collector 分配**并随数据进入缓冲，因此重放得到相同 ID，下游幂等（41 位毫秒时间 + 10 位节点 + 12 位序列）。
3. **分段级至少一次**：一个分区内多个 service/小时的分段同时在内存聚合，确认水位线 = 所有未封存分段中最早条目之前。崩溃重放会把水位线之后的条目再写入新分段（segment_id 为随机 UUID），可能产生少量重复记录。**去重按记录 `id`**：查询归并时相邻相等 `id` 丢弃，Compactor 合并时同样去重。重放窗口 ≤ `segment_max_age`（约 5 分钟数据）。
4. **消费确认（XACK）在清单提交后**；上传后、写清单前崩溃留下的孤儿对象由 GC 清理。
5. **热索引失败不丢数据**：HotIndexer 写失败退避重试，缺表时告警（见 [storage.md](storage.md) §5）；极端情况下可从 S3 分段回填。
6. **不可解码的条目进死信区**（R1-016）：Chunker/HotIndexer 无法处理的条目（NDJSON 损坏、未知 `kind`）先把原始 payload 写到 `dlq/<stage>/<kind>/dt=<yyyymmdd>/p<n>/<entry-id>-<reason>.ndjson`，写成功才 ACK。死信写入失败时**不再干等到重启**（R3-006）：Chunker 按分区、HotIndexer 按 worker 在进程内保留这些小批待重试条目，队列同时受 **32 条**与 **8 MiB payload**（每分区/worker）双重限制，超出任一上限仍留在缓冲的 pending 列表交给下个 owner；后续每个 tick 重试一次，**写到死信区后才 ACK**，因此死信区短暂不可用表现为短暂的消费滞后而不是永久 pending。Chunker 在优雅退出时还会在关闭 consumer 前再重试一次队列（R3-019）。死信区不被孤儿 GC 扫描、不参与保留期，布局见 [storage.md](storage.md) §5.1。
7. **内存与背压**：Chunker 的 builder 数量受 `chunker.max_open_builders`（每个按 `builder_overhead_bytes` 计开销）与 `max_open_raw_bytes` 双重限制，超出则提前封存最旧的 builder；S3/清单故障时待重试的 builder 数与 spool 字节分别受 `max_pending_builders` / `max_pending_spool_bytes` 限制，达到上限就**停止从缓冲读取新条目**，把故障转化为背压而不是无界内存增长（R1-003/R1-029）。

### 3.1 DurableBuffer：Redis Streams

- **分区**：`P` 个 Stream（默认 `P=16`），键 `golog:buf:{n}`；开启热流分离（R2）时每个分区另有一条 `golog:hot:{n}`。两条流共享分区 hash tag `{n}`，所以同一分区的双写在 Redis Cluster 下落在同一槽位（`MULTI/EXEC` 不会 `CROSSSLOT`）。分区键为 `hash(service)`；热点服务可配置按 `hash(service, instance)` 拆分。命令行/运维工具（`XINFO`、`XRANGE`）里必须带花括号：`golog:buf:{3}`，不是 `golog:buf:3`（项目尚未上线，键名直接改，无迁移）。
- **条目**：一个 Collector 请求中经校验/分配 ID 后的记录整批作为一个 Stream 条目（字段：`kind`、`service`、`recv_us`、`count`、`payload`=NDJSON），单条 ≤ ~4MiB，减少条目数和往返。
- **payload 压缩（可选，R1）**：`buffer.compression: zstd` 时 Collector 在 `XADD` 之前压缩 payload（仅当原始长度 ≥ `buffer.compress_min_bytes`，默认 4KiB，且仅当压缩后更小），条目增加两个可选字段：`codec`（缺省或 `raw` = 未压缩；`zstd`）与 `rawlen`（解压后的字节数）。压缩对下游完全透明：消费者在 `decodeMessage` 里解压，`Entry.Payload` 对 Chunker/Indexer/死信/Live Tail 始终是原始 NDJSON；`MaxEntryBytes=4MiB` 仍按**未压缩**大小校验，解压侧再用 `WithDecoderMaxMemory(MaxEntryBytes)` + `rawlen` 校验防解压炸弹。解压失败（未知 codec、截断帧、`rawlen` 不符）不静默丢弃：条目以“存储字节”作为 payload 交给既有的不可解码条目路径（写死信后 ACK，保留证据），并累加 `golog_buffer_decompress_errors_total`。向后兼容：没有 `codec` 字段的条目按原文读取；混写流（开关前后、不同节点写入）按流顺序正确解码。默认 `none`，建议先用真实日志验证压缩比与 CPU 再开启。
- **热流分离（可选，R2）**：`buffer.hot_split: true` 时 collector 在**同一个 `MULTI/EXEC`** 里把条目写到 `buf:{p}`，并把**热子集**写到 `hot:{p}`（日志 `level ≥ hot_min_level`、span 全部——与 HotIndexer 的过滤完全一致，两侧解析同一个 `retention.HotLevelProvider`，见 §9）；条目没有任何热记录时只写 `buf`（不产生空的热条目）。热流条目字段与全量条目相同，`c` 是热记录数；R1 的 `codec`/`rawlen` 对两条流各自生效。`indexer` 组改读 `hot:{p}`，`chunker` 组始终读 `buf:{p}`（Indexer 仍执行自己的级别过滤，所以混写/切换期的内容也正确）。实测热流占全量内存约 9%（未压缩）/11%（zstd），indexer 读取的应用层字节降到热占比。
- **切换护栏（R2）**：indexer 启动时检查「当前模式不读的那条流」上的 `indexer` 组：pending > 0 或 lag > 0 时 `buffer.NewConsumer` 返回 `buffer.ErrStreamModeSwitch`、打 ERROR（带补救文案）并**拒绝启动 indexer 角色**——否则那段数据永远不会被索引，还会把该流的裁剪位点钉住。排空（用旧模式把该组读空并 ACK）后该遗留组会被**退订**（`XGROUP DESTROY`），新模式的条目不会再把它顶出 lag；排空/切换步骤见 [operations.md](operations.md)「hot_split 开关」。
- **消费**：每个分区两个消费组 `chunker`、`indexer`（`XREADGROUP`/`XACK`；`chunker` 读 `buf`，`indexer` 读 `hot`（R2 开启时）或 `buf`）。同一分区同一组同一时刻只有一个消费者，由 Redis 租约 `golog:lease:{<group>:<n>}` 保证（花括号为 Redis Cluster hash tag）；消费者启动后先做一次**恢复**：用 `XAUTOCLAIM`（按游标分页，每条只返回一次）认领该组的全部未确认条目（租约已保证前任消失，`ClaimMinIdle` 默认 0），随后只读新条目（`XREADGROUP >`）；已读未确认的条目不会再次投递给存活的消费者（Chunker 要攒 ≤5 分钟分段后才 ACK）。
- **裁剪**：`buffer` 包内的 Trimmer 每 `buffer.trim_interval`（默认 60s）**按流**计算确认位点：该流上所有消费组的最小位点——最早未确认条目的 ID（无未确认时取 `last-delivered-id` 的下一个 ID）——然后 `XTRIM MINID ~ <位点> LIMIT <n>`（近似 + 限额，Redis 只按整 listpack 节点裁剪，代价更低；**不会**删除位点及以上的条目，所以绝不会删掉某个组还需要的数据）。`TrimHard` 仍是精确 `XTRIM MAXLEN`。默认（`hot_split=false`）`buf` 流由 `chunker`+`indexer` 两组的最小位点裁剪，与今天完全一致；开启后 `buf` 只由 `chunker` 裁剪、`hot` 只由 `indexer` 裁剪——因此 **indexer 落后不再把全量流钉在 Redis 里**（chunker 落后同样不影响热流）。某组尚未创建或尚未读过任何条目时完全不裁剪该流（宁可不删）。多个分区的裁剪并发执行（上限 4），错误取第一个返回、其余照常完成（`XTRIM` 幂等）。Trimmer 在任何持有 DurableBuffer 的进程里都会运行（幂等，无需租约）。
- **硬上限（仅应急）**：`buffer.max_len_approx`（默认 `2 × ingest.max_partition_len`，负值关闭）由 Trimmer 以 `XTRIM MAXLEN` 执行，**不在 `XADD` 时裁剪**（`XADD MAXLEN` 会无视未确认条目直接丢弃，造成静默丢数据）。R2 时热流用独立的 `buffer.hot_max_len_approx`（默认等于 `max_len_approx`，0 = 跟随，负值关闭）。正常路径下 Collector 的背压（`ingest.max_partition_len`，**永远按 `buf` 流计**）先于硬上限触发；硬上限一旦真的删除了某个组尚未确认的条目，会打 ERROR 日志并累加 `golog_buffer_hard_trim_unacked_dropped_total`。
- **条目识别**：流条目 ID 与记录 ID 无关；记录 ID 由雪花分配器给出（Collector 每批分配，带 `batch_id` 时按 `(batch_id, 序号)` 确定性生成，重试得到相同 ID），“重放不产生重复”依赖 `id` 幂等；Redis 的 `batch:*` 键只是批级快路径标记，不承担去重正确性（[storage.md](storage.md) §3.4）。
- **持久性**：运维必须开启 AOF（`appendonly yes`，`appendfsync everysec`），`maxmemory-policy noeviction`。已知风险：Redis 崩溃/主从切换可能丢失最近 ≤ 1s 的已 ACK 数据（可选 `WAIT` 副本确认，默认关）。
- **容量**：峰值 6MB/s × 消费滞后（封存 ≤5 分钟 + 处理）≈ 3~4GB（**未压缩**），建议 Redis 内存 ≥ 16GB 专用实例。启用 payload 压缩后 Redis 内存 ≈ **压缩后字节速率** × `segment_max_age`，按压缩比下降（合成日志实测 ≈3.8:1）；压缩默认关闭（`buffer.compression: none`）。开启热流分离再加约 9%（未压缩）/11%（zstd）的热流内存，换来 indexer 读取量按热占比下降。

接口 `buffer.Buffer`：`Append(partition, entry) → entryID`、`Consumer(group, partition)`、`Stats()`；`Consumer.Read/Ack`。entryID 为 Redis Stream ID（字符串 `ms-seq`）。

### 3.1.1 Redis 的其它用途

| 用途 | 键 | 说明 |
|---|---|---|
| 批去重 | `golog:batch:{app}:{batch_id}:{part}` | 每批按缓冲条目的分段号（part）建一个键，状态机 `pending:<attempt token>` → `done`：`done` 才答 202 duplicate；`pending`（同一批的并发/重试在途）答 503 让客户端重试；失败回滚用 token 比较删除，绝不误删后到尝试的标记。TTL 600s |
| 每日配额 | `golog:quota:{app}:{yyyymmdd}` | `INCRBY` 字节，跨节点精确；TTL 2 天 |
| 租约/选主 | `golog:lease:{<name>}[:i]`、`golog:node:{<n>}[:i]` | 获取/续期/释放均为单个 Lua 脚本（`{}` hash tag 保证 owner 键与 `:i` 键同槽，兼容 Redis Cluster），校验 owner **与进程实例令牌**（`:i` 键）续期/释放；同一 `node.id` 的第二个进程不会被当作 owner 复用租约（R1-014） |
| Live Tail | `golog:tail:{service}`（Pub/Sub） | Collector 仅在该 service 有订阅者时发布（Query 写 `golog:tail:watch:{service}` TTL 30s 标记，Collector 本地缓存 1s）；发布为 pipeline 批量（每 500 条一个往返）、每批最多最新 2000 条、2s 超时，见 §3.2 |
| 限流计数（查询 API） | `golog:rl:{token}:{sec}` | 可选 |

Redis 不可用时：Collector 无法写缓冲，返回 `503`，SDK 退避重试；Live Tail 降级不可用；查询不受影响。

### 3.2 Collector 内部管线

`鉴权(API Key) → 准入(在途字节预算) → 限制(体积/解压比) → 解析校验 → 规范化 → SamplingPolicy → Rate limit → Quota(Redis) → 背压检查 → 服务登记(基数上限) → 分配 ID → Append(Redis Streams，按批分段 part 去重) → Live Tail 发布(Redis Pub/Sub，有订阅者时) → 202`

- **准入（R1-010）**：读 body 之前按 `ingest.max_inflight_bytes`（默认 256MiB，按压缩体 ~5 倍估算解压/解析开销）预留额度，超限答 `429`（`backpressure` + `Retry-After`）；因此单个 Collector 不会被并发大包打爆。
- **批去重**：按 (app, batch_id, part) 的状态机（见 §3.1.1）。一个批可能拆成多个 Stream 条目（part），重试只补写缺失的 part，**不会重复写已落库的记录**；同一批的并发投递在 `pending` 时答 503（可重试），只有 `done` 才答 202 duplicate。未携带 `batch_id` 的 OTLP 请求由 ACL 用 body 哈希派生批 ID（`h<hash>-<批次序号>`）。
- **Live Tail 发布（R3-005）**：只对**有订阅者**的服务发布（§3.1.1），且在请求路径上，因此必须便宜且有界：每次请求把本次真正追加的记录批量发布，一批最多 **最新的 2000 条**（超出只发新记录——Live Tail 是抽样窗口，不是投递保证），整批发布带 **2s 超时**，失败只记 debug 日志、绝不影响采集结果；有 `PublishMany` 时每 **500 条一个 pipeline 往返**（`redisx.Tail.PublishMany`），而不是每条一次 `PUBLISH`。
- **服务基数（R1-004）**：每个应用最多 `ingest.max_services_per_app`（默认 500）个服务名，超出后新名字的批次答 `422 SERVICE_LIMIT_EXCEEDED`；`usage_hourly` 的内存行数也有上限（超出丢弃并计数）。

- **背压**：缓冲写入慢或队列水位高 → 返回 `429`（`X-Golog-Reason: backpressure`），SDK 退避。
- **配额**：速率限制用 Collector 本地令牌桶；每日字节配额用 Redis `INCRBY` 计数（跨节点精确，超额后 429 `X-Golog-Reason: quota`）。用量统计（`usage_hourly`）由各节点每 10s 把本地累计值覆盖写入自己的行，仅用于展示。

## 4. 查询路径

```mermaid
flowchart TD
  Q[请求 from/to + 条件] --> V[TimeRange 校验<br/>QueryWindowPolicy]
  V --> R{路径选择}
  R -- "level_min ≥ WARN（热级别）" --> HOT[热表：按日表并发<br/>游标分页]
  R -- "其余（含 INFO/DEBUG）" --> PLAN[SearchPlanner]
  PLAN --> M[清单裁剪<br/>service/时间/状态]
  M --> E[扫描预算估算]
  E -- 超预算 --> REJ[400 SCAN_BUDGET_EXCEEDED]
  E -- 通过 --> F[页脚 Range GET<br/>trace/token Bloom 裁剪]
  F --> B[块 Range GET + zstd 解码<br/>精确过滤]
  HOT --> MRG[合并/截断到 limit]
  B --> MRG
  MRG --> OUT[响应 + stats]
```

- **近实时缺口**：S3 分段需封存（≤5 分钟）后才可见。窗口触及“最近 5 分钟”的冷路径查询，该段只能由热表补充 WARN 及以上日志（按 `id` 与冷结果去重），响应带 `warnings: ["recent_gap"]` 提示 INFO/DEBUG 在该段不完整，UI 引导使用 Live Tail。
- **不可读分段**：冷路径上单个分段损坏/被提前删除不会让查询失败，而是跳过并计数（`golog_cold_segment_error_total{reason}`），响应带 `segments_skipped` 与 `stats.skipped_segments`；只有候选分段全部失败或请求被取消才是错误（R1-009）。
- **合并分组**：Compactor 的合并单位是 (kind, service, 接收小时) 而不是分区：同一小时间因多次翻滚封出的多个分段需要合并成一个（或按 `max_merged_raw_bytes` 切成几个时间连续的分段）。它通过清单的 `ListCompactableGroups` 按**最旧桶优先**列举合格分组（每组至少 `min_segments` 个 COMMITTED 成员，一次最多 `batch_limit` 组），因此不会被 alphabetic 行序头部的单体段饿死（R1-002）；提交时校验源分段仍为 COMMITTED，否则回滚并报 `ErrSourcesChanged`（R1-026）。详见 [storage.md](storage.md) §3.2.1。
- 排序：默认事件时间倒序；冷路径按分段时间重叠分组，**新→旧**逐组 k 路归并，凑够 `limit` 即提前终止。
- 热路径：窗口映射到日表（`TableRouter`，见 [storage.md](storage.md) §4.3），并发查询后归并。
- 链路详情：`TraceAssembler` 合并热表 span 与 S3 span 分段，建树并标注缺失父节点，同时给出跨服务视图（每服务
  span 数/ERROR 数/忙时、跨服务调用边、无子 span 的远程调用）；日志用同一时间窗按 `trace_id` 另查。链路列表的
  `involved_service` 过滤器回答“这条链路经过哪些服务”，由热表日表上的半连接实现（[storage.md](storage.md) §3.3）。
- 详见 [api.md](api.md)。

## 5. 限界上下文与上下文映射

```mermaid
flowchart LR
  EXT[SDK / OTLP] -- "发布语言 v1" --> ING[Ingestion]
  ACC[Access] -- "AppAuthenticator" --> ING
  ING -- "DurableBuffer" --> LOG[Logging]
  ING -- "DurableBuffer" --> TRC[Tracing]
  ING -- "ServiceObserved" --> CAT[Catalog]
  RET[Retention] -- "ChunkExpired / 过期脚本" --> LOG
  RET --> TRC
  QRY[Query 读侧] -- "只读接口" --> LOG
  QRY --> TRC
  QRY --> CAT
  KER[(kernel 共享内核)] -.- LOG
  KER -.- TRC
  KER -.- ING
```

| 上下文 | 类型 | 职责 |
|---|---|---|
| Access | 支撑 | `Application`、API Key、配额、`SamplingPolicy` |
| Ingestion | 核心 | 校验/规范化/采样/配额/ID/缓冲；OTLP 防腐层 |
| Logging | 核心 | `LogChunk` 聚合、Chunker、Compactor、SearchPlanner、热日志索引与检索 |
| Tracing | 核心 | Span 持久化（热/冷）、`TraceAssembler` |
| Catalog | 支撑 | Service/Instance 发现、用量统计 |
| Retention | 支撑 | `RetentionPolicy`、过期清单标记、S3 删除、DBA 脚本生成 |
| Query | 读侧 | 跨上下文组合，只依赖各上下文的只读接口与 DTO |

关系说明：
- Ingestion 与 Access：Ingestion 只依赖 `AppAuthenticator`、`QuotaPolicyProvider` 接口。
- OTLP 适配器位于 Ingestion 的 `interfaces/otlp`，负责 OTLP 模型 → 内部模型的翻译（防腐层）。
- 共享内核 `pkg/kernel` 仅含值对象与时间/ID 工具，**不得**包含业务规则或仓储。
- Logging 与 Tracing 互不 import；Query 通过接口组合二者。

## 6. 分层与依赖规则

```
interfaces  (HTTP / OTLP / SSE / CLI)
    ↓
application (用例、命令/查询处理、事务边界、事件发布)
    ↓
domain      (实体/值对象/聚合/领域服务/仓储与端口接口/事件)   ← 仅依赖标准库 + kernel
    ↑ 实现
infrastructure (sqldb 仓储、s3、kafka/wal、事件总线、时钟)
```

- domain 层不得 import infrastructure/application/interfaces，也不得 import 数据库、S3 客户端等第三方包。
- 组合根仅在 `cmd/golog-server`，负责依赖注入与角色装配。
- CI 增加依赖方向检查（脚本或 `go-arch-lint`）。

## 7. 可观测性（自监控）

`/metrics`（Prometheus）、`/healthz`（存活）、`/readyz`（依赖就绪，含缓冲、关系库、对象存储 `store`（S3 或本地）、缺表巡检）。

核心指标：`golog_ingest_bytes_total{app}`、`golog_ingest_records_total{kind}`、`golog_ingest_dropped_total{reason}`、`golog_ingest_rejected_total{reason}`、`golog_ingest_inflight_bytes`、`golog_ingest_admission_rejected_total`、`golog_buffer_len{partition}`、`golog_buffer_pending{group}`、`golog_buffer_lag{group,partition}`、`golog_buffer_used_memory_bytes`、`golog_buffer_trim_total`、`golog_buffer_trim_errors_total`、`golog_buffer_hard_trim_dropped_total`、`golog_buffer_hard_trim_unacked_dropped_total`、`golog_chunk_commit_seconds`、`golog_chunk_open_bytes`、`golog_hot_missing_tables`、`golog_catalog_usage_rows_dropped_total`、`golog_query_scanned_bytes`、`golog_query_duration_seconds{path}`、`golog_compaction_backlog`、`golog_cold_segment_error_total{reason}`、`golog_hot_scan_truncated_total{table}`、`golog_deadletter_total{stage,reason}`、`golog_footer_cache_{hits,misses}_total{tier}`、`golog_footer_cache_{bytes,entries}{tier}`、`golog_footer_index_lazy_loads_total`、`golog_footer_prewarm_{loaded,errors}`、`golog_footer_prewarm_lag_seconds`、`golog_footer_disk_{hits,misses,errors}_total`、`golog_compaction_merged_total{kind,level}`（C2 起带 `level` 标签：1=开放小时早期合并，2=最终合并）、`golog_compaction_early_merged_total{kind}`、`golog_compaction_stream_fallback_total{kind}`（乱序源回退到 builder 路径）。

`/metrics` 与详细 `/readyz` 在配置了 `http.metrics_token` 后需要 `Authorization: Bearer <token>`；`/healthz` 始终开放。

Collector 自身日志用独立的 stdout 结构化日志，不写回本系统，避免回路。

## 8. 安全

- 写入：`Authorization: Bearer gl_<env>_<random>`（格式见 [protocol.md](protocol.md) §4.3：`env` 1~8 位 `[a-z0-9]`、随机段 32 位 base62）；库中仅存 SHA-256 哈希与 12 字符前缀；支持吊销、过期、每应用多 Key 轮换。
- 鉴权前的廉价拒绝（R3-002）：Collector 先做**格式预检**（`ValidAPIKeyFormat`），形状不对的 Key 直接 401，**不哈希、不查库、不占缓存**；形状合法的 Key 才进入进程内 TTL 缓存（正 30s / 负 5s，上限 1 万条）→ MySQL。
- 同一 Key 的并发热点查找由 **singleflight** 合并（一个请求查库，其余等同结果），避免缓存过期瞬间的惊群把 MySQL 打满。
- 未知 Key（形状合法但库里没有）的查询按**每节点令牌桶**限速：`DefaultAuthMaxUnknownPerSec` = 100 次/秒持续、突发 2 倍。查库前**原子预留**一个令牌，命中合法 Key 时**退回**（合法 Key 不消耗未知 Key 预算），查不到才扣除——因此并发未知 Key 也无法突破突发上限，合法 Key 也不会在事后被“补扣”。耗尽后该节点对新出现的未知 Key 直接答 `429 BACKPRESSURE`（`Retry-After: 1`，`X-Golog-Reason: backpressure`），不查库。已缓存的 Key 命中缓存、不经过令牌桶；未命中缓存的合法 Key 在洪峰中也可能短暂被卸载（预留时桶为空），SDK 退避重试即可。
- 缓存淘汰不误伤合法 Key：缓存满时**失败（负）条目只会淘汰其它负条目**，不会把仍有效的 Key 挤掉（否则一次未知 Key 洪峰就能把合法 Key 挤出缓存，形成数据库放大器）。
- 查询/管理（UI 与 API）：首版使用部署配置的控制台令牌（`Authorization: Bearer`），启动校验要求**至少 12 个字符**（`MinConsoleTokenLen`：控制台令牌等同完全管理权限）；后续接入 SSO/RBAC。
- 管理变更审计（R3-011）：应用的注册/修改、Key 的签发/吊销、采样规则的替换都会输出结构化 INFO 日志 `msg="access audit: <op>"`，带 `op`、`app_id`，Key 相关操作还带 `key_id`/`key_prefix`/`env`/`expires_us`；**绝不记录 Key 明文或哈希**（明文只在签发响应里出现一次）。
- 传输：生产通过 TLS 终结（LB 或进程内）；S3 访问密钥来自环境变量/配置，不入库。
- 浏览器侧硬化：API 与 Web UI 由同一进程提供，所有响应带 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`，并带 **Content-Security-Policy**（`default-src 'self'` 起手，只放开 UI 实际需要的源），避免内联脚本/第三方源被注入执行（`httpx.SecurityHeaders`）。
- 脱敏：SDK 侧规则（正则/字段名）+ Collector 侧兜底规则（可选）。
- 请求限额：压缩体 ≤4MB，解压后 ≤16MB，防压缩炸弹。

## 9. 关键配置项（初值，压测调优）

| 配置 | 默认 | 说明 |
|---|---|---|
| `bucket_tz` | `Asia/Shanghai` | 日表/小时分段时区，不可更改 |
| `hot_min_level` | `WARN` | 入热表的最低日志级别 |
| `hot_days` | 15 | 热表保留天数 |
| `cold_days` | 180 | S3 保留天数 |
| `buffer_partitions` | 16 | Redis Streams 分区数 |
| `buffer.compression` | `none` | Redis 缓冲 payload 编解码：`none`（原始 NDJSON）或 `zstd`。消费者始终能解码两种，可先滚动消费者再开写端；默认关闭，用真实日志验证压缩比/CPU 后开启 |
| `buffer.compress_min_bytes` | 4096 | 小于该字节数的 payload 不压缩（CPU 不划算） |
| `buffer.zstd_level` | 1 | zstd 级别 1..9，映射到 klauspost 的速度档（1=最快） |
| `buffer.hot_split` | `false` | R2 热流分离：collector 在同一个 `MULTI/EXEC` 里把热子集（`level ≥ hot_min_level` 的日志 + 全部 span）写入 `hot:{p}`，indexer 组改读该流；`buf`/`hot` 各自按自己的消费组裁剪。默认关闭；切换前必须排空旧流上的 indexer 组（[operations.md](operations.md) §5.1 R7），否则 indexer 以 `ErrStreamModeSwitch` 拒绝启动 |
| `buffer.hot_max_len_approx` | 0（= `max_len_approx`） | 热流的应急硬上限（条数，`XTRIM MAXLEN`，负值关闭）；热流只有全量的几个百分点，可设得更小 |
| `ingest.group_commit_window` | 0（关闭） | R2 微批：该窗口（≤50ms）内同分区/同 kind/同 service 的并发 append 合并成一个 ≤`group_commit_max_bytes` 的条目，降低 XADD/XREADGROUP/XACK 次数；每个请求仍等自己那份合并条目的写成功才 202（窗口是纯增加的延迟）。仅在 Redis 命令数/CPU 成为瓶颈时开启 |
| `ingest.group_commit_max_bytes` | = `entry_target_bytes` | 微批合并的目标字节数（含热子集，≤4MiB） |
| `segment_target_raw_bytes` | 64MiB | 分段封存大小阈值 |
| `segment_max_age` | 5min | 分段封存时间阈值 |
| `max_open_builders` / `builder_overhead_bytes` | 4000 / 64KiB | 每分区 builder 数上限与其固定内存开销（R1-029） |
| `max_pending_builders` / `max_pending_spool_bytes` | 256 / 4GiB | S3/清单故障时的背压阀（R1-003） |
| `dead_letter_prefix` | `dlq/` | 死信区对象前缀（[storage.md](storage.md) §5.1） |
| `block_raw_bytes` | 1MiB | 块大小 |
| `ts_future_skew` / `ts_past_skew` | 5min / 24h | 事件时间修正阈值 |
| `query_timeout` | 30s | 单次查询超时 |
| `scan_budget_bytes` | 5GiB | 单次查询压缩字节上限 |
| `scan_budget_segments` | 5000 | 单次查询分段数上限 |
| `query.concurrency` | 32 | 单个查询冷路径的在途读上限（每查询份额）；块读取流水线的最大窗口 |
| `query.initial_window` | 2 | 冷查询块读取流水线的慢启动窗口（在途 GET 单元数），每完成一次 GET +1 直到 `query.concurrency`，替代旧的单块 probe |
| `query.decode_concurrency` | 0（= GOMAXPROCS） | 单查询块解码的并发上限；解码在独立池中执行、不占 I/O/闸槽位 |
| `query.coalesce_gap_bytes` | 64KiB | 同分段相邻块仍合并为一次 Range GET 的最大空隙；调大换取更少 RTT（需在真实 S3 上基准后再调） |
| `query.hedge_after` | 0（关闭） | 块 GET 超过该延迟仍未返回时发一次对冲 GET（先成功者胜），对冲同样占每查询与全局槽位，每查询上限 5% 的 GET 单元 |
| `query.global_concurrency` / `query.global_reserved` | 128（=4×`query.concurrency`）/ 16 | 进程级冷读闸的总槽位与其中只给点查/trace 详情（高优先级）的保留槽位；`global_concurrency: 0` 关闭闸 |
| `query.queue_timeout` | 5s | 等待全局冷读槽位的上限，超过即返回 `429 QUERY_BUSY`（带 `Retry-After`），而不是无限排队 |
| `s3.max_idle_conns_per_host` | `max(64, query.global_concurrency)` | S3 每主机空闲连接数（连接池必须覆盖进程级冷读并发，否则每次 Range GET 都要重连/TLS 握手） |
| `query.footer_cache_bytes` | 256MiB | 页脚**摘要层**（`meta`、块表含 `level_mask`/`instances`、段级 trace bloom）的估算堆上限；同样内存可缓存的分段数约为整 footer 缓存的 5~50 倍 |
| `query.footer_index_cache_bytes` | 128MiB | F2 + glseg v2：页脚**索引层**（块级哈希倒排 `TokenIndex` + 各块 trace bloom）的独立预算；按需用一次 Range GET 懒加载 |
| `query.block_cache_bytes` | 128MiB | glseg v2：Query 进程内**纯内存 SLRU 压缩块缓存**预算（0 关闭）；缓存经 CRC 校验的压缩列块，无本地盘依赖（适配 K8s 无状态 Deployment），热点查询与翻页 0 次 S3 GET |
| `query.footer_warm_window` | 6h | F2：query 角色后台预热的窗口（0 关闭）；启动时按接收小时桶 + “已发布”水位各列一次 COMMITTED 分段 |
| `query.footer_warm_concurrency` / `query.footer_warm_interval` | 4 / 60s | F2：预热的在途加载上限与增量周期（`created/updated_us` 水位之后的新分段，含合并产物）；PriorityNormal，闸忙时退避 |
| `query.footer_disk_cache_dir` / `query.footer_disk_cache_bytes` | `""`（关闭）/ 2GiB | F2：可选本地盘 L2；每段一个文件，内容为已校验的 footer+trailer 原始字节，按 mtime LRU 淘汰，命中仍校验 CRC 与 footer 长度，盘层故障永不影响查询 |
| `max_keyword_scan_rows` | 20000 | 热表关键字扫描的行预算（R1-017） |
| `max_lookup_footer_reads` | 32 | 冷路径按 ID 点查读页脚上限 |
| `max_spans_per_trace` / `max_by_trace_spans` | 50000 | 单条链路的 span 上限（冷 / 热） |
| `compactor.workers` | 2 | 合并池并行处理的合并数（不同分组或同一分组的不同 split）；受 `max_inflight_raw_bytes` 预算约束 |
| `compactor.read_ahead` | 3 | C1：合并时提前打开的源分段数（整读或读页脚），与解码重叠 |
| `compactor.read_concurrency` | 4 | C1：单个源内并行拉取+解码的块批数（保序投递给 builder） |
| `compactor.whole_read_max_bytes` | 16MiB | C1：存储体积不超过该值的源用**一次整对象 GET**读取，构建内存内 `BytesReader` 解页脚与块（页脚/CRC/R1-028 头校验不变）；更大的源仍分块读 |
| `compactor.max_inflight_raw_bytes` | =`compactor.max_merged_raw_bytes`（256MiB） | 并行合并的内存预算（峰值内存估计）：一个 split 开始前预占 `Σ整读源对象字节 + 3×2×block_raw_bytes×源数 + raw/8`（原始 NDJSON 的 1/8 是去重键哈希对的上界近似），大于整个预算的 split 独占运行 |
| `s3.upload_part_size` / `s3.upload_concurrency` | 16MiB / 4 | 已知大小的大对象上传的分片大小与并行分片数（C1）；不超过一个分片的对象仍是单次 PUT，小对象行为不变 |
| `compactor.early_merge` | false | 分层（开放小时）合并开关；开启后 `RunOnce` 先跑早期合并（仍开放的小时 → level-1 分段），再跑原有最终合并（关闭的小时 → level-2 分段）。最近一小时的分段数从 ~12 降到 ~`early_min_segments`，代价是最近一小时多一次重写 |
| `compactor.early_min_segments` | 6 | C2：触发早期合并的 level-0 分段数（仍开放的小时内同一 (kind, service, 桶) 分组） |
| `compactor.early_age` | 20m | C2：分组内**最老**的 level-0 分段的最小年龄，未达到则不做早期合并（避免重写刚封存的分段） |
