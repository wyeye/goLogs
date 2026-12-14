# 存储设计

## 1. 分工

| 数据 | 位置 | 体量/保留 |
|---|---|---|
| 全部日志与 span（唯一事实来源） | S3：`.glseg` 分段（[glseg.md](glseg.md)） | ~12GB/天（zstd ≈ 8:1），默认 **180 天**（≈2.2TB） |
| WARN 及以上日志（`hot_min_level`，约 2~5%） | 关系库按日分表 `log_hot_YYYYMMDD` | 2~5GB/天，默认 **15 天**（≈75GB） |
| 采样/错误 span | 关系库按日分表 `span_hot_YYYYMMDD` | 视采样率，默认 15 天 |
| 元数据、清单、用量统计 | 关系库普通表 | 很小 |

**为什么全量日志不进关系库**：100GB/天原始数据写入 MySQL 约占 150~250GB/天（含索引），15 天 2.2~3.7TB，单日索引超出 buffer pool，写入随时间退化，`LIKE` 扫描不可用，备份/复制/DDL 都吃力。

## 2. 关系库兼容策略（GoldenDB 生产 / MySQL 8.0 开发）

测试 GoldenDB 探测结果：8.0.25 兼容、`READ-COMMITTED`、`max_allowed_packet=16MB`、`lower_case_table_names=1`、时区 +08:00、InnoDB。

### 2.1 可移植 SQL 子集

| 约束 | 原因/做法 |
|---|---|
| 不使用外键、触发器、存储过程、`FULLTEXT` | 分布式库不支持或代价高 |
| 业务 ID 由应用生成（雪花），不用 `AUTO_INCREMENT` | 分布式全局唯一、可重放幂等 |
| 时间一律 `BIGINT`（UTC µs） | 避免 `TIMESTAMP` 时区/范围问题 |
| JSON 存 `TEXT`，需检索的字段单独成列 | 不依赖 JSON 函数 |
| 表/列名全小写 | `lower_case_table_names=1` |
| 字符集 `utf8mb4`，排序规则 `utf8mb4_bin`（标识符精确匹配） | 一致且可预测 |
| 不依赖 RR/间隙锁 | 实际隔离级别为 RC |
| 热路径只用单表小事务 | 避免跨分片分布式事务 |
| 批量插入按字节切分，单语句 ≤ 2~4 MiB（≪ 16MiB） | `max_allowed_packet` |
| 幂等写：`INSERT IGNORE` 或“先 INSERT，冲突即视为成功”；upsert 通过 Dialect 封装 | 方言差异隔离 |
| 不跨表 JOIN | 分片库代价高 |

### 2.2 方言隔离

```
internal/platform/sqldb/
  dialect.go      # 接口：Quote、BatchInsert 切分、InsertIgnore、Upsert、LimitOffset、MaxStatementBytes、TableName
  mysql.go
  goldendb.go
migrations/{mysql,goldendb,postgres}/   # 实际 DDL（由 docs/ddl 定稿后落地）
```

- Repository 只依赖 `Dialect`，不写方言 SQL。
- **契约测试**：同一套仓储测试跑 MySQL（docker）与 GoldenDB 测试库（环境变量 `GOLOG_TEST_GOLDENDB_DSN` 开启）。
- GoldenDB 的分片键、分布式表类型、全局表/广播表等语法待 M0 spike 在测试库验证后补入 `docs/ddl/goldendb/`，**当前不臆测语法**。
- PostgreSQL 是可移植替代目标：`docs/ddl/postgres/` 是 mysql/ 的逐列翻译（`TINYINT`→`SMALLINT`、`CHAR(n)`→`VARCHAR(n)`、键列/索引列 `COLLATE "C"` 以等价 `utf8mb4_bin`、索引名带表名前缀），见 [ddl/postgres/README.md](ddl/postgres/README.md)。

## 3. 表结构

完整 DDL 草案见 `docs/ddl/mysql/`（MySQL 语法，GoldenDB 差异见 `docs/ddl/goldendb/README.md`，PostgreSQL 见 `docs/ddl/postgres/README.md`）。

### 3.1 元数据与控制表（普通表，建议单表/单分片）

| 表 | 作用 | 主键 |
|---|---|---|
| `sys_meta` | 系统参数（如 `bucket_tz`、schema 版本）；首次启动写入后校验不一致则拒绝启动 | `meta_key` |
| `app` | 接入应用与配额 | `id` |
| `app_key` | API Key（仅哈希、展示前缀与最近使用时间 `last_used_us`） | `id`；`key_hash` 唯一 |
| `service` | 服务 | `id`；`(app_id, name)` 唯一 |
| `service_instance` | 实例（每服务最多 1000 个；达到上限时淘汰最久未上报的实例，保证 K8s 滚动更新时新实例仍能登记） | `(service_id, instance)` |
| `sampling_rule` | 采样规则 | `id`；`(app_id, service, priority)` 唯一 |
| `retention_policy` | 保留策略 | `id`；`(app_id, service)` 唯一（`0`/空串表示全局/全部） |
| `usage_hourly` | 每小时每服务每节点用量（记录数、字节、丢弃、WARN/ERROR 数） | `(service_id, hour_us, node_id)` |
| `chunk_manifest` | S3 分段清单 | `segment_id` |

`usage_hourly` 由各 Collector 节点按**绝对累计值**覆盖写自己的行（`node_id` 区分），查询时 `SUM`；避免并发 `+=` 与对 upsert 语义的依赖。配额判断读取当日各小时之和。

### 3.2 `chunk_manifest` 索引策略

查询条件：`kind + service + state=COMMITTED` 且事件时间与 `[min_ts_us, max_ts_us]` 重叠。由于事件时间被校正到 `[recv-24h, recv+5min]`，而分段按接收小时落桶，可用桶范围粗筛：

```
bucket_start_us ∈ [from - 1h - 5min,  to + 24h]    -- 索引范围扫描
AND min_ts_us < to AND max_ts_us >= from           -- 精确重叠
```

索引：`idx_scan (kind, service, state, bucket_start_us)`、`idx_scan_all (kind, state, bucket_start_us)`（无 service 条件时用）。

列 `level`（`TINYINT NOT NULL DEFAULT 0`，C2）记录分段的**合并层级**：`0` = Chunker 直接封出的新分段，`1` = 仍开放的小时里“早期合并”的产物，`2` = 小时关闭后最终合并的产物。分组键与时间元数据（`bucket_start_us`/`min_ts_us`/`max_ts_us`）与层级无关，因此查询、保留期（Janitor）与冷读路径都**不受 level 影响**（只按 `state` 过滤）。`0` 是默认值，因此 DDL 变更前写入的行天然是 level-0。

列 `footer_len`（`INT NOT NULL DEFAULT 0`）记录分段对象 footer 的**精确字节数**（`glseg.Meta.FooterLen`，见 [glseg.md](glseg.md) §3.4）：Chunker 与 Compactor 在编码完成时已知该值，随清单一起写入；冷查询、点查、trace 冷读与合并校验把它作为 `glseg.WithFooterLen` 传入，footer 读取由“推测 256 KiB（+ 可能补读）”降为一次精确 Range GET。`0` 表示未知（DDL 变更前的行或无法确定），读取端回退到推测读取，行为与之前完全一致。项目尚未上线，故该列直接改在 `001_meta.sql` 中（开发者本地由旧 DDL 建出的库由 `sqldb.ApplyStaticDDL` 的列检查幂等补齐）。

#### 3.2.1 合并分组与分组列举（Compactor）

分段是**按 (kind, service, 接收小时)** 可合并的，不是按缓冲区分区：一个 Chunker 分区（一个服务固定落在一个分区）在同一个小时间会在多次“翻滚”时封出**多个分段**（达到 `segment_target_raw_bytes`、达到 `segment_max_age`、`max_open_builders`/`max_open_raw_bytes` 提前封存），而合并后的对象仍然只属于同一个 (kind, service, 接收小时)。因此 Compactor 的分组键是：

```
group = (kind, service, bucket_start_us)
eligible: state=COMMITTED AND bucket_start_us < now - (1h + compactor.settle_after) AND count(members) >= compactor.min_segments
```

分组通过 `domain.CompactableGroupLister.ListCompactableGroups(ctx, CompactableGroupQuery{Kind, BeforeBucketUS, MinGroupSize, LimitGroups})` 列举：先取**最旧桶优先**的合格分组（`ORDER BY bucket_start_us ASC, service ASC`，`HAVING COUNT(*) >= MinGroupSize`，受 `LimitGroups` 限制），再一次取出这些分组的全部 COMMITTED 成员（按 `created_us ASC` 封存顺序）。这样：

- 不可合并的单体段（`< min_segments` 的分组）不会像行式窗口那样永久占据结果头部、饿死后面的分组（R1-002）；
- 每次运行从最旧的未合并桶向前推进，一次运行内多轮“列举→合并→再列举”，直到不再有进展或达到轮数上限；
- 行式的 `ListCompactable（kind, before, limit）` 保留为兜底（按 `(service, bucket, created)` 排序），不保证公平。

**开放小时模式（C2 分层合并）**：`CompactableGroupQuery` 增加 `OpenHours`、`OpenAfterUS`、`NowUS`、`MinOldestAgeUS`，用于对**还没到最终合并时间**的接收小时（当前小时与上一小时，即 `bucket_start_us >= OpenAfterUS`，`OpenAfterUS` 与最终合并的 `BeforeBucketUS` 是同一个界）做早期合并：

```
eligible_open: state=COMMITTED AND kind=? AND level=0 AND bucket_start_us >= OpenAfterUS
               GROUP BY service, bucket_start_us
               HAVING COUNT(*) >= early_min_segments AND MIN(created_us) < NowUS - early_age
ORDER BY bucket_start_us ASC, service ASC LIMIT batch_limit
```

- 只统计/返回 **level-0** 成员：早期合并的产物（level-1）不会被下一次早期合并再吃一次；关闭小时后的最终合并**不按 level 过滤**，因此会把 level-1 与后续到达的 level-0 一起合并成 level-2（分组最小成员数与 `min_segments` 规则不变，单个 level-1 的分组不重合并）。
- 查询计划：`idx_scan_all(kind, state, bucket_start_us)` 上以 `bucket_start_us >= ?` 做范围扫描（开放小时只有 1~2 个桶），过滤 `level=0`/`raw_bytes`，再对 `GROUP BY service, bucket_start_us` 建临时表；`idx_scan(kind, service, state, bucket_start_us)` 虽能省掉临时表，但无法先用桶范围剪枝。开放小时的分组数是一个服务规模的量级（每组几行），临时表代价可忽略。
- 成员查询额外带 `level = 0`，分组谓词仍是可移植的 OR 列表（GoldenDB 不保证行构造器）。

合并提交是一个事务：`INSERT IGNORE` 新分段（COMMITTED）+ 将每个源分段置 COMPACTED（`superseded_by`）。事务内先校验每个源仍为 COMMITTED（或已被**同一次**合并置为 COMPACTED，即重放幂等）；若某个源已被 Retention 过期或已被另一次合并吃掉，则整个事务回滚并返回 `domain.ErrSourcesChanged`，合并结果**不会**被发布——避免已过期的数据重新出现在查询路径（R1-026）。

### 3.3 日表模板

`log_hot_YYYYMMDD`、`span_hot_YYYYMMDD`：`YYYYMMDD` 为接收时间按 `bucket_tz` 的日期。模板见 `docs/ddl/mysql/` 下的 `log_hot.sql.tmpl` 与 `span_hot.sql.tmpl`。

| 表 | 主键 | 索引 |
|---|---|---|
| `log_hot_*` | `id` | `(ts_us, id)`、`(service, ts_us, id)`、`(trace_id, ts_us)` |
| `span_hot_*` | `(trace_id, span_id)` | `(start_us)`、`(service, start_us)`、`(is_root, start_us)`、`(status, start_us)` |

索引刻意克制（写入成本）；热数据体量小，筛选多用索引范围 + 行内过滤。`level` 条件不放入索引（`≥` 范围会破坏 `ts_us` 有序）。

`span_hot_*` 新增的两条多服务读查询**不需要新索引**（`golog-ddl plan` 的日表 DDL 不变，已有日表也无须 `ALTER`）：

- `GET /traces?involved_service=...`：对窗口内**每个存在的**日表做
  `trace_id IN (SELECT trace_id FROM span_hot_x WHERE service IN (...) AND start_us >= ? AND start_us < ? UNION ALL ...)`
  半连接。每个分支走 `idx_svc_start (service, start_us)`；InnoDB 二级索引隐含主键后缀，等价于
  `(service, start_us, trace_id)`，因此分支是覆盖索引（`EXPLAIN` 的 `Using index`）。优化器通常把该集合物化
  （`MATERIALIZED`，代价 = 窗口内这些服务的 span 数，与页大小无关），再由根 span 的 `idx_root_start`/`idx_start`
  逐行探测（可能改写为 `FirstMatch` 半连接）。窗口内被保留策略删除的日表先用 `CheckTables`
  （`SELECT 1 FROM t LIMIT 0`，只读账号可用）探测并排除，否则引用不存在的表会让整条语句失败。
- 列表页的 `span_count/services/error_count` 聚合：`WHERE trace_id IN (页内 trace_id...) AND start_us ... GROUP BY trace_id, service`，
  走主键 `(trace_id, span_id)` 的范围访问（`EXPLAIN` 的 `type=range, key=PRIMARY`，300k 行日表上 1000 条 trace 约 13ms），
  行数与页内 span 数成正比；页大小 100（默认）时估算约 300 行。

注意“按接收日分表”导致同一 trace 的 span 可能落在相邻两天的表里，所以 `involved_service` 必须跨**所有**窗口内日表
做半连接（只看根 span 所在表会漏），而列表页聚合按 `trace_id` 跨表合并。

关键词查询在热表上是 **keyset 分批扫描 + 行预算**（`query.max_keyword_scan_rows`，默认 20000 行/日表）：沿 `(ts_us, id)` 索引向后翻页，行内用 tokenizer v1 精确判定，预算耗尽即停止并把该日表标为“可能还有更多”（响应 `scan_truncated` + `golog_hot_scan_truncated_total{table}`）。不使用 `LIKE` 预筛。

#### 3.3.1 列宽与采集限额必须一致（R3-004）

热表是按列宽定长的（`message`/`error_message`/`error_stack` 为 `TEXT` = 65535，`logger`/`caller`/`error_type` 为 `VARCHAR(255)`，`thread`/`service`/`instance` 为 `VARCHAR(128)`，span `name` 为 `VARCHAR(255)`、`status_message` 为 `VARCHAR(512)`），而**热表写入用 `INSERT IGNORE`**：它把“数据超长/被截断”的错误降级成警告，超长值被**静默截断**（没有任何错误、也没有任何业务信号）。因此 `ingest.limits.*` 中**落到热表列上的**字节上限在启动时被校验为**不得超过其目标列的 DDL 宽度**（`max_field_name_bytes` 不在此列：它限制 `fields` 的键名长度、不直接落到某一列宽，只有“必须 > 0”的校验）：

| 配置 | 上限 | 目标列 |
|---|---|---|
| `max_msg_bytes` / `max_stack_bytes` / `max_fields_bytes` | 65535 | `TEXT`（`message` / `error_stack` / `fields`） |
| `max_logger_bytes` / `max_caller_bytes` / `max_name_bytes` | 255 | `VARCHAR(255)` |
| `max_thread_bytes` | 128 | `thread VARCHAR(128)` |
| `max_service_name_bytes` / `max_instance_name_bytes` | 128 | `service`/`instance VARCHAR(128)` |
| `max_status_message_bytes` | 512 | `status_message VARCHAR(512)` |
| `max_resource_field_bytes` | 255 | 不直接对应列：作用于 `resource` 的 `version`/`env`/`host`/`lang`/`sdk`（见下） |

限额按**字节**、`VARCHAR` 宽度按**字符**（`utf8mb4`），所以“字节 ≤ 宽度”总是安全的（中文等 3~4 字节字符不会被截断）。超出上限的配置在启动时报错（`platform/config/validate.go`），这一约束与 DDL 不一致时必须先改 DDL（`docs/ddl/`）再改配置。

`max_resource_field_bytes` 只是单个资源字段的**预截断**上限（默认 255，限制解析阶段带入后续流程的输入长度）。写入 catalog 前 `Registry.Observe` 会把每个属性再规范化到 `service_instance` 的实际列宽（`lang` 16、`env` 32、`version`/`sdk` 64、`host` 128 字符，见 `catalog/domain/catalog.go` 的 `MaxLangLen`/`MaxEnvLen`/`MaxVersionLen`/`MaxSDKLen`/`MaxHostLen`），因此 255 不是列宽、也不用于保护 `service_instance`；它只是写入前的第一道上限，真正的列宽保护在 `Observe` 的规范化里。

### 3.4 去重：记录 `id` 与批状态机

两种机制解决两个不同的问题，不能混用：

1. **记录 `id` 是正确性机制**（数据面）。雪花 ID 在 Collector 分配并随记录落库；同一批重试时 ID 必须**完全相同**，因此带 `batch_id` 的批次按 `(batch_id, 记录在批中的序号)` **确定性生成** ID（OTLP 请求无 `batch_id` 时，ACL 用 body 哈希派生出一个，见 [architecture.md](architecture.md) §3.2）。重复写入因此是“同主键重复”：热表靠 `INSERT IGNORE` 幂等，冷路径靠归并与 Compactor 按 `id` 去重（[glseg.md](glseg.md) §7）。
2. **Redis 批状态机是快路径**（控制面）。`golog:batch:{app}:{batch_id}:{part}` 只是一次“这批是否已经写过”的标记（`pending:<token>` → `done`，TTL 600s）：`done` 直接答 202 duplicate 而不重复写缓冲；`pending` 答 503 让客户端重试；失败用 token 比较回滚。它**不**承担去重正确性：键过期/Redis 故障切换后重试仍然依靠记录 `id` 幂等，不会产生重复行。

因此：相同 `id` 只在“同一批的重试/重放”中出现；两个不同批次不会碰撞。

## 4. 日表保留与路由

### 4.1 为什么按天分表而不是分区

分区语法（`RANGE`）在 GoldenDB 上的可用性未验证，且分区表不支持 InnoDB `FULLTEXT`；按天分表在两种库上都可用，过期 `DROP TABLE` 无大事务。若 spike 验证 GoldenDB 支持日分区，可作为后续优化，Repository 对上层不变。

### 4.2 DBA 预建流程

应用账号只有 DML，无 DDL 权限。

1. `golog-ddl plan --dialect goldendb --from 2025-01-01 --days 30` 输出建表脚本（日表 + 索引）；
2. DBA 评审并按月/周批量执行；或者由定时任务用**独立 DDL 账号**执行 `golog-ddl apply --dsn … --days 7`（只 `CREATE TABLE IF NOT EXISTS`，从不 `DROP`，见 [operations.md](operations.md) §4）——应用账号仍然只有 DML；或者配置 `database.ddl_dsn`，由 `golog-server` 用该 DDL 账号在启动与每小时巡检时自行补建未来 `ddl_lookahead_days` 天的日表（同样只 `CREATE TABLE IF NOT EXISTS`，不持有 DDL 连接，失败退回告警）；
3. 应用启动与每小时巡检未来 `ddl_lookahead_days`（默认 3）天的日表是否存在：
   - 缺失 → 指标 `golog_hot_missing_tables` > 0，`/readyz` 返回告警（不致命，不影响采集）；
4. 过期：`golog-ddl expire --keep-days 7` 输出 `DROP TABLE` 脚本，交 DBA 执行；应用只更新清单状态并从 S3 删除过期分段。保留边界与 `ExpiredTables`/路由一致：`today - hot_days` 当天仍在热查询窗口内，DDL 计划的 `DROP` 从 `today - hot_days - 1` 开始（`/ops/ddl-plan` 的两个过期日同理）。

### 4.3 TableRouter（事件时间窗 → 日表）

日表按**接收时间**落桶，查询按**事件时间**过滤。事件时间被校正在 `[recv-24h, recv+5min]`，因此窗口 `[from, to)` 对应的接收日期范围为 `[from - 5min, to + 24h)`，取其覆盖的所有日表（与保留期求交），再按 `ts_us ∈ [from, to)` 过滤。典型 1h 窗口跨 1~2 张表；7d 窗口约 8 张表，并发查询后归并。

> **配置上限（N-06）**：TableRouter、chunk_manifest 的桶预筛（`internal/logging/infrastructure/mysql/manifest.go`）与冷路径的接收时间窗都以固定的 `ts_past_skew=24h` / `ts_future_skew=5min` 为最坏情况。`ingest.limits.ts_past_skew`、`ingest.limits.ts_future_skew` 可配置，但**必须** ≤ 24h / 5min；否则事件时间可能落在路由窗口之外而漏查日表/分段。配置校验（`platform/config/validate.go`）强制这两个上限，超出即启动失败。

### 4.4 缺表与写入失败

- 日表缺失时 HotIndexer 对该批退避重试并告警，位点不推进，不丢数据（缓冲保留，数据同时在 S3）；**每张缺表各自计时**：某表持续缺失超过 `indexer.missing_table_skip_after`（默认 30 分钟）后只跳过该表的行，其他日表照常写入；缺表状态按 `(kind, table)` 保存并跨批保留，后续批次立即跳过该表，同时每隔 `indexer.max_backoff` 探测一次（探测成功即恢复正常写入）。跳过时把该表的接收时间区间记入 `sys_meta`（键 `hot_gap:<kind>:<partition>:<from_us>`）、确认缓冲条目以便 Trimmer 与采集背压恢复；DBA 补建表后用 `golog-server backfill-hot --gaps` 从 S3 分段回放（INSERT IGNORE，幂等）并清除标记；回放窗口使用与路由相同的 `bucket_tz` 日界（today - hot_days 的 0 点），不使用滚动 24h 窗口；`--gaps` 只删除已回放或已确实过期的标记；
- 提供 `golog-server backfill-hot --from --to`：从 S3 分段回放生成热表数据（运维用）。

## 5. S3

- 客户端：`minio-go`（兼容 AWS S3、MinIO、Ceph 与多数内网对象存储；自定义 endpoint、可选 path-style、TLS 证书可配置）；
- Bucket：单 Bucket，按 `logs/` `spans/` 前缀；启用服务端加密按环境；
- 生命周期：应用自己按 `cold_days` 删除并更新清单；Bucket 生命周期规则作为兜底，设为 `cold_days + 7` 天，避免与应用删除冲突；
- 孤儿 GC：见 [glseg.md](glseg.md) §7（只扫描 `logs/` 与 `spans/`）；年龄阈值由 `compactor.orphan_age`（默认 2h）配置；S3 `List` 的每页请求单独应用 `s3.timeout`，大 Bucket 的分页列举不会因总耗时超过单请求超时而整体失败；**清单行为 EXPIRED 的对象也按孤儿删除**：Janitor 认领后删对象失败、回滚也失败时会留下这种行，GC 是它的自愈路径；
- 过期清理（Janitor，先认领再删除）：对每条列出候选用条件 UPDATE 认领为 EXPIRED——`WHERE segment_id=? AND created_us<=:grace_cutoff AND (state=COMMITTED OR (state=COMPACTED AND updated_us<=:grace_cutoff))`，COMPACTED 还要求 `updated_us` 与列出一致（CAS），`affected=1` 才表示本轮拥有该行。列出后发生的 Compactor 提交（源分段变为 COMPACTED、`updated_us=now`）会让认领失败，对象保留到 grace 结束（R1-026）；只有认领成功的行才删除对象，删除失败时按条件回滚认领（`SET state=<previous>, updated_us=<previous> WHERE segment_id=? AND state=EXPIRED AND updated_us=:claim_us`）以便下一轮重试，回滚失败则由孤儿 GC 兜底。`ListExpired` 的一页若全在 grace 内，Janitor 通过 `ListExpiredPage` 偏移游标越过该页继续清理，不会因整页被跳过而中止整轮；`ListCompactedBefore` 走 `chunk_manifest` 的 `idx_state_updated(state, updated_us)`；
- 死信区：见 §5.1（`dlq/` 前缀，不被 GC 扫描、不参与保留期）；
- 并发读取：Query 对分段页脚/块读取使用有界并发（`query.concurrency`，默认 32），带重试与超时；块读取走**有序滑动窗口流水线**：窗口从 `query.initial_window`（默认 2）慢启动、每完成一次 GET +1 直到 `query.concurrency`，`fetch`（占一个每查询槽位 + 一个全局闸槽位，**GET 返回即释放**）与 `decode`（独立 CPU 池 `query.decode_concurrency`，默认 GOMAXPROCS，不占 I/O 槽位）分池；同分段相邻块按 `query.coalesce_gap_bytes`（默认 64KiB）合并为**一次** Range GET，窗口按 GET 个数计；页满且剩余块被 cutoff 排除时立即取消在途 GET（浪费上界 = 一个窗口），被取消/跳过的块计入 `golog_cold_blocks_cancelled_total`。`query.hedge_after`（默认 0 = 关闭）对超过该延迟仍未返回的块 GET 发一次对冲 GET（先成功者胜、败者取消，对冲同样占用每查询与全局槽位，每查询最多 5% 的 GET 单元，`golog_cold_hedged_total{outcome}`）；
- 页脚缓存与块缓存（F2 + glseg v2）：页脚分两层抗扫描 SLRU——摘要层（`meta`、块表含 `level_mask`/`instances`、段级 trace bloom，`query.footer_cache_bytes` 默认 256MiB）常驻，索引层（块级哈希倒排 `TokenIndex` 与各块 trace bloom，`query.footer_index_cache_bytes` 默认 128MiB）按 `off/len` 单飞懒加载；`query.footer_warm_window`（默认 6h，0 关闭）后台预热最近提交分段的摘要层；`query.footer_disk_cache_dir`（默认关闭）为可选本地盘 L2。另内置进程级**纯内存 SLRU 压缩块缓存**（`query.block_cache_bytes`，默认 128MiB，0 关闭，无磁盘依赖，适配 K8s 无状态 Deployment），仅缓存通过 CRC-32C 校验的压缩块，热点/翻页查询零 S3 GET，未命中块保持合并 Range GET。冷解码执行列式**谓词下推与延迟物化**（先解热过滤列、零分配关键字匹配、仅对最终命中行解冷载荷列）；
- 点查预算：按 ID 取单条日志/上下文时最多读 `query.max_lookup_footer_reads`（默认 32）个页脚，避免未合并的小时内读完所有分段；
- 小文件控制：封存阈值 64MiB 或 5 分钟；Compactor 每 `compactor.interval`（默认 5m）合并一个接收小时结束满 `compactor.settle_after`（默认 10m）的 (kind, service, 小时) 分组，每组至少 `min_segments` 个分段，输出目标 128~256MiB 未压缩（`compactor.max_merged_raw_bytes`）。
- 合并吞吐：同一轮的多个分组/split 由 `compactor.workers`（默认 2）并行合并，并行度受**内存预算** `compactor.max_inflight_raw_bytes`（默认 = `max_merged_raw_bytes`，即默认同时只有一个满体积 builder 驻留；小于预算的 split 可以多个并行）约束——每个 split 开始前按 `sum(raw_bytes)` 预占预算，大于整个预算的 split 独占运行。读取侧不再“逐源逐块串行”：存储体积 ≤ `compactor.whole_read_max_bytes`（默认 16MiB）的源用**一次整对象 GET**读入内存（页脚、块表与块都从内存解，页脚/块 CRC 与 16 字节头校验与分块读完全一致），更大的源仍按页脚 + 块批读取；合并时提前打开 `compactor.read_ahead`（默认 3）个源，单个源内的块批用 `compactor.read_concurrency`（默认 4）并行拉取+解码，但**记录仍严格按源顺序、块顺序**写入 builder，因此产物与主键去重（首次出现优先）逐字节不变；源读取失败或 `ctx` 取消会取消并等待全部预取协程，产生的临时文件照旧删除。剩余峰值内存 ≈ 合并后原始体积 + `seen` 去重 map，与并行度无关。

- 流式 k 路归并：数据路径不再进 builder，而是**源内有序的 k 路归并**（每个源一个读协程按块批预取，`read_concurrency` 限制真实并发 GET），记录按 `(ts_us,id)`（span 为 `(start_us,trace_id,span_id)`）全局有序地直接写入 `glseg.StreamEncoder`：块写满就压缩落盘，`Close()` 才写 footer/trailer，产物与旧 builder 路径**逐字节相同**。去重改为**相邻相等 id**（重复记录时间戳相同，排序后相邻），不再需要 `seen` map；去重键与 token/trace Bloom 的 distinct 集合以**哈希对**保存（16 B/键，token 集合到 2 MiB Bloom 饱和上限为止），因此峰值内存 ≈ `Σ整读源对象 + 2 批解码行/源 + 去重键集合`，**与合并后体积无关**；`max_inflight_raw_bytes` 现在预占这个估计值。小源整对象读仍然保留，但整读对象的总字节数受预算约束（`max(max_inflight_raw_bytes, whole_read_max_bytes)`），避免 k 路归并同时驻留数百 MiB 源体。若某源检测到**行序不是升序**（只有非法写入者会这样），流式路径放弃并回退到 builder 路径（计数 `golog_compaction_stream_fallback_total`），产物与旧实现一致。
- 分层（开放小时）合并（C2）：`compactor.early_merge`（默认 false）开启后，`RunOnce` 先对**仍开放**的小时做早期合并（产物 level-1，split 上限取 `max_merged_raw_bytes/2`，保证产物仍能被最终合并选入），再按原流程合并关闭的小时（产物 level-2）。效果：一个服务小时的可见分段数从“每 5 分钟一个 ≈ 12 个”降到 ≈ `early_min_segments` 个，代价是最近一小时多写一次对象。

### 5.1 死信区（`dlq/`）

Chunker 与 HotIndexer 遇到**永远无法处理**的缓冲条目（NDJSON 不可解码、未知 `kind`）时，不会“记日志后 ACK 丢掉”，而是先把原始 payload 写入死信区，**成功后才 ACK**；写失败时先在进程内重试（R3-006）：Chunker 每分区、HotIndexer 每 worker 保存一小批待重试条目，**同时受条目数（最多 32 条）与 payload 字节（每分区/worker 最多 8 MiB）双重限制**（单条 ≤ `buffer.MaxEntryBytes`），后续 tick 重试，成功即 ACK。超过任一上限的条目**保持 pending（位点不推进）**，交给下一个持有该分区的消费者重放，因此死信区长时间不可写只表现为消费滞后而不是丢数据；进程退出/丢失租约时待重试队列被丢弃，同样回到 pending。Chunker 在优雅退出时还会在关闭 consumer 前**再重试一次**队列中的死信写（尽力而为，仍失败就回到 pending）。两个角色共用同一实现与同一 key 布局（`internal/platform/dlq`）：

```
dlq/{stage}/{kind}/dt=YYYYMMDD/p{partition}/{entry_id}-{reason}.ndjson

stage ∈ {chunker, indexer}      （同时是 golog_deadletter_total 的 stage 标签）
kind  ∈ {log, span, unknown}
dt    = 条目接收时间（RecvUS）按 UTC 的日期——不是 wall clock，所以重放重写同一个对象
example: dlq/indexer/log/dt=20250101/p3/1735689600000-0-malformed_ndjson.ndjson
```

- 对象元数据：`golog-dlq-stage`、`golog-dlq-reason`、`golog-kind`、`golog-service`、`golog-entry-id`、`golog-entry-bytes`、`golog-entry-count`、`golog-recv-us`、`golog-partition`、`golog-bucket-start-us`；
- 前缀由 `chunker.dead_letter_prefix` / `indexer.dead_letter_prefix` 配置（默认 `dlq/`），也可用 `GOLOG_CHUNKER_DEAD_LETTER_PREFIX` / `GOLOG_INDEXER_DEAD_LETTER_PREFIX` 覆盖；
- 不参与保留期、不被 Compactor 孤儿 GC 扫描、不被查询读取；运维按前缀列出、取回需要的对象后手工删除（见 [operations.md](operations.md) §5.1）；
- 每个 stage/reason 的计数为 `golog_deadletter_total{stage,reason}`；因为 Indexer 需要写死信，它和 Chunker 一样需要 S3 配置（`s3.endpoint`/`s3.bucket`）。

### 5.2 二级索引自检

`001_meta.sql` 已包含全部索引。`CREATE TABLE IF NOT EXISTS` 不会给已存在的表补索引，所以开发/CI 的 `sqldb.ApplyStaticDDL`（`--auto-migrate`）额外调用 `sqldb.EnsureSecondaryIndexes`：按 `information_schema.STATISTICS` 检查 `migrations.RequiredIndexes`，缺失时执行 `ALTER TABLE ... ADD INDEX`（MySQL/GoldenDB 均无 `CREATE INDEX IF NOT EXISTS`）。以后新增索引时把它加入 `RequiredIndexes` 即可，DBA 也可用 `golog-ddl static` 打印同样的幂等语句。

## 6. 容量与性能预算

假设：平均 0.5~1KB/条，1~2 亿条/天，峰值 5 倍。

| 指标 | 预算 |
|---|---|
| 写入吞吐（持续/峰值） | 2.3k 条/s / 12k 条/s（≈1.2MB/s / 6MB/s 原始） |
| 热表写入 | 热级别约 2~5% → 峰值 <1k 行/s，批量插入轻松满足 |
| 分段数量/天 | 约 3k~5k 个小分段，经 Compactor 合并后约 500~1000 个 |
| 清单行数/保留期 | 180 天约 10 万~20 万行，小表 |
| 冷查询（单服务 1h） | 压缩数据数十~数百 MB，64 并发读，目标 <10s |
| 热查询（WARN+，窗口内） | <1s |
| 单次 trace 详情（24h 窗，全服务） | 约 2.4k 次页脚 Range GET（50 服务×24h×2 段），64 并发 ≈1~3s |

估算依据待 M0 样本数据与 M11 压测校正；若实际明显超出，优先调整采样/配额与分段大小，其次评估 ClickHouse（只需新增 `LogRepository` 实现）。
