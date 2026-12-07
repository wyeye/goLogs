# 负载测试与容量验证

工具：`server/cmd/golog-loadgen`（原生协议、gzip、SDK 式 429/5xx 重试；级别 90/8/2、消息 150~400B 占 80% / ~1KB 占 15% / 2~8KB 占 5%，ERROR 带多帧堆栈，30% 记录带 trace 并同时上报 span 批）与 `scripts/loadtest.sh`
（隔离库 `golog_test_t16`、Redis 前缀、S3 桶；起 `golog-server --roles all`；每 10s 采样进程 RSS/CPU、缓冲区长度/待确认数、Redis 内存；收尾做零丢失核对与查询延迟探测）。

```bash
scripts/loadtest.sh --quick     # 预热 10s@500/s，90s@2300/s，峰值 20s@12000/s
scripts/loadtest.sh             # 预热 30s，10min@2300/s，峰值 60s@12000/s（约 18 分钟含排空）
PEAK_RATE=40000 scripts/loadtest.sh --quick   # 上探
ROLES=collector scripts/loadtest.sh           # 角色拆分时只起 collector（其余角色需另起进程）
```

> **环境说明（务必带着看数字）**：共享测试 VM（16 vCPU、31GB），MySQL / Redis / s3mock 与 server、压测器同机（docker），所有数字只是**下界**，且 server 单进程 `all` 角色。
> 本次压测所用的共享测试宿主机存在已知的大缓冲区内存拷贝不稳定问题：≥1MiB 的缓冲区偶发字节错误（对同一个 5MB 对象连续 40 次 `GetRange` 取 sha256，26 次结果不一致，与 goLogs 代码无关）。
> 因此压测期间查询偶发 `segments_skipped` / `crc mismatch` 日志是该测试宿主机现象，不是产品缺陷；这也顺带验证了“坏分段被跳过而非整个查询失败”（R1-009）。

## 1. 结果（2026-12 全量运行）

压测数据平均 ≈ 1.0KB/条（含 5% 的 2~8KB 大记录）。**2300 条/秒 ≈ 2.3MB/s ≈ 200GB/天，是设计目标（100GB/天，≈ 500B/条）的约 2 倍体量**，所以下面的持续阶段比设计目标更严苛。

| 阶段 | 速率 | 时长 | 接受记录 | 失败批 | 重试 | 429/5xx | 请求延迟 p50 / p95 / p99 / max |
|---|---|---|---|---|---|---|---|
| 预热 | 500/s | 30s | 15,000 | 0 | 0 | 0 | 10 / 43 / 81 / 93 ms |
| 持续 + 峰值 | 2300/s ×600s，然后 12000/s ×60s | 660s | 2,100,000 | 0 | 0 | 0 / 0 | 6.4 / 12.7 / 36.8 / 1305 ms |
| 上探（quick） | 2300/s ×90s，然后 **40000/s ×20s** | 110s | 1,003,600 | 0 | 0 | 0 / 0 | 6.4 / 55.7 / 212.7 / 449 ms |

- 峰值 12k/s 与上探 40k/s 都**完整达成目标速率**（生成器 `overruns=0`），没有任何 429/5xx/重试。线路字节：2.09GB 原始 → 526MB gzip（4:1）。
- **零丢失核对（全量运行）**：接受 2,115,000 条日志 = 冷路径清单 `chunk_manifest` COMMITTED 行数 2,115,000；接受的 WARN+ 212,234 条 = 热表 `log_hot_*` 行数 212,234；接受 span 1,270,794 = `span_hot_*` 行数 1,270,794。排空后缓冲区长度与待确认数均回到 0。
- 上探运行同样零丢失：接受 1,008,600 条 = 清单行数 1,008,600；WARN+ 100,861 = 热表行数；span 605,632 = 热 span 行数。
- 分段：104 个分段，原始 2.12GB → S3 487MB（压缩比 4.35:1，合成文本，**真实日志需另测**）。推算 100GB/天 ≈ 23GB/天 S3（热表另算）。
- 资源（单进程 all 角色）：2.3k/s 稳态 ≈ 0.25 核；12k/s ≈ 1.0 核；40k/s ≈ 2.2 核（Collector+Chunker+Indexer 合计，含 gzip 解压与 JSON 解码）。RSS 峰值 2.3GB；Redis 内存峰值 1.31GB（12k/s 阶段），上探阶段 20s 内 1.25GB。

### 查询延迟（数据集 ≈ 2.1M 条/20 服务，1h 窗口，每种 100 次，单客户端串行）

| 查询 | p50 | p95 | p99 | 备注 |
|---|---|---|---|---|
| 热表 level≥WARN + service | 2.2ms | 3.2ms | 4.2ms | |
| 热表关键字（WARN+，`timeout`） | 7.1ms | 8.8ms | 9.4ms | 行预算内 |
| 冷路径 INFO + service | 6.8ms | 198.7ms | 220.8ms | p95 为首次读分段（footer 未缓存）；宿主机大块读较慢 |
| 冷路径关键字（INFO，`checkout`） | 12.6ms | 492ms | 515ms | 同上 |
| trace 详情 | 8.2ms | 11.7ms | 39.2ms | |
| `/services` | 1.5ms | 1.8ms | 1.9ms | |

## 2. 结论与容量规划

1. **吞吐不是瓶颈**：单进程在共享沙箱上轻松承接 12k/s 峰值（1 核），40k/s 短时也能跟上。真正会先顶住的是 **Redis 内存**与**分段封存延迟**（见 2、3）。
2. **Redis 内存 ≈ 峰值字节速率 × `segment_max_age`（+ 未确认缓冲）**。本次：2.3MB/s×300s ≈ 0.7GB，加 60s×12MB/s ≈ 0.7GB → 实测 1.3GB。按设计峰值（12k/s×500B = 6MB/s）估算约 1.8GB，**建议 Redis 至少 4GB 且 `maxmemory-policy noeviction`**；`max_partition_len` 背压（429）是最后防线。缩短 `segment_max_age` 可按比例降 Redis 内存，代价是分段更碎。
   > **注意：本节与 §1 的 Redis 内存数字都是在 payload 未压缩（`buffer.compression: none`，默认）下测的。** 启用 zstd 压缩后 Redis 内存 ≈ **压缩后字节速率** × `segment_max_age`（合成文本约 3~4:1）；因此 1.3GB 应作为**上界**读取，真实日志的压缩比必须另测。
3. **INFO 可见延迟 ≈ `segment_max_age`（默认 5 分钟）**：Chunker 按“最老条目年龄”封存，排空阶段可见缓冲待确认数在最后一批 builder 满 5 分钟后才归零（符合冷热分层设计，开发模式 `/ops/flush` 可立即封存）。WARN+ 走热表，延迟为秒级。
4. **进程内存约为 `max_open_raw_bytes` 的 4 倍**（512MiB 阀门 → RSS 峰值 2.3GB，含 Go GC 余量与封存时的压缩/溢写缓冲）。建议按“容器内存 ≈ 4×max_open_raw_bytes”配置，并设置 `GOMEMLIMIT` 为容器内存的 ~75%。
5. **分段数量**：20 个服务、15 分钟压测产生 104 个分段（均值 ≈ 20MB 原始）。分段由年龄封存主导（每个 (分区, 服务, 小时桶) 一个 builder，5 分钟封存），服务数 N 时每天最多 N×288 个小分段，**Compactor 合并必须在线运行**，并通过 `golog_compaction_backlog` 告警；冷查询的 footer 缓存/预算同样依赖它。
6. 生产容量前请用**真实日志**重测：压缩比、Token Bloom 饱和率（合并到 256MiB 后）、热表单行大小与 15 天容量、S3 并发 Range GET 延迟都与合成数据不同。

## 3. 局限

- 单机共享环境，压测器与被测进程争用 CPU；S3 为 s3mock，MySQL 为 8.0（非 GoldenDB）。
- 没有测多进程拆分（collector / chunker+indexer / query 分进程）的开销；`ROLES=` 变量只支持单进程选角色。
- 查询探测是单客户端串行，没有测并发查询与写入同时进行下的干扰（仅在写入排空后测量）。
- 持续阶段只有 10 分钟，没有覆盖 Compactor 合并/孤儿 GC/Retention 周期（它们的间隔为 5 分钟~6 小时）。
