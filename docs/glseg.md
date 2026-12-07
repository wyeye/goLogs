# glseg v2：S3 列式分段文件格式

只有 Go 服务端读写 glseg（SDK 不接触），因此压缩、列式编解码与索引实现仅需 Go 一份，格式由 `glseg` 包隔离，后期可扩展为其他容器格式。

## 1. 目标

1. 按时间/服务/级别/实例/关键字/Trace 精准裁剪，只读取需要的块（Range GET）；
2. 块内列式二进制存储（热过滤列 / 文本列 / 载荷列独立 zstd 压缩），支持**谓词下推**与**延迟物化**（过滤阶段零 JSON、零 `LogRecord` 分配）；
3. 页脚小而自描述，支持分层缓存（摘要层常驻 + 索引层懒加载）与纯内存 SLRU 压缩块缓存；
4. 不可变、端到端 CRC-32C 校验；提交幂等（同一 `segment_id` 重复提交无副作用）；
5. 批构建（`Builder`）与流式归并（`StreamEncoder`）共用同一编码路径，产物逐字节等价。

## 2. 对象与 Key

```
logs/{svc}/dt=YYYY-MM-DD/hh=HH/{segment_id}.glseg
spans/{svc}/dt=YYYY-MM-DD/hh=HH/{segment_id}.glseg
```

- `{svc}`：服务名 URL 编码（`url.PathEscape`）。
- `dt/hh`：**接收时间**按 `bucket_tz` 落桶（默认 `Asia/Shanghai`）。
- `segment_id`：32 位小写十六进制（随机 UUIDv4 去掉连字符）。由封存它的 Chunker/Compactor 在封存时生成，并在重试中保持不变；因此同一进程内重复提交幂等，崩溃重放则生成新的 `segment_id`（可能产生少量重复记录，由 `id` 去重，见 §7）。
- 对象元数据：`x-amz-meta-golog-format: 2`、`x-amz-meta-golog-kind`、`x-amz-meta-golog-rows`。

## 3. 文件布局

```
┌───────────────────────────────┐
│ Header   (16 B)               │ magic "GLSG" | version u16=2 | flags u16 | reserved u64
├───────────────────────────────┤
│ Block 0                       │
│ Block 1                       │ 每块：BlockHeader(16 B) + 列组帧头 + 独立 zstd 列组帧
│ ...                           │
├───────────────────────────────┤
│ Footer                        │ meta_len u32 | meta JSON | 索引/Bloom 区
├───────────────────────────────┤
│ Trailer  (16 B)               │ footer_len u32 | footer_crc32c u32 | version u16=2 | reserved u16 | magic "GLSG"
└───────────────────────────────┘
```

所有固定整数小端。CRC 使用 CRC-32C（Castagnoli）。

### 3.1 BlockHeader（16 B）

| 偏移 | 类型 | 含义 |
|---|---|---|
| 0 | u32 | `raw_len`：块估算未压缩字节数（切块与统计口径） |
| 4 | u32 | `comp_len`：紧随其后的块载荷总字节数（列组帧头 + 各列组 zstd 帧） |
| 8 | u32 | `rows`：行数 `N` |
| 12 | u32 | `crc32c`：整个块载荷（`comp_len` 字节）的 CRC-32C |

- 读取端对 `raw_len` 与 `comp_len` 施加**硬上限**：`MaxBlockRawBytes = 64 MiB`、`MaxBlockCompBytes = 72 MiB`，超出即返回 `ErrCorrupt`，绝不按块头声明去分配内存（R1-020）。
- `rows` 上限为 `MaxBlockRows = 1<<20`，块数上限 `1<<20`，`meta` 与 `footer` 上限 `256 MiB`；`blocks[].off + 16 + len` 必须严格小于 footer 起点。

### 3.2 块内列式二进制布局

- 压缩：zstd（默认 level 3），编解码器经 `sync.Pool` 复用，每个列组一个独立 zstd 帧，**解码阶段按需解压**；
- 目标估算 `raw_len ≈ 1 MiB`（可配置 `block_raw_bytes`），单行不跨块；超大单行独占一块；
- **段内全局有序**：日志按 `(ts_us, id)` 升序，Span 按 `(start_us, trace_id, span_id)` 升序，各块时间范围互不重叠，时间裁剪精确。

#### 日志块载荷（`kind="log"`）

```
[hot_comp_len u32][text_comp_len u32][cold_comp_len u32]
[hot_zstd_frame][text_zstd_frame][cold_zstd_frame]
```

1. **热过滤列组（`hot`）**（压缩后通常仅几 KiB，过滤阶段必解）：
   - `ts_us`、`id`、`recv_us`：各自差值 zigzag varint；
   - `level`：`N` 字节原始 `uint8`；
   - `flags`：`N` 个 `uvarint`；
   - `service`、`instance`：块内首次出现顺序字典编码（仅 1 个唯一值时省略全部行索引；≤256 个值时每行 1 字节；否则 `uvarint`）；
   - `trace_id`（16B）、`span_id`（8B）：全空时仅 1 字节标志；否则逐行标记（`0`=空，`1`=原始定长二进制字节，`2`=原样字符串保真）。
2. **文本列组（`text`）**（仅关键字查询或热过滤命中后物化时解压）：
   - `msg`：`N` 个长度前缀 UTF-8 字节串；
   - `has_error`：`uvarint(errCount)`；为 0 时省略后续字节，否则 `N` 字节标记 + `errCount` 对 `(err_type, err_message)`。
3. **载荷冷列组（`cold`）**（过滤阶段**完全不解压**，仅对最终通过全部谓词且在 `MaxRows` 内的少量输出行解压）：
   - `logger`、`thread`、`caller`：块内字典编码；
   - `err_stack`、`fields`（JSON 字节）：稀疏列（`uvarint(nonEmptyCount)` + 差值行号 + 长度前缀字节）。

#### Span 块载荷（`kind="span"`）

```
[hot_comp_len u32][cold_comp_len u32]
[hot_zstd_frame][cold_zstd_frame]
```

1. **热列组（`hot`）**：`start_us`（差值 varint）、`duration_us`（varint）、`recv_us`（差值 varint）、`kind`/`status`（各 `N` 字节）、`flags`（`uvarint`）、`service`/`instance`（字典）、`trace_id`/`span_id`/`parent_span_id`（紧凑二进制/原样）。
2. **冷列组（`cold`）**：`name`（字典）、`status_message`/`attrs`（稀疏列）。

### 3.3 Footer 与块级索引元数据

```
Footer = [meta_len u32][meta JSON (UTF-8)][索引/Bloom 区: 段级 trace bloom | 块级哈希倒排索引 | 各块 trace bloom]
```

`meta` 示例：

```json
{
  "format_version": 2,
  "kind": "log",
  "segment_id": "3f1c...",
  "service": "order-svc",
  "bucket_start_us": 1735689600000000,
  "created_us": 1735689900000000,
  "rows": 812345,
  "raw_bytes": 67108864,
  "codec": "zstd",
  "tokenizer": "v1",
  "min_ts_us": 1735689601000000,
  "max_ts_us": 1735693199000000,
  "min_recv_us": 1735689600100000,
  "max_recv_us": 1735693199900000,
  "level_counts": { "DEBUG": 1, "INFO": 800000, "WARN": 10000, "ERROR": 2344, "FATAL": 0 },
  "blocks": [
    { "off": 16, "len": 98200, "raw": 1048576, "rows": 2100,
      "min_ts_us": 1735689601000000, "max_ts_us": 1735690000000000,
      "level_mask": 6,
      "instances": ["pod-1", "pod-2"],
      "trace_bloom": { "off": 770000, "len": 2560, "k": 7 } }
  ],
  "blooms": {
    "trace": { "k": 10, "n": 150000, "off": 0, "len": 270000 },
    "token": { "k": 0, "n": 180000, "off": 270000, "len": 500000, "saturated": false }
  },
  "source": { "partition": 3, "entry_from": "1735689600100-0", "entry_to": "1735689900100-12" },
  "merged_from": []
}
```

- **`blocks[].level_mask`**：1 字节位图（bit 0..4 分别对应 DEBUG/INFO/WARN/ERROR/FATAL，bit 5 保留给未知级别），用于块级 `level_min` 剪枝。
- **`blocks[].instances`**：块内去重排序后的非空 `instance` 列表（≤32 个时记录；超过 32 个省略，读取端保守不剪枝）。
- **`blooms.token`（块级哈希倒排索引，`k=0`）**：指向索引区中的压缩倒排块（魔数 `"GTI2"`，见 §5）；`saturated=true` 时 `len=0`（不写入，读取端保守不按 token 剪枝）。
- 所有 `off` 均相对于索引/Bloom 区起点；读取端只依据 `off/len` 定位。
- footer 长度由 Trailer 的 `footer_len` 携带，内存 `Meta.FooterLen`（`json:"-"`）供 `chunk_manifest.footer_len` 与 `WithFooterLen` 使用。

### 3.4 读取、剪枝与缓存流程

1. **Footer 读取（F1）**：清单已知 `footer_len` 且对象大于 256KiB 推测窗时，精确 Range GET `[S-16-n, S)` 并与 `[0, 16)` 头部魔数/版本校验**并发**发出（延迟 ≈ 1 RTT）；否则读末尾 `min(S, 256KiB)`；提示失效时透明回退。
2. **分层 Footer 缓存（F2）**：`segread.FooterCache` 分两层独立 SLRU：
   - **摘要层**（`query.footer_cache_bytes`，默认 256MiB）：`meta`、块表（含 `level_mask`、`instances`）与段级 trace Bloom；
   - **索引层**（`query.footer_index_cache_bytes`，默认 128MiB）：**块级哈希倒排 `TokenIndex`** 与各块 trace Bloom，按需单飞 Range GET 懒加载，失败时按 R1-009 跳过该分段（绝不用未知索引误剪）。
3. **多维段级/块级剪枝（`SelectBlocksForQueryCtx`）**：
   - 段级：`Meta.LevelCounts`（`level_min`）→ 段级 trace Bloom（`trace_id`）；
   - 块级：`TokenIndex` 对查询所有正向 token 做 posting list 求交（直接定位到同时包含全部 token 的精确块 ID）→ `TimeRange` → `BlockRef.LevelMask` → `BlockRef.Instances` → 块级 trace Bloom。
4. **纯内存 SLRU 压缩块缓存（`segread.BlockCache`）**：
   - 配置 `query.block_cache_bytes`（默认 128MiB，`0` 关闭），完全无状态、不写本地盘（适配 K8s Deployment）。
   - 缓存单块已通过 `VerifyBlockBytes`（块头 + CRC-32C）校验的压缩字节；命中时 0 次 S3 GET，未命中块仍保持相邻间隙 `coalesce_gap_bytes` 合并 Range GET；损坏块永不进缓存。
5. **谓词下推与延迟物化（`DecodeLogBlocksFiltered` / `DecodeSpanBlocksFiltered`）**：
   - 过滤逻辑在并行 `Decode` 池中执行：先解压 `hot` 帧并完成 `Range`/`RecordID`/`Services`/`Instance`/`LevelMin`/`TraceID`/`SpanID`/`After` 过滤 → 若有关键字再解压 `text` 帧执行零分配 `KeywordQuery.MatchBytes` → 按查询序最多保留 `Limit+1` 个不同 ID 的命中行 → 仅当命中数 > 0 时解压 `cold` 帧并物化输出行。

读取端对全部变长计数、字典长度、稀疏列长度与 `TokenIndex` 计数先按剩余字节做防 OOM 上界校验（R1-020），越界或 CRC 不符一律返回 `ErrCorrupt`，不得 panic；冷路径单段损坏跳过并计入 `golog_cold_segment_error_total{reason}`（R1-009）。

## 4. 逻辑字段模型

写入与读取的领域对象不变，仍为 `logdomain.LogRecord` 与 `tracingdomain.Span`（协议字段见 [protocol.md](protocol.md)）。`Fields` / `Attrs` 仅在非空时以原始 JSON 字节稀疏存储在 `cold` 列组中，Compactor 归并时通过 `RawLogRow` / `RawSpanRow` 零 JSON 透传。

## 5. 索引结构：块级哈希倒排（TokenIndex）与 Trace Bloom

### 5.1 块级哈希倒排索引（`GTI2`，日志段）

- 取代 v1 易饱和的段级 Token Bloom，存放在 Footer 索引区的 `blooms.token` 位置。
- 对每个块内经分词器 v1（§6）切出的去重 token，计算 64 位哈希 `h = xxh64(tok)`，记录 `(h, block_id)` 对。
- 封段时按 `(h, block_id)` 升序去重，二进制载荷布局：
  ```
  [4B magic "GTI2"]
  [uvarint distinctHashes][uvarint totalPostings]
  [distinctHashes 个递增差值 uvarint hash]
  [distinctHashes 个 uvarint posting 长度]
  [totalPostings 个组内递增差值 uvarint block_id]
  ```
  整段经 zstd 压缩写入索引区。
- 加载到内存后为全值类型切片（`Hashes []uint64`、`Offsets []uint32`、`Blocks []uint32`，无指针、零 GC 扫描），查询时二分查找 `Hashes` 并对多词 posting list 求交，精确定位命中的块 ID 集合。
- 内存/体积保护：`(hash, block)` 估算字节或压缩后长度超过 `tokenBloomCapBytes`（默认 4MiB）时置 `saturated=true` 停止记录、不写入索引（读取端保守不按 token 剪枝）。

### 5.2 Trace Bloom 过滤器

- 位数组 + `k` 个哈希，双哈希方案：
  - `h1 = xxh64(key)`、`h2 = xxh64(key || 0x01) | 1`，位置 `(h1 + i*h2) mod m`，字节内 LSB 优先；
  - `key` 为 `trace_id` 解码后的 16 字节。
- **段级 trace Bloom**：~14.4 bit/key，k=10（≈0.1% 假阳性），常驻摘要层；
- **块级 trace Bloom**：~10 bit/key，k=7（≈1% 假阳性），按需在索引层懒加载。

## 6. 分词（tokenizer v1）

用于块级倒排构建、热表后置精筛、查询关键字解析，三者共用 `pkg/textindex` 同一实现（热路径使用零分配 `TokenScanner` 与 `KeywordQuery.MatchBytes`）：

1. 转小写（Unicode `ToLower`）；
2. 提取“字母数字串”：连续的 Unicode 字母/数字（含 `_`）；CJK 与非 CJK 字符相邻处断串；
3. CJK（Han、Hiragana、Katakana、Hangul）连续串：取**相邻二元组（bigram）**，单字取单字；
4. 单个 token 长度上限 64 rune（超出截断）；
5. 被索引的文本：`msg`、`error.type`、`error.message`（不含 `fields`）。

查询语义（[api.md](api.md) §3.2）：所有正向 token 均需在同一行中出现（AND），先经 `TokenIndex` 块级求交剪枝，命中块内再零分配精确匹配。

## 7. 提交协议

```
Chunker 封存 → 序列化到本地临时文件（glseg v2 含 footer）
  → PUT {key}（segment_id 在封存时生成，重试期间不变）
  → VERIFY：HEAD 大小 == 本地大小；Range GET 末尾，Trailer 魔数与 CRC 通过
  → INSERT chunk_manifest(state=COMMITTED, format_version=2, footer_len=...)（主键冲突视为已提交）
  → 推进 DurableBuffer 位点
```

- 未 VERIFY 不写清单；孤儿对象由 GC 清理（超过 1 小时）。
- 不可解码的缓冲条目仍写死信区后才 ACK（R1-016 / R3-006 / R3-019，见 [storage.md](storage.md) §5.1）。
- Compactor 合并：流式 k 路归并直接读取 `RawLogRow` / `RawSpanRow` 写入 `glseg.StreamEncoder`（全程零 JSON 编解码），同事务写入新 COMMITTED 清单并置源分段 COMPACTED（保留 1 小时宽限后删除）。
- 重复记录按相邻相等 `id` 去重（查询归并与 Compactor 均一致）。

## 8. 版本与演进

- Header/Trailer/Meta 均带 `format_version = 2`；Reader 拒绝非当前主版本的对象（`ErrUnsupportedVersion`）；
- 未来引入 Parquet 等新容器时，清单已有 `format_version` 字段区分。
