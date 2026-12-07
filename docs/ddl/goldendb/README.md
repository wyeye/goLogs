# GoldenDB DDL 差异与待验证项

`docs/ddl/mysql/` 为 MySQL 8.0 语法草案。GoldenDB（测试库探测：8.0.25 兼容、READ-COMMITTED、`max_allowed_packet=16MB`、`lower_case_table_names=1`、时区 +08:00、InnoDB）为生产目标。

**本目录目前不包含 GoldenDB 专用 DDL**：分片键、分布式表类型、全局表/广播表等语法与限制尚未在 GoldenDB 上验证，不凭印象编写。M0 兼容性 spike 完成后，在此补充渲染后的 DDL。

## M0 spike 验证清单

使用独立的可写 schema 与应用账号（DDL 由 DBA 执行）：

| # | 验证项 | 通过标准 |
|---|---|---|
| 1 | 建表：元数据表、日表（含分片键方案对比：单表 vs 按 `id`/`trace_id` 分片） | DBA 确认方案；DDL 可重复执行 |
| 2 | 主键/唯一键与分片键的约束（唯一键是否必须包含分片键） | 明确规则并回写 DDL |
| 3 | 批量插入：多行 INSERT，单语句 1/2/4MiB，并发 1/4/16 | 记录吞吐与延迟，选定 `MaxStatementBytes` |
| 4 | `INSERT IGNORE` 与 `ON DUPLICATE KEY UPDATE` 行为（重复主键） | 幂等写可用，错误码与 MySQL 一致或可识别 |
| 5 | `(ts_us, id)` 游标分页、`(service, ts_us, id)` 范围查询、`LIKE '%x%'` 粗筛耗时（热表 1~5GB 规模） | P95 满足热查询 <1s |
| 6 | 单分片小事务延迟（`chunk_manifest` 同事务插入+更新） | 无跨分片事务退化 |
| 7 | 跨日表并发查询（8 张表）连接数/延迟 | 满足 7d 窗口热查询 |
| 8 | `DROP TABLE` 是否影响在线查询、耗时 | 由 DBA 评估可接受 |
| 9 | 字符集/排序规则 `utf8mb4_bin` 可用；`TEXT` 大小与行大小上限 | 无报错 |
| 10 | `RANGE` 日分区是否可用（作为后续优化项） | 记录结论 |
| 11 | 应用账号权限最小化验证（仅 DML） | 无 DDL 权限下全部读写用例通过 |
| 12 | `max_execution_time`/语句超时是否支持 | 记录，用于查询超时保护 |

## 结果记录

spike 结果将记录在 `docs/ddl/goldendb/spike-report.md`，并回写 [storage.md](../../storage.md) §2。
