# 关系库 DDL

| 目录 | 方言 | 用途 |
|---|---|---|
| [mysql/](mysql/) | MySQL 8.0 | **单一事实来源**：`001_meta.sql`、`log_hot.sql.tmpl`、`span_hot.sql.tmpl` |
| [goldendb/](goldendb/) | GoldenDB（MySQL 8.0.25 兼容、分布式） | 当前与 MySQL 字节一致；分片键/分布式表语法待 M0 spike 确认，见 [README](goldendb/README.md) |
| [postgres/](postgres/) | PostgreSQL 15+ | 由 mysql/ 逐表逐列翻译的可移植版本，见 [README](postgres/README.md) |

约定：

- 生产表由 DBA 预建（应用账号只有 DML）；这些文件是 `golog-ddl`（plan/check/expire）与开发/测试建库的输入。
- `server/migrations/<dialect>/` 是本目录对应目录的**字节一致副本**，由 `server/migrations/sync_test.go` 强制；
  改 DDL 时先改 `docs/ddl/`，再复制过去。
- 三个方言的**表名与列名集合必须一致**（`server/migrations/sync_test.go` 的结构一致性测试），只有类型写法、
  索引名与表选项可以不同。新增列/表时三份一起改。

各方言差异（`ENGINE`/`CHARSET`、`CHAR(n)` → `VARCHAR(n)`、`COLLATE "C"`、索引名 schema 级唯一等）见各目录的 README。
