# PostgreSQL DDL（第三方可移植目标）

`docs/ddl/mysql/` 是 DDL 的**单一事实来源**；`docs/ddl/postgres/` 是它逐表逐列的 PostgreSQL 翻译，
`server/migrations/postgres/` 是字节一致的副本（`server/migrations/sync_test.go` 强制）。

本目录的 DDL 是**可移植子集**的语法草案：只用到 `CREATE TABLE IF NOT EXISTS`、`CREATE [UNIQUE] INDEX IF NOT EXISTS`、
`PRIMARY KEY`、`CONSTRAINT … UNIQUE`、`DEFAULT`/`NULL`，没有外键、触发器、存储过程、`SERIAL`/`IDENTITY`、
分区与扩展依赖，因此从 MySQL 8.0 / GoldenDB 迁移时不需要改写应用 SQL 结构。

## 1. 排序规则：`COLLATE "C"`

MySQL 版用 `utf8mb4_bin`：**按字节序、大小写敏感**。PostgreSQL 的默认排序规则来自
`LC_COLLATE`（glibc/ICU，依赖本地化、大小写不敏感的比较），直接沿用会改变语义：

- `WHERE key_hash = ?` 会变成大小写不敏感（`'AB…'` 命中 `'ab…'`）；
- 唯一键 `uk_key_hash`、`uk_app_name` 会拒绝只差大小写的合法行；
- `trace_id`/`span_id`（32/16 位 hex）的索引扫描区间与 `ORDER BY` 顺序与 MySQL 不同，keyset 分页顺序漂移；
- `LIKE`/前缀匹配与 `''` 的位置（`''` 在 C 排序里最小，但在本地化排序里不一定）。

因此：**所有键列与索引列（唯一键、主键中的字符串列、索引中的字符串列）都显式写 `COLLATE "C"`**，
保证与 `utf8mb4_bin` 等价（字节序、大小写敏感）。

也可以（推荐）在建库时就固定排序规则，这样未显式写 `COLLATE` 的列也是字节序：

```sql
CREATE DATABASE golog TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C';
```

两条路都成立；DDL 里的显式 `COLLATE "C"` 是“库用默认排序规则时也正确”的兜底。

## 2. 逐条翻译规则

| MySQL 写法 | PostgreSQL 写法 | 原因 |
|---|---|---|
| `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin` | 直接删除 | PG 没有表级引擎/字符集/排序规则 |
| `TINYINT` | `SMALLINT` | PG 没有 1 字节整数 |
| `INT` / `BIGINT` / `SMALLINT` / `TEXT` | 不变 | 宽度一致（`INT` 同为 32 位） |
| `CHAR(n)`（`trace_id`/`span_id`/`parent_span_id`/`key_hash`） | `VARCHAR(n)` | PG 的 `CHAR(n)` 用空格补齐：`DEFAULT ''` 存进去是 n 个空格，`= ''` 与等值比较全错 |
| `PRIMARY KEY (…)` | 不变 | 语法一致 |
| `UNIQUE KEY uk_x (…)` | `CONSTRAINT uk_x UNIQUE (…)` | PG 不支持内联 `KEY` |
| `KEY idx_x (…)` | 独立的 `CREATE INDEX IF NOT EXISTS idx_table_x ON t (…)` | 同上；`IF NOT EXISTS` 保持可重复执行 |
| 索引名 `idx_ts`、`idx_scan` | 带表名（`idx_log_hot_20250101_ts`、`idx_chunk_manifest_scan`） | PG 的索引名是 **schema 级全局唯一**；日表按天反复建同名索引必然冲突（若用同名，只能靠 `DROP`/重建，失去幂等性） |
| `DEFAULT ''` / `NULL` / `NOT NULL` | 不变 | 语义一致 |
| 列宽（`VARCHAR(128)` 等） | 不变 | 应用层 `limits.*` 校验依赖 DDL 宽度（[operations.md](../../operations.md) §4） |

`TEXT` 在 PG 里没有 65535 字节上限（MySQL `TEXT` 有），因此应用层截断（`message`/`error_stack` ≤32KiB、
`fields`/`attrs` ≤16KiB）仍是唯一的长度约束——PG 只会更长、不会更严。

## 3. 索引名对照

| 表 | MySQL | PostgreSQL |
|---|---|---|
| `app_key` | `idx_key_app` | `idx_app_key_app` |
| `usage_hourly` | `idx_usage_app_hour` | `idx_usage_hourly_app_hour` |
| `chunk_manifest` | `idx_scan` / `idx_scan_all` / `idx_state_updated` | `idx_chunk_manifest_scan` / `…_scan_all` / `…_state_updated` |
| `log_hot_YYYYMMDD` | `idx_ts` / `idx_svc_ts` / `idx_trace` | `idx_log_hot_YYYYMMDD_ts` / `…_svc_ts` / `…_trace` |
| `span_hot_YYYYMMDD` | `idx_start` / `idx_svc_start` / `idx_root_start` / `idx_status_start` | `idx_span_hot_YYYYMMDD_start` / `…_svc_start` / `…_root_start` / `…_status_start` |

唯一键与主键名与 MySQL 保持一致（`uk_*`、`PRIMARY KEY`）。

## 4. 索引使用上的已知差异（不影响正确性）

- MySQL InnoDB 的二级索引隐含主键后缀（`(service, ts_us)` 等价 `(service, ts_us, id)`）；
  PG 的 `CREATE INDEX` 只含列出的列，因此日表模板里把主键列显式写进索引
  （`idx_…_ts (ts_us, id)`、`idx_…_svc_ts (service, ts_us, id)`），与 MySQL 的物理索引等价。
- PG 的 `COUNT(*)`/可见性走 MVCC + autovacuum 而不是 InnoDB 的聚簇索引，热表的膨胀/清理需要
  正常的 `autovacuum` 设置（运维项，DDL 无关）。
- `CREATE INDEX`（非 `CONCURRENTLY`）在已存在的日表上会加 `SHARE` 锁；日表是当天新建、没有在线写入
  竞争的窗口，`golog-ddl plan` 一次性建表建索引即可。需要在线补索引时由 DBA 手工用
  `CREATE INDEX CONCURRENTLY`。

## 5. 应用角色与 DDL 角色（`database.ddl_dsn` / `golog-ddl apply`）

PG 的表归创建者所有，且没有库级“对未来表授权”：DDL 角色建出的日表，应用角色默认**看不到**。
用 `ALTER DEFAULT PRIVILEGES` 一次性配好（以 DBA 身份执行，`public` 换成实际 schema）：

```sql
CREATE ROLE golog_app LOGIN PASSWORD '…';   -- 应用角色：只有 DML
CREATE ROLE golog_ddl LOGIN PASSWORD '…';   -- DDL 角色：只用于建日表
GRANT USAGE ON SCHEMA public TO golog_app;
GRANT USAGE, CREATE ON SCHEMA public TO golog_ddl;
-- DDL 角色以后建的每张表，自动授给应用角色
ALTER DEFAULT PRIVILEGES FOR ROLE golog_ddl IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO golog_app;
-- 已存在的静态表（由 DBA 建）也授给应用角色
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO golog_app;
```

注意：PG 的表所有者始终可以 `DROP` 与读取自己的表，所以 DDL 角色对它建的日表有这些权利
（`golog-server` 与 `golog-ddl apply` 从不执行）。应用角色不能建表、不能删表。
`server/internal/platform/sqldb/daycreator_test.go` 在真实 PG 上断言了这套授权可用。

## 6. 验证

`server/migrations/postgres_integration_test.go`（`GOLOG_TEST_PG_ROOT_DSN` 开启）在真实 PG 上执行全部
DDL，断言：表/索引存在、`trace_id = ''` 读回仍是 0 字节（无空格补齐）、`COLLATE "C"` 下大小写敏感的唯一键、
DDL 可重复执行（幂等）。

```bash
cd server
GOLOG_TEST_PG_ROOT_DSN='postgres://golog:golog@127.0.0.1:15432/golog?sslmode=disable' \
  go test ./migrations/...
```
