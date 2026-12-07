-- goLogs 元数据与控制表（PostgreSQL 15+ 语法；由 ../mysql/001_meta.sql 逐表逐列翻译）
-- 约定：表/列名全小写；时间为 UTC 微秒 BIGINT；ID 为应用生成的雪花 ID；无外键、无自增（不用 SERIAL/IDENTITY）。
-- 由 DBA 预建，应用账号仅需 SELECT/INSERT/UPDATE/DELETE。
--
-- 与 MySQL 版的差异（完整翻译规则见 README.md）：
--   * 去掉 ENGINE/CHARSET/COLLATE 表选项；PostgreSQL 没有表级字符集/排序规则。
--     排序规则可以建库时指定（推荐）：CREATE DATABASE golog … TEMPLATE template0 LC_COLLATE = 'C';
--     本文件仍在**键列/索引列**上显式写 COLLATE "C"，等价于 MySQL 的 utf8mb4_bin
--     （按字节序、大小写敏感），因此即使库是用默认 glibc/ICU 排序规则建的，等值查找、
--     唯一键与索引扫描的行为也与 MySQL 版一致。非键列不指定排序规则。
--   * TINYINT → SMALLINT；CHAR(n) → VARCHAR(n)。PostgreSQL 的 CHAR(n) 会用空格补齐，
--     DEFAULT '' 会被存成 n 个空格，破坏 '' 判断与等值比较，必须避免。
--   * 内联 KEY/UNIQUE KEY 改为 CONSTRAINT … UNIQUE（唯一键）与独立的
--     CREATE INDEX IF NOT EXISTS（普通索引）。PostgreSQL 的索引名是 schema 级全局唯一的，
--     因此索引名统一带表名前缀。

CREATE TABLE IF NOT EXISTS sys_meta (
  meta_key    VARCHAR(64) COLLATE "C" NOT NULL,
  meta_value  VARCHAR(255) NOT NULL,
  updated_us  BIGINT NOT NULL,
  PRIMARY KEY (meta_key)
);
-- 初始数据由应用首次启动写入：schema_version、bucket_tz。

CREATE TABLE IF NOT EXISTS app (
  id                 BIGINT       NOT NULL,
  name               VARCHAR(64) COLLATE "C" NOT NULL,
  description        VARCHAR(255) NOT NULL DEFAULT '',
  status             SMALLINT     NOT NULL DEFAULT 1,       -- 1 ACTIVE, 2 DISABLED
  quota_daily_bytes  BIGINT       NULL,                     -- NULL 表示不限
  rate_limit_bps     BIGINT       NULL,                     -- NULL 表示不限
  created_us         BIGINT       NOT NULL,
  updated_us         BIGINT       NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uk_app_name UNIQUE (name)
);

CREATE TABLE IF NOT EXISTS app_key (
  id           BIGINT      NOT NULL,
  app_id       BIGINT      NOT NULL,
  key_prefix   VARCHAR(16) NOT NULL,                        -- 展示用，如 gl_prod_ab12
  key_hash     VARCHAR(64) COLLATE "C" NOT NULL,            -- SHA-256(hex) 明文不落库
  status       SMALLINT    NOT NULL DEFAULT 1,              -- 1 ACTIVE, 2 REVOKED
  expires_us   BIGINT      NULL,
  created_us   BIGINT      NOT NULL,
  revoked_us   BIGINT      NULL,
  last_used_us BIGINT      NULL,                            -- 最近一次鉴权成功时间（best-effort，异步节流写入）
  PRIMARY KEY (id),
  CONSTRAINT uk_key_hash UNIQUE (key_hash)
);
CREATE INDEX IF NOT EXISTS idx_app_key_app ON app_key (app_id);

CREATE TABLE IF NOT EXISTS service (
  id             BIGINT       NOT NULL,
  app_id         BIGINT       NOT NULL,
  name           VARCHAR(128) COLLATE "C" NOT NULL,
  first_seen_us  BIGINT       NOT NULL,
  last_seen_us   BIGINT       NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uk_service_app_name UNIQUE (app_id, name)
);

CREATE TABLE IF NOT EXISTS service_instance (
  service_id     BIGINT       NOT NULL,
  instance       VARCHAR(128) COLLATE "C" NOT NULL,
  version        VARCHAR(64)  NOT NULL DEFAULT '',
  env            VARCHAR(32)  NOT NULL DEFAULT '',
  host           VARCHAR(128) NOT NULL DEFAULT '',
  lang           VARCHAR(16)  NOT NULL DEFAULT '',
  sdk            VARCHAR(64)  NOT NULL DEFAULT '',
  first_seen_us  BIGINT       NOT NULL,
  last_seen_us   BIGINT       NOT NULL,
  PRIMARY KEY (service_id, instance)
);

CREATE TABLE IF NOT EXISTS sampling_rule (
  id            BIGINT       NOT NULL,
  app_id        BIGINT       NOT NULL,
  service       VARCHAR(128) COLLATE "C" NOT NULL DEFAULT '',  -- '' 表示应用下全部服务
  priority      INT          NOT NULL,                         -- 升序首次命中
  level_min     SMALLINT     NOT NULL DEFAULT 10,              -- 匹配的级别区间 [level_min, level_max]
  level_max     SMALLINT     NOT NULL DEFAULT 50,
  action        SMALLINT     NOT NULL,                         -- 1 KEEP, 2 DROP, 3 SAMPLE
  ratio_ppm     INT          NULL,                             -- SAMPLE 时保留比例（百万分比），0 < v < 1000000
  enabled       SMALLINT     NOT NULL DEFAULT 1,
  created_us    BIGINT       NOT NULL,
  updated_us    BIGINT       NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uk_rule_prio UNIQUE (app_id, service, priority)
);

CREATE TABLE IF NOT EXISTS retention_policy (
  id             BIGINT       NOT NULL,
  app_id         BIGINT       NOT NULL DEFAULT 0,              -- 0 表示全局默认
  service        VARCHAR(128) COLLATE "C" NOT NULL DEFAULT '', -- '' 表示应用下全部服务
  hot_days       INT          NOT NULL,
  cold_days      INT          NOT NULL,
  hot_min_level  SMALLINT     NOT NULL DEFAULT 30,             -- WARN
  created_us     BIGINT       NOT NULL,
  updated_us     BIGINT       NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT uk_retention_scope UNIQUE (app_id, service)
);

-- 每小时每服务每 Collector 节点的用量；节点以绝对累计值覆盖写自己的行，读取时 SUM。
CREATE TABLE IF NOT EXISTS usage_hourly (
  service_id       BIGINT       NOT NULL,
  hour_us          BIGINT       NOT NULL,                   -- 小时起点（接收时间，按 bucket_tz 对齐），UTC µs
  node_id          VARCHAR(64) COLLATE "C" NOT NULL,
  app_id           BIGINT       NOT NULL,
  records          BIGINT       NOT NULL DEFAULT 0,
  bytes            BIGINT       NOT NULL DEFAULT 0,         -- 解压后原始字节
  dropped_records  BIGINT       NOT NULL DEFAULT 0,
  dropped_bytes    BIGINT       NOT NULL DEFAULT 0,
  warn_count       BIGINT       NOT NULL DEFAULT 0,
  error_count      BIGINT       NOT NULL DEFAULT 0,         -- ERROR + FATAL
  updated_us       BIGINT       NOT NULL,
  PRIMARY KEY (service_id, hour_us, node_id)
);
CREATE INDEX IF NOT EXISTS idx_usage_hourly_app_hour ON usage_hourly (app_id, hour_us);

-- S3 分段清单。须为单表（“新分段提交 + 旧分段置 COMPACTED”在同一事务内）。
CREATE TABLE IF NOT EXISTS chunk_manifest (
  segment_id          VARCHAR(64) COLLATE "C" NOT NULL,     -- 32 位 hex（随机 UUID）
  kind                SMALLINT      NOT NULL,               -- 1 log, 2 span
  service             VARCHAR(128) COLLATE "C" NOT NULL,
  bucket_start_us     BIGINT        NOT NULL,               -- 接收小时桶起点
  min_ts_us           BIGINT        NOT NULL,               -- 事件时间范围（span 为 start_us）
  max_ts_us           BIGINT        NOT NULL,
  min_recv_us         BIGINT        NOT NULL,
  max_recv_us         BIGINT        NOT NULL,
  row_count           BIGINT        NOT NULL,
  raw_bytes           BIGINT        NOT NULL,
  stored_bytes        BIGINT        NOT NULL,
  footer_len          INT           NOT NULL DEFAULT 0,     -- footer 字节数（0=未知，读取回退推测读）
  level               SMALLINT      NOT NULL DEFAULT 0,     -- 0 新建，1 开放小时早期合并，2 小时关闭后的最终合并（C2）
  s3_key              VARCHAR(512)  NOT NULL,
  format_version      SMALLINT      NOT NULL DEFAULT 1,
  state               SMALLINT      NOT NULL,               -- 1 COMMITTED, 2 COMPACTED, 3 EXPIRED
  superseded_by       VARCHAR(64)   NULL,
  source_partition    INT           NULL,
  source_entry_from   VARCHAR(40)   NULL,                   -- Redis Stream 条目 ID，如 1735689600100-0
  source_entry_to     VARCHAR(40)   NULL,
  created_us          BIGINT        NOT NULL,
  updated_us          BIGINT        NOT NULL,
  PRIMARY KEY (segment_id)
);
CREATE INDEX IF NOT EXISTS idx_chunk_manifest_scan ON chunk_manifest (kind, service, state, bucket_start_us);
CREATE INDEX IF NOT EXISTS idx_chunk_manifest_scan_all ON chunk_manifest (kind, state, bucket_start_us);
-- ListCompactedBefore: WHERE state = ? AND updated_us < ? (hourly Janitor).
CREATE INDEX IF NOT EXISTS idx_chunk_manifest_state_updated ON chunk_manifest (state, updated_us);
