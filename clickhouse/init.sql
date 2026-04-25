-- ──────────────────────────────────────────────────────────────────────────────
-- ClickHouse schema for real-time stock tick ingestion
--
-- Data flow:
--   Kafka topic (stock_ticks)
--       │
--       ▼ ClickHouse Kafka engine table (stock_ticks_kafka)
--       │   • acts as a native Kafka consumer group
--       │   • manages offsets automatically via __consumer_offsets
--       │   • NOT queryable directly (reads are consumed, not stored)
--       │
--       ▼ Materialized view (stock_ticks_mv)
--       │   • triggered on every block the Kafka engine pulls
--       │   • projects / transforms columns before writing downstream
--       │
--       ▼ MergeTree table (stock_ticks)
--           • persistent, indexed, queryable storage
--           • partitioned by symbol + month for efficient time-range queries
-- ──────────────────────────────────────────────────────────────────────────────


-- 1. Kafka engine table ─────────────────────────────────────────────────────────
--    Column names and types must match the JSON keys produced by the ingestor.
--    ClickHouse handles offset commits; no external consumer group management needed.
CREATE TABLE IF NOT EXISTS stock_ticks_kafka
(
    symbol            String,
    price             Float64,
    volume            Float64,
    trade_conditions  Array(String),
    timestamp_ms      Int64           -- Unix epoch in milliseconds
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list    = 'kafka:9092',
    kafka_topic_list     = 'stock_ticks',
    kafka_group_name     = 'clickhouse_stock_consumer',
    kafka_format         = 'JSONEachRow',
    -- Two consumers per table lets ClickHouse spread partition reads across
    -- threads.  Must be ≤ number of topic partitions (10).
    kafka_num_consumers  = 2,
    -- Pull up to 65 536 rows per fetch before flushing to the MV.
    kafka_max_block_size = 65536;


-- 2. Persistent MergeTree storage table ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stock_ticks
(
    symbol            LowCardinality(String),  -- low-cardinality dict encoding
    price             Float64,
    volume            Float64,
    trade_conditions  Array(String),
    ts                DateTime64(3, 'UTC'),     -- millisecond precision timestamp
    -- Derived column; stored on disk for fast WHERE date = … queries.
    date              Date MATERIALIZED toDate(ts)
)
ENGINE = MergeTree()
-- One partition per (symbol, month).  Keeps part sizes manageable and lets
-- queries on a single ticker skip all other symbols' parts entirely.
PARTITION BY (symbol, toYYYYMM(ts))
-- Primary-key sort: symbol first so range scans on one ticker are sequential,
-- then ts for time-range queries within a symbol.
ORDER BY (symbol, ts)
-- Keep 30 days of raw ticks on disk.
-- TTL must reference a Date/DateTime column, not DateTime64 — use the
-- MATERIALIZED `date` column which is derived from `ts`.
TTL date + INTERVAL 30 DAY;


-- 3. Materialized view ─────────────────────────────────────────────────────────
--    This is the "glue" between the Kafka engine and the storage table.
--    ClickHouse executes this SELECT every time the Kafka engine pulls a batch
--    and writes the result directly into stock_ticks – zero-copy, no polling.
CREATE MATERIALIZED VIEW IF NOT EXISTS stock_ticks_mv
TO stock_ticks
AS
SELECT
    symbol,
    price,
    volume,
    trade_conditions,
    -- Convert millisecond epoch to ClickHouse DateTime64(3).
    fromUnixTimestamp64Milli(timestamp_ms) AS ts
FROM stock_ticks_kafka;
